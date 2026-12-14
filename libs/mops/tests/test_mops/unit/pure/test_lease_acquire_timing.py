"""Lease acquisition against slow storage, in virtual time.

Every acquirer runs on its own thread, but time advances only when all of them are
asleep, and a storage call is a sleep of its configured latency. A write lands at the end
of its latency, which is the worst case for a write that outlives the lease.
"""

import logging
import threading
import typing as ty
from collections import abc
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from thds.mops.pure.core import uris
from thds.mops.pure.core.lease import _acquire, _funcs

_EXPIRE = timedelta(seconds=88)
_READ_S = 0.05
_FAST_WRITE_S = 0.1
_URI = "slowfake://leases/one"


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self._cv = threading.Condition()
        self._running = 0
        self._sleepers: dict[object, float] = dict()

    def _advance(self) -> None:
        if self._running or not self._sleepers:
            return

        self.now = min(self._sleepers.values())
        for token, wake in list(self._sleepers.items()):
            if wake <= self.now:
                del self._sleepers[token]
                self._running += 1
        self._cv.notify_all()

    def sleep(self, seconds: float) -> None:
        with self._cv:
            token = object()
            self._sleepers[token] = self.now + seconds
            self._running -= 1
            self._advance()
            while token in self._sleepers:
                self._cv.wait()

    def utc_now(self) -> datetime:
        return datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=self.now)

    def run(self, targets: abc.Mapping[str, ty.Callable[[], None]]) -> None:
        errors: list[BaseException] = list()

        def _wrap(target: ty.Callable[[], None]) -> None:
            try:
                target()
            except BaseException as exc:
                errors.append(exc)
            finally:
                with self._cv:
                    self._running -= 1
                    self._advance()

        self._running = len(targets)
        threads = [
            threading.Thread(target=_wrap, args=(target,), name=name, daemon=True)
            for name, target in targets.items()
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)
            assert not t.is_alive(), f"{t.name} never finished"
        if errors:
            raise errors[0]


@dataclass
class _Profile:
    write_s: list[float]  # one latency per write; the last repeats
    reads: int = 0
    writes: int = 0


@dataclass
class _SlowStore:
    clock: _Clock
    profiles: dict[str, _Profile]
    blobs: dict[str, bytes] = field(default_factory=dict)

    def _profile(self) -> _Profile:
        return self.profiles[threading.current_thread().name]

    def readbytesinto(self, uri: str, bio: ty.IO[bytes], *, type_hint: str = "bytes") -> None:
        self._profile().reads += 1
        self.clock.sleep(_READ_S)
        if uri not in self.blobs:
            raise FileNotFoundError(uri)
        bio.write(self.blobs[uri])

    def putbytes(self, uri: str, data: bytes, *, type_hint: str = "bytes") -> None:
        profile = self._profile()
        self.clock.sleep(profile.write_s[min(profile.writes, len(profile.write_s) - 1)])
        profile.writes += 1
        self.blobs[uri] = data

    def join(self, *parts: str) -> str:
        return "/".join(parts)

    def is_blob_not_found(self, exc: Exception) -> bool:
        return isinstance(exc, FileNotFoundError)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    clock = _Clock()
    monkeypatch.setattr(_funcs, "utc_now", clock.utc_now)
    monkeypatch.setattr(_acquire, "time", SimpleNamespace(sleep=clock.sleep))
    monkeypatch.setattr(_acquire, "timeit", SimpleNamespace(default_timer=lambda: clock.now))
    return clock


def _install_store(
    monkeypatch: pytest.MonkeyPatch, clock: _Clock, profiles: dict[str, _Profile]
) -> _SlowStore:
    store = _SlowStore(clock, profiles)
    monkeypatch.setattr(
        uris,
        "_REGISTERED_BLOB_STORES",
        [*uris._REGISTERED_BLOB_STORES, lambda uri: store if uri.startswith("slowfake://") else None],
    )
    return store


def _acquire_alone(
    monkeypatch: pytest.MonkeyPatch, clock: _Clock, write_s: list[float]
) -> tuple[float, _Profile]:
    profile = _Profile(write_s)
    _install_store(monkeypatch, clock, {"solo": profile})
    finished_at = list[float]()

    def solo() -> None:
        assert _acquire.acquire(_URI, expire=_EXPIRE, debug=False)
        finished_at.append(clock.now)

    clock.run({"solo": solo})
    return finished_at[0], profile


def _lease_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == _acquire.logger.name and r.levelno >= logging.INFO]


def test_fast_acquisition_takes_read_write_confirm_read_mark(monkeypatch, clock, caplog):
    caplog.set_level(logging.DEBUG)
    elapsed, profile = _acquire_alone(monkeypatch, clock, [_FAST_WRITE_S])

    assert elapsed == pytest.approx(_READ_S + _FAST_WRITE_S + 2 * 0.15 + _READ_S + _FAST_WRITE_S)
    assert (profile.reads, profile.writes) == (2, 2)
    assert not _lease_warnings(caplog)


def test_write_just_under_the_slow_threshold_is_confirmed_normally(monkeypatch, clock, caplog):
    # 29.0 s write + 2 * 29.05 s confirmation wait = 87.1 s, inside the 88 s lease
    elapsed, profile = _acquire_alone(monkeypatch, clock, [29.0, _FAST_WRITE_S])

    assert elapsed == pytest.approx(_READ_S + 29.0 + 2 * 29.05 + _READ_S + _FAST_WRITE_S)
    assert (profile.reads, profile.writes) == (2, 2)
    assert not _lease_warnings(caplog)


_RETRY_S = _READ_S + _FAST_WRITE_S + 2 * 0.15 + _READ_S + _FAST_WRITE_S


@pytest.mark.parametrize(
    "first_write_s",
    [
        pytest.param(29.4, id="just over a third of expiry"),
        pytest.param(87.99, id="just under expiry"),
        pytest.param(149.0, id="longer than expiry"),
    ],
)
def test_slow_write_waits_one_expiry_then_retries(monkeypatch, clock, caplog, first_write_s):
    elapsed, profile = _acquire_alone(monkeypatch, clock, [first_write_s, _FAST_WRITE_S])

    assert elapsed == pytest.approx(_READ_S + first_write_s + _EXPIRE.total_seconds() + _RETRY_S)
    assert (profile.reads, profile.writes) == (3, 3)
    (warning,) = _lease_warnings(caplog)
    assert warning.levelno == logging.WARNING


@dataclass
class _Holding:
    name: str
    start: float
    end: float


def _holder(
    clock: _Clock, holdings: list[_Holding], name: str, start_after_s: float, hold_s: float
) -> ty.Callable[[], None]:
    def hold() -> None:
        clock.sleep(start_after_s)
        leased = _acquire.acquire(_URI, expire=_EXPIRE, block=None, debug=False)
        assert leased
        start = clock.now
        while clock.now < start + hold_s:
            clock.sleep(_EXPIRE.total_seconds() / 2)
            leased.maintain()
        leased.release()
        holdings.append(_Holding(name, start, clock.now))

    return hold


def _race(monkeypatch: pytest.MonkeyPatch, clock: _Clock, slow_write_s: float) -> list[_Holding]:
    """`slow` starts first, but its first write takes `slow_write_s`. `fast` starts while that write
    is in flight, sees no lease, and confirms its own; then the slow write lands over it."""
    _install_store(
        monkeypatch,
        clock,
        {"slow": _Profile([slow_write_s, _FAST_WRITE_S]), "fast": _Profile([_FAST_WRITE_S])},
    )
    holdings = list[_Holding]()
    clock.run(
        {
            "slow": _holder(clock, holdings, "slow", 0.0, hold_s=10.0),
            "fast": _holder(clock, holdings, "fast", 1.0, hold_s=200.0),
        }
    )
    return sorted(holdings, key=lambda h: h.start)


_RACING_SLOW_WRITES = [
    pytest.param(60.0, id="slow write inside expiry"),
    pytest.param(87.99, id="slow write just under expiry"),
    pytest.param(100.0, id="slow write longer than expiry"),
]


@pytest.mark.parametrize("slow_write_s", _RACING_SLOW_WRITES)
def test_racing_acquirers_with_one_slow_never_both_hold(monkeypatch, clock, slow_write_s):
    first, second = _race(monkeypatch, clock, slow_write_s)

    assert (first.name, second.name) == ("fast", "slow")
    assert first.end <= second.start


@pytest.mark.parametrize("slow_write_s", _RACING_SLOW_WRITES)
def test_without_the_wait_a_late_write_takes_a_confirmed_lease(monkeypatch, clock, slow_write_s):
    monkeypatch.setattr(_acquire, "_SLOW_WRITE_RETRY_EXPIRIES", 0.0)
    first, second = _race(monkeypatch, clock, slow_write_s)

    assert first.end > second.start
