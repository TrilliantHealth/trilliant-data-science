import threading
import typing as ty
from concurrent.futures import ThreadPoolExecutor

import pytest

from thds.mops._utils import once

from ..bounded_attempt import WAIT_S, BoundedAttempt


def test_waiters_get_the_error_of_the_failed_attempt_and_a_later_call_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waiters_joined = threading.Semaphore(0)
    started = threading.Event()
    calls: ty.List[str] = []

    class _Attempt(BoundedAttempt):
        on_wait = staticmethod(waiters_joined.release)

    monkeypatch.setattr(once, "_Attempt", _Attempt)
    once_ = once.Once()

    def failing() -> None:
        calls.append("failing")
        started.set()
        for _ in range(2):  # fails only after both waiters are waiting on this attempt
            assert waiters_joined.acquire(timeout=WAIT_S)

        raise OSError("injected failure")

    with ThreadPoolExecutor(3) as pool:
        runner = pool.submit(once_.run_once, "a", failing)
        assert started.wait(WAIT_S)
        waiters = [
            pool.submit(once_.run_once, "a", lambda: calls.append("waiter-ran")) for _ in range(2)
        ]

        for future in [runner, *waiters]:
            with pytest.raises(OSError, match="injected failure"):
                future.result(WAIT_S)

    assert calls == ["failing"]

    once_.run_once("a", lambda: calls.append("retry"))
    once_.run_once("a", lambda: calls.append("not-reused"))
    assert calls == ["failing", "retry"]


def test_success_is_reused_by_later_calls() -> None:
    once_ = once.Once()
    calls: ty.List[int] = []

    once_.run_once("a", lambda: calls.append(1))
    once_.run_once("a", lambda: calls.append(2))

    assert calls == [1]
