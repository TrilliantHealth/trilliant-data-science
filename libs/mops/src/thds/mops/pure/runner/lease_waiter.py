"""Shared waiter for lease-blocked invocations.

When submit() finds another process holding an invocation's lease, it registers the wait
here and returns a pending future immediately, instead of parking its thread in a
sleep/check loop. A scheduler daemon thread keeps the due times of all awaited invocations
with exponential backoff and hands each due one to a small pool of poll workers. A poll
either resolves the future with the other caller's now-existing result, takes over an
expired lease (dispatching our own invocation on a fresh thread), or asks to be
rescheduled. A slow storage read occupies one poll worker, so it delays polls of unrelated
invocations only when every worker is busy: one blocked read leaves the other workers free,
while as many blocked reads as workers stall the queue.

Each invocation has at most one poll in flight. A wakeup that arrives during a poll is
recorded and applied when that poll finishes, so it never runs two polls concurrently.
When the lease holder is a thread in this same process, the waiter also subscribes to the
holder's completion (see same_process_in_flight.py) and wakes the moment it settles,
instead of waiting out the timed backoff.

No future may ever be stranded: every failure path, including errors inside the poll
itself, settles the future with an exception.
"""

import concurrent.futures
import contextvars
import heapq
import itertools
import queue
import threading
import time
import typing as ty
from dataclasses import dataclass

from thds.core import cache, futures, log
from thds.termtool.colorize import colorized, make_colorized_out

from .._futures import ExecutionKind, MopsFuture
from ..core import lease, metadata
from . import same_process_in_flight

logger = log.getLogger(__name__)
_LogAwaited = make_colorized_out(colorized(fg="white", bg="#800080"), out=logger.info, fmt_str=" {} ")

# The backoff starts fast enough that a result produced in seconds is picked up in
# seconds (1+2+4+8: a <10s result is seen by ~15s), and is capped so long waits poll
# storage no more often than every _MAX_BACKOFF_S.
_INITIAL_BACKOFF_S = 1.0
_MAX_BACKOFF_S = 22.0
_LOG_INTERVAL_S = 6 * _MAX_BACKOFF_S  # ~2 minutes between repeat 'still waiting' logs
_POLL_WORKERS = 4

R = ty.TypeVar("R")
ValueAndMetadata = tuple[R, metadata.ResultMetadata | None]


def _resolved_tuple_future(
    value_and_metadata: "ValueAndMetadata[R]",
    execution_kind: ExecutionKind = "shared",
) -> "MopsFuture[ValueAndMetadata[R]]":
    return MopsFuture(futures.resolved(value_and_metadata), "", execution_kind)


def _unpickled(future: "futures.PFuture[ValueAndMetadata[R]]") -> "futures.PFuture[ValueAndMetadata[R]]":
    return MopsFuture(future, "", "computed")


class _AwaitedFuture(concurrent.futures.Future, ty.Generic[R]):
    """Yields (value, result_metadata) for a lease-blocked invocation.

    MopsFutures cross process boundaries via pickle, and the waiter daemon that would
    resolve this future dies with the process that created it - so a pending instance
    cannot cross as-is. Pickling one:

    - after a lease takeover, delegates to our own invocation's future, which is
      picklable and lazily resumable in the receiving process - the same object a
      first-try lease acquisition would have handed out;
    - while still waiting on another process's live lease, blocks until resolution,
      reproducing the pre-3.25 behavior where a lease-blocked submit() did not return
      until the wait was over. If the awaited invocation failed, pickling raises its
      exception.
    """

    def __init__(self, memo_uri: str) -> None:
        super().__init__()
        self.memo_uri = memo_uri
        self.execution_kind: ExecutionKind = "shared"
        self._takeover_future: MopsFuture[R] | None = None

    def __reduce__(self) -> tuple:
        takeover_future = self._takeover_future
        if takeover_future is not None and not self.done():
            return _unpickled, (takeover_future.tuple_future(),)

        if not self.done():
            logger.info(
                "Pickling a pending awaited-lease future for %s - blocking until it resolves.",
                self.memo_uri,
            )
        return _resolved_tuple_future, (self.result(), self.execution_kind)


@dataclass
class _AwaitedLease(ty.Generic[R]):
    memo_uri: str
    what: str  # 'value' or 'result', matching the runner's log phrasing
    outer: "_AwaitedFuture[R]"
    check_result: ty.Callable[[], ty.Any | None]
    unwrap: ty.Callable[[ty.Any], "ValueAndMetadata[R]"]  # raises memoized exceptions
    acquire_lease: ty.Callable[[], lease.LeaseAcquired | None]
    invoke_with_lease: ty.Callable[[lease.LeaseAcquired], MopsFuture[R]]
    backoff_s: float
    waiting_since: float
    next_log_at: float
    context: contextvars.Context
    subscribed_holder: same_process_in_flight.Completes | None = None
    in_flight: bool = False  # a poll for this item is queued or running
    next_due: float | None = None  # due time of this item's live entry in _HEAP
    wake_at: float | None = None  # earliest wakeup requested while a poll was in flight


def _settle(do_settle: ty.Callable[[], None]) -> None:
    # tolerate exactly the race where the caller cancelled the future between our
    # done() check and this write - a terminal future has nothing to deliver.
    try:
        do_settle()
    except concurrent.futures.InvalidStateError:
        pass


def _bridge(outer: "concurrent.futures.Future[ValueAndMetadata[R]]", mops_future: MopsFuture[R]) -> None:
    """Copy a finished MopsFuture's outcome onto the outer tuple-future."""
    try:
        value = mops_future.result()
    except BaseException as e:  # noqa: B036 - includes CancelledError; delivered to waiters
        exc = e
        _settle(lambda: outer.set_exception(exc))
        return

    _settle(lambda: outer.set_result((value, mops_future.result_metadata)))


def _take_over(item: _AwaitedLease, lease_owned: lease.LeaseAcquired) -> None:
    """Runs on its own (non-daemon) thread: with a synchronous shim, dispatch blocks for
    the entire computation, and we must neither stall the waiter daemon nor let process
    exit kill the work mid-flight."""
    try:
        mops_future = item.invoke_with_lease(lease_owned)
    except BaseException as e:  # noqa: B036 - e.g. SystemExit; nothing else settles it
        exc = e
        logger.exception("Takeover invocation for %s failed.", item.memo_uri)
        _settle(lambda: item.outer.set_exception(exc))
        return

    item.outer._takeover_future = mops_future  # from here on, pickling delegates instead of blocking
    mops_future.add_done_callback(lambda _f: _bridge(item.outer, mops_future))


_HEAP: list[tuple[float, int, _AwaitedLease]] = []
_HEAP_LOCK = threading.Lock()
_ITEM_ADDED = threading.Event()
_HEAP_TIEBREAKER = itertools.count()  # _AwaitedLease itself is not orderable
_POLL_QUEUE: "queue.SimpleQueue[_AwaitedLease]" = queue.SimpleQueue()


def _schedule(item: _AwaitedLease, due: float) -> None:
    """`due` is a time.monotonic() value. Keeps at most one live heap entry per item: an
    earlier request replaces a later one, and a later request is dropped."""
    with _HEAP_LOCK:
        if item.in_flight:
            item.wake_at = due if item.wake_at is None else min(item.wake_at, due)
            return
        if item.next_due is not None and item.next_due <= due:
            return
        item.next_due = due
        heapq.heappush(_HEAP, (due, next(_HEAP_TIEBREAKER), item))
    _ITEM_ADDED.set()


def _subscribe_in_process(item: _AwaitedLease) -> None:
    item.subscribed_holder = same_process_in_flight.subscribe(
        item.memo_uri, item.subscribed_holder, lambda: _schedule(item, time.monotonic())
    )


def _poll(item: _AwaitedLease) -> float | None:
    """One check/acquire attempt. Returns seconds until the next poll, or None if this
    invocation no longer needs polling (settled, taken over, or cancelled)."""
    if item.outer.done():  # cancelled by the caller - stop polling.
        return None

    result = item.check_result()
    if result is not None:
        _LogAwaited(
            f"{item.what} for {item.memo_uri} was found after waiting"
            f" {time.monotonic() - item.waiting_since:.0f}s for the lease."
        )
        try:
            value_and_md = item.unwrap(result)
        except Exception as e:  # includes the memoized exception, if the result was an Error
            exc = e
            _settle(lambda: item.outer.set_exception(exc))
            return None

        _settle(lambda: item.outer.set_result(value_and_md))
        return None

    lease_owned = item.acquire_lease()
    if lease_owned is not None:
        item.outer.execution_kind = "computed"
        logger.info(f"Took over expired lease for {item.memo_uri} - invoking ourselves.")
        threading.Thread(target=_take_over, args=(item, lease_owned), name="mops-lease-takeover").start()
        return None

    _subscribe_in_process(item)
    if time.monotonic() >= item.next_log_at:
        _LogAwaited(
            f"{item.what} for {item.memo_uri} does not exist, but the lease is held by"
            f" another caller. Still waiting after"
            f" {time.monotonic() - item.waiting_since:.0f}s."
        )
        item.next_log_at = time.monotonic() + _LOG_INTERVAL_S
    item.backoff_s = min(item.backoff_s * 2, _MAX_BACKOFF_S)
    return item.backoff_s


def _poll_and_reschedule(item: _AwaitedLease) -> None:
    try:
        delay_s = item.context.run(_poll, item)
    except BaseException as e:  # noqa: B036 - SystemExit must not kill the worker
        # e.g. a network failure during check/acquire. Fail the future, exactly as the
        # pre-3.25 blocking wait raised out of submit().
        exc = e
        logger.exception(
            "Error while awaiting the lease for %s; failing the invocation future.", item.memo_uri
        )
        _settle(lambda: item.outer.set_exception(exc))
        delay_s = None

    with _HEAP_LOCK:
        item.in_flight = False
        wake_at, item.wake_at = item.wake_at, None

    if delay_s is None:  # settled, taken over, or cancelled: nothing more to poll
        return

    due = time.monotonic() + delay_s
    _schedule(item, due if wake_at is None else min(due, wake_at))


def _dispatch_due() -> None:
    while True:
        with _HEAP_LOCK:
            if not _HEAP or _HEAP[0][0] > time.monotonic():
                return

            due, _, item = heapq.heappop(_HEAP)
            if item.next_due != due:  # superseded by an earlier entry for this item
                continue

            item.next_due = None
            item.in_flight = True
        _POLL_QUEUE.put(item)


def _waiter_daemon() -> None:
    while True:
        with _HEAP_LOCK:
            next_wakeup = _HEAP[0][0] if _HEAP else None

        if next_wakeup is None:
            _ITEM_ADDED.wait()
            _ITEM_ADDED.clear()
            continue

        if _ITEM_ADDED.wait(timeout=max(0.0, next_wakeup - time.monotonic())):
            _ITEM_ADDED.clear()  # a new item may be due sooner - re-evaluate.
            continue

        _dispatch_due()


def _poll_worker() -> None:
    while True:
        _poll_and_reschedule(_POLL_QUEUE.get())


@cache.locking
def _ensure_daemon() -> None:
    threading.Thread(target=_waiter_daemon, daemon=True, name="mops-lease-waiter").start()
    for n in range(_POLL_WORKERS):
        threading.Thread(target=_poll_worker, daemon=True, name=f"mops-lease-poll-{n}").start()


def future_awaiting_lease(
    memo_uri: str,
    *,
    what: str,
    check_result: ty.Callable[[], ty.Any | None],
    unwrap: ty.Callable[[ty.Any], "ValueAndMetadata[R]"],
    acquire_lease: ty.Callable[[], lease.LeaseAcquired | None],
    invoke_with_lease: ty.Callable[[lease.LeaseAcquired], MopsFuture[R]],
) -> "concurrent.futures.Future[ValueAndMetadata[R]]":
    """Register a lease-blocked invocation with the shared waiter and return a pending
    future of (value, result_metadata). Never blocks.

    The future resolves with another process's result, with our own invocation's result
    after taking over an expired lease, or with an exception - either a memoized one or
    any error encountered while waiting. Cancelling it stops the polling; it does not
    (and could not) cancel the other process's work.
    """
    now = time.monotonic()
    item = _AwaitedLease(
        memo_uri=memo_uri,
        what=what,
        outer=_AwaitedFuture(memo_uri),
        check_result=check_result,
        unwrap=unwrap,
        acquire_lease=acquire_lease,
        invoke_with_lease=invoke_with_lease,
        backoff_s=_INITIAL_BACKOFF_S,
        waiting_since=now,
        next_log_at=now + _LOG_INTERVAL_S,
        context=contextvars.copy_context(),
    )
    _LogAwaited(
        f"{what} for {memo_uri} does not exist, but the lease is held by another caller."
        " Waiting for it in the background."
    )
    _ensure_daemon()
    _subscribe_in_process(item)
    _schedule(item, now + item.backoff_s)
    return item.outer
