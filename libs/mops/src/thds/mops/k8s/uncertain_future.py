import collections
import threading
import time
import typing as ty

# we use concurrent.futures.Future as an implementation detail, but it's communicated
# as core.futures.PFuture to give us the flexibility to change the implementation later if needed.
from concurrent.futures import Future, InvalidStateError
from dataclasses import dataclass
from uuid import uuid4

from typing_extensions import Self

from thds import core

R_0 = ty.TypeVar("R_0", contravariant=True)  # R-naught - the thing that might resolve a Future.
# a value for this type may never be None.

R = ty.TypeVar("R")
# the Result type of the Future. These are allowed to be None, since some Futures may
# resolve but not return a value.


class NotYetDone:
    pass


_LastSeenAt = float  # type alias for the last seen time of the Future, in seconds since epoch


FutureInterpreter = ty.Callable[[ty.Optional[R_0], _LastSeenAt], ty.Union[R, NotYetDone]]
# a FutureInterpreter is a function that takes an object R_0 and the time.monotonic() at
# which it was last seen, and returns either NotYetDone (if the status is still in progress) or
# the actual Future result of type R, or, if the status is failure,
# _raises_ an appropriate Exception.


class _FutureInterpretationShim(ty.Generic[R_0, R]):
    def __init__(self, interpreter: FutureInterpreter[R_0, ty.Union[NotYetDone, R]]) -> None:
        self.future = Future[R]()
        self._interpreter = interpreter
        self._id = uuid4().hex  # has an id so it can be hashed and therefore easily found in a set

    def __hash__(self) -> int:
        return hash(self._id)

    def _settle(self, settle: ty.Callable[[ty.Any], None], value: ty.Any) -> bool:
        try:
            settle(value)
            return True
        except InvalidStateError:
            return False  # lost the race between check and set - resolved concurrently

    def decide(self, r_0: ty.Optional[R_0], last_seen_at: float) -> ty.Optional[ty.Callable[[], bool]]:
        """None while the Future is still in progress. Otherwise a function that settles the
        Future with the decision and returns False if something else settled it first."""
        try:
            interpretation = self._interpreter(r_0, last_seen_at)
        except Exception as e:
            return lambda error=e: self._settle(self.future.set_exception, error)

        if isinstance(interpretation, NotYetDone):
            return None

        return lambda: self._settle(self.future.set_result, interpretation)

    def interpret(self, r_0: ty.Optional[R_0], last_seen_at: float) -> ty.Optional[Self]:
        """First and foremost - this _must_ be treated as an object that the creator
        is ultimately responsible for calling on a semi-regular basis. It represents a
        likely deadlock for the holder of the Future if it is never called.

        Return None if the Future is still in progress and should not be unregistered.
        Return self if the Future is done and should be unregistered.
        """
        if self.future.done():
            return self  # already resolved by another code path (e.g. batch submit vs k8s watch race)

        settle = self.decide(r_0, last_seen_at)
        if settle is None:
            return None  # do nothing and do not unregister - the status is still in progress.

        settle()
        return self


K = ty.TypeVar("K")  # Key type for the UncertainFuturesTracker


@dataclass
class _FuturesState(ty.Generic[R_0]):
    """Represents a single 'observable' that may have multiple Futures (and therefore interpretations) associated with it."""

    futshims: set[_FutureInterpretationShim[R_0, ty.Any]]
    last_seen_at: float
    last_checked_at: float = 0.0
    # when gc_stale last asked the interpreters about this key without new information.


def official_timer() -> float:
    # we don't need any particular meaning to the time.
    return time.monotonic()


class UncertainFuturesTracker(ty.Generic[K, R_0]):
    """This class represents a kind of Future where we cannot be guaranteed that we will ever see
    any further information about it, because we do not control the source of the data.

    A good example would be a Kubernetes object that we are watching - we may _think_ that a Job will be created,
    but there are race conditions galore in terms of actually looking for that object.

    Silence about an object we have seen is not evidence that it is gone; the interpreter
    decides what silence means, given the last seen time.

    The danger with this uncertainty is that Futures represent implicit deadlocks - if we
    never resolve the Future, then a caller may be waiting for it forever. Therefore, we
    ask the original requestor of the Future to specify how long they are willing to wait
    to get a result, after which point we will resolve the Future as an exception.

    Notably, once we have seen an object, we will not ever remove it from our tracking list.
    This implies a certain amount of memory growth over time, but it avoids race conditions
    between producers and consumers of the Futures.
    """

    def __init__(self, allowed_stale_seconds: float) -> None:
        self._keyed_futures_state = collections.OrderedDict[K, _FuturesState[R_0]]()
        # ordered from least-recently-seen to most-recently-seen, so that we can easily garbage collect
        # potentially stale Futures, which will be at the front of the OrderedDict.
        self._lock = threading.Lock()  # i don't trust ordered dict operations to be thread-safe.
        self._check_stale_seconds = allowed_stale_seconds

    def create(self, key: K, interpreter: FutureInterpreter[R_0, R]) -> core.futures.PFuture[R]:
        futshim = _FutureInterpretationShim(interpreter)
        with self._lock:
            if key not in self._keyed_futures_state:
                self._keyed_futures_state[key] = _FuturesState({futshim}, last_seen_at=official_timer())
                # never seen and therefore should be at the end (least stale)
            else:
                # maintain our ordered dict so we can handle garbage collection of stale Futures.
                self._keyed_futures_state[key].futshims.add(futshim)

        return futshim.future

    def _interpret_event(self, fut_state: _FuturesState[R_0], r_0: ty.Optional[R_0]) -> None:
        """Interpret an event for all futures associated with a given state."""
        with self._lock:
            futshims = list(fut_state.futshims)
            # the watch thread and the stale sweep may interpret the same key at once.
        for future_shim_that_is_done in core.parallel.yield_results(
            [
                core.thunks.thunking(futshim.interpret)(r_0, fut_state.last_seen_at)
                for futshim in futshims
            ],
            progress_logger=core.log.getLogger(__name__).debug,
            named="UncertainFuturesTracker.update",
        ):
            if future_shim_that_is_done is not None:
                # the Future is done, so we can remove it from the list of Futures.
                with self._lock:
                    fut_state.futshims.discard(future_shim_that_is_done)

    def update(self, key: ty.Optional[K], r_0: ty.Optional[R_0]) -> None:
        """Update the keyed Futures based on their interpreters.

        This method only updates the specific key's state and interprets the event.
        It does NOT run garbage collection for stale futures - call gc_stale() separately
        when appropriate (e.g., rate-limited by time).

        If `key` is None, this is a no-op. Use gc_stale() to check stale futures.
        """
        if key is None:
            return

        with self._lock:
            if key not in self._keyed_futures_state:
                self._keyed_futures_state[key] = _FuturesState(set(), last_seen_at=official_timer())
            else:
                # maintain our ordered dict so we can handle garbage collection of stale Futures.
                self._keyed_futures_state.move_to_end(key)
                self._keyed_futures_state[key].last_seen_at = official_timer()

        if fut_state := self._keyed_futures_state.get(key):
            self._interpret_event(fut_state, r_0)

    def has_active_futures(self) -> bool:
        """True if any tracked key has unresolved futures."""
        with self._lock:
            return any(fs.futshims for fs in self._keyed_futures_state.values())

    def _decide_stale(self, key: K, last_seen_at: float, now: float) -> bool:
        """True if a decision made without new information settled at least one Future.

        The interpreters run outside the lock. Their decisions are discarded if the watch
        saw the key while they ran, since that event was interpreted with fresher news.
        """
        with self._lock:
            state = self._keyed_futures_state[key]
            state.futshims.difference_update([f for f in state.futshims if f.future.done()])
            # settled elsewhere, e.g. canceled by the caller.
            if (
                state.last_seen_at != last_seen_at
                or not state.futshims
                or now <= state.last_checked_at + self._check_stale_seconds
            ):
                return False

            futshims = list(state.futshims)

        decisions = [
            (futshim, settle)
            for futshim, settle in core.parallel.yield_results(
                [
                    core.thunks.thunking(lambda f: (f, f.decide(None, last_seen_at)))(futshim)
                    for futshim in futshims
                ],
                progress_logger=core.log.getLogger(__name__).debug,
                named="UncertainFuturesTracker.gc_stale",
            )
            if settle is not None
        ]
        with self._lock:
            state.last_checked_at = official_timer()
            state.futshims.difference_update([f for f in futshims if f.future.done()])
            if state.last_seen_at != last_seen_at:
                return False

            claimed = [settle for futshim, settle in decisions if futshim in state.futshims]
            state.futshims.difference_update(futshim for futshim, _ in decisions)

        return any([settle() for settle in claimed])
        # settle outside the lock, because settling runs the Future's done-callbacks.

    def gc_stale(self) -> list[tuple[K, float]]:
        """Garbage collect any Futures that haven't been updated in a while.

        Call this periodically (e.g., every 30 seconds) rather than on every update.
        Futures are ordered by last_seen_at, so we stop checking once we hit a non-stale one.
        A stale key is asked again only once another stale period has passed since it was
        last asked, because an interpreter may make a slow API call to decide. Run one
        sweep at a time.

        Returns (key, last_seen_at) for each key that had Futures resolved by this pass.
        """
        with self._lock:
            snapshot = [(key, state.last_seen_at) for key, state in self._keyed_futures_state.items()]
        now = official_timer()
        resolved = list[tuple[K, float]]()
        for key, last_seen_at in snapshot:
            if now <= last_seen_at + self._check_stale_seconds:
                # these are ordered, so once we see one that's not stale, we can stop checking.
                # this prevents us from having to do O(N) checks for every update.
                break

            if self._decide_stale(key, last_seen_at, now):
                resolved.append((key, last_seen_at))

        return resolved
