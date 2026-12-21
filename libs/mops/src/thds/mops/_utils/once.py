import threading
import typing as ty

FNone = ty.TypeVar("FNone", bound=ty.Callable[[], None])


class _Attempt:
    def __init__(self) -> None:
        self.done = threading.Event()
        self.error: ty.Optional[BaseException] = None


class Once:
    """Uses unique IDs to guarantee that an operation has only run
    successfully once in the lifetime of this object, and waits for it to be complete.

    If the running attempt raises, everyone already waiting on it gets that
    exception, and the next call with the same ID runs the operation again.

    Is a potential source of memory leaks, since each successful attempt will be
    stored until the entire Once object is disposed.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.attempts: ty.Dict[ty.Hashable, _Attempt] = dict()

    def run_once(self, run_id: ty.Hashable, f: FNone) -> None:
        with self.lock:
            attempt = self.attempts.get(run_id)
            needs_run = attempt is None
            if attempt is None:
                attempt = self.attempts[run_id] = _Attempt()

        if not needs_run:
            attempt.done.wait()
            if attempt.error is not None:
                raise attempt.error

            return

        try:
            f()
        except BaseException as e:
            attempt.error = e
            with self.lock:
                del self.attempts[run_id]
            raise
        finally:
            attempt.done.set()
