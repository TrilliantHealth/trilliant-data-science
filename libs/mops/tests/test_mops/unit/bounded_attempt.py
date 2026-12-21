import threading
import typing as ty

from thds.mops._utils import once

WAIT_S = 5


class BoundedAttempt(once._Attempt):
    """An attempt whose waiters raise AssertionError after WAIT_S, so a regression fails instead of hanging.

    Each call to wait() is also reported to `on_wait`, which tells a test that a waiter has
    joined this attempt.
    """

    on_wait: ty.ClassVar[ty.Callable[[], None]] = staticmethod(lambda: None)

    def __init__(self) -> None:
        super().__init__()
        self.done = _BoundedEvent(type(self).on_wait)


class _BoundedEvent(threading.Event):
    def __init__(self, on_wait: ty.Callable[[], None]) -> None:
        super().__init__()
        self._on_wait = on_wait

    def wait(self, timeout: ty.Optional[float] = None) -> bool:
        self._on_wait()
        if not super().wait(WAIT_S):
            raise AssertionError(f"waited {WAIT_S}s for an attempt that was never finished")

        return True
