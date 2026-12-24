import concurrent.futures
import typing as ty

from thds.core import futures


class CancelledWhileRunning(concurrent.futures.CancelledError):
    """A FutureShim's future raises this when it was cancelled but its work may still be running.

    The runner holds the invocation's lease until the work ends. `on_work_ended` registers a
    callback that is called once then, whatever the outcome, with the finished future.
    """

    def __init__(
        self,
        message: str,
        on_work_ended: ty.Callable[[ty.Callable[[futures.PFuture], None]], None],
    ) -> None:
        super().__init__(message)
        self.on_work_ended = on_work_ended
        # not the future itself, because cancelling that would release a running job's lease.

    def __reduce__(self) -> tuple:
        return concurrent.futures.CancelledError, self.args
        # `on_work_ended` belongs to this process, and usually cannot be pickled.
