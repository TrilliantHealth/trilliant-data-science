import threading
import typing as ty
from concurrent.futures import CancelledError, Future, InvalidStateError
from functools import partial

from kubernetes import client

from thds.core import futures, log
from thds.termtool.colorize import colorized

from ..pure.runner.cancellation import CancelledWhileRunning
from . import config, counts, job_failure, uncertain_future
from .job_failure import K8sJobFailedError
from .jobs import (
    READ_ERRORS,
    get_job,
    is_job_failed,
    is_job_succeeded,
    is_mops_exception_failure,
    job_source,
    job_was_deleted,
    read_job,
    request_job_deletion,
)
from .target import K8sTarget, resolve_target

logger = log.getLogger(__name__)

UNUSUAL = colorized(fg="white", bg="orange")
SUCCEEDED = colorized(fg="white", bg="blue")
FAILED = colorized(fg="white", bg="red")


_FINISHED_JOBS = set[str]()
_FINISHED_JOBS_LOCK = threading.Lock()


def _check_newly_finished(job_name: str, target: K8sTarget) -> str:
    # I don't believe it's possible to ever have a Job that both succeeds and fails.
    job_full = f"{target}/{job_name}"
    if job_full in _FINISHED_JOBS:
        return ""

    with _FINISHED_JOBS_LOCK:
        if job_full in _FINISHED_JOBS:
            return ""

        _FINISHED_JOBS.add(job_full)

    launched = counts.LAUNCH_COUNT.value
    return f"- ({launched - counts.inc(counts.FINISH_COUNT)} unfinished of {launched})"


def _interpret_fetched_job(
    job_name: str,
    target: K8sTarget,
    fetched: client.models.V1Job,
    job_seen: bool,
    time_since_last_seen: float,
) -> bool | uncertain_future.NotYetDone:
    if is_job_succeeded(fetched):
        logger.warning(
            UNUSUAL(
                f"Job {job_name} had no recent watch update but EXISTS and SUCCEEDED in k8s "
                f"(JOB_SEEN={job_seen}, stale_for={time_since_last_seen:.1f}s) - recovering"
            )
        )
        return True

    if is_job_failed(fetched):
        if is_mops_exception_failure(fetched):
            logger.info(
                f"Job {job_name} exited with mops exception code (backup fetch) "
                f"(JOB_SEEN={job_seen}, stale_for={time_since_last_seen:.1f}s)"
            )
            return True

        logger.error(
            f"Job {job_name} had no recent watch update but EXISTS and FAILED in k8s "
            f"(JOB_SEEN={job_seen}, stale_for={time_since_last_seen:.1f}s)"
        )
        raise job_failure.job_failed_error(
            f"Job {job_name} failed (found via backup fetch): {fetched.status}",
            job_failure.job_pods(job_name, target),
        )

    logger.info(
        f"Job {job_name} still running (backup fetch confirmed) - "
        f"watch stale for {time_since_last_seen:.1f}s but job is healthy"
    )
    return uncertain_future.NotYetDone()


def _check_job_before_timeout(
    job_name: str, target: K8sTarget, job_seen: bool, time_since_last_seen: float
) -> ty.Union[bool, uncertain_future.NotYetDone, None]:
    """Check actual job state before timing out.

    This is called when we haven't seen updates for a job in a while (staleness timeout).
    The purpose is to recover from watch unreliability - we do a direct API fetch to see
    what's really happening with the job.

    Returns:
        True: Job definitely succeeded - resolve future successfully
        NotYetDone: Job is still running - keep waiting, don't timeout
        None: Can't determine state - proceed with timeout (job doesn't exist or fetch failed)
    """
    try:
        # get_job uses the existing cache + backup fetch abstraction
        fetched = get_job(job_name, target)
        if fetched:
            return _interpret_fetched_job(job_name, target, fetched, job_seen, time_since_last_seen)

        # Job doesn't exist in k8s - this is a real problem, proceed with timeout
        logger.error(
            f"Job {job_name} does not exist in k8s "
            f"(JOB_SEEN={job_seen}, stale_for={time_since_last_seen:.1f}s)"
        )
    except K8sJobFailedError:
        raise  # re-raise job failures
    except Exception as e:
        logger.error(
            f"Backup fetch failed for {job_name}: {type(e).__name__}: {e} "
            f"(JOB_SEEN={job_seen}, stale_for={time_since_last_seen:.1f}s)"
        )

    return None  # proceed with timeout


def _check_seen_job_without_news(
    job_name: str, target: K8sTarget, time_since_last_seen: float
) -> bool | uncertain_future.NotYetDone:
    """A running Job emits no events, so silence is not evidence it is gone. Returns
    False ("unusual success") only on a seen delete or a 404, and NotYetDone when the
    Job cannot be read."""
    if job_was_deleted(job_name, target):
        logger.warning(
            UNUSUAL(
                f"Previously-seen job {job_name} was deleted (the watch saw the delete)"
                " - assuming success!"
            )
        )
        return False

    try:
        fetched = read_job(job_name, target)
    except READ_ERRORS as err:
        logger.warning(
            f"Previously-seen job {job_name} has had no watch update for {time_since_last_seen:.1f}s,"
            f" and a direct read failed ({type(err).__name__}: {err}) - still waiting"
        )
        return uncertain_future.NotYetDone()

    if fetched is None:
        logger.warning(
            UNUSUAL(
                f"Previously-seen job {job_name} no longer exists (a direct read returned 404)"
                " - assuming success!"
            )
        )
        return False

    return _interpret_fetched_job(job_name, target, fetched, True, time_since_last_seen)


def _settle_as_cancelled(future: futures.PFuture[bool], cancelled: CancelledError) -> None:
    if not future.done():
        try:
            future.set_exception(cancelled)
        except InvalidStateError:
            pass  # completed between the check and the settle - the completion wins


class _CancellableJobFuture(futures.PFuture[bool]):
    """Wraps the watch-driven completion future so it can also cancel the Job.

    The watch loop resolves `_job_ended`, which resolves `_outcome`, the future the
    caller sees. They differ only after a refused cancel: the caller's outcome is
    settled while the watch still waits for the Job to end.

    What this adds is `cancel()` -> delete the k8s Job, which is
    what lets cancellation travel down the future chain
    (`MopsFuture.cancel()` -> `_ChainedFuture` -> `LazyFuture` -> here). The Job
    name + target stay closed over in this layer; nothing above ever sees
    them."""

    def __init__(self, inner: futures.PFuture[bool], job_name: str, target: K8sTarget) -> None:
        self._job_ended = inner
        self._outcome = Future[bool]()
        inner.add_done_callback(partial(futures.translate_done, self._outcome, futures.identity))
        self._job_name = job_name
        self._target = target

    def cancel(self) -> bool:
        """Delete the Job (cascading to its pod), then settle the caller's
        outcome as cancelled, whether or not the delete worked. A future the Job's
        own completion already settled is left alone: the completion wins. True
        if deleted, False if it was already gone or Kubernetes did not delete it.

        If the Job is gone, the watch's future is settled too, because a deleted
        Job never reaches a terminal state and the watch loop would never settle
        it. If the Job may still be running, the watch keeps waiting for it, and
        the outcome is a CancelledWhileRunning."""
        deletion = request_job_deletion(self._job_name, self._target)
        if deletion.refusal is None:
            _settle_as_cancelled(self._job_ended, CancelledError(f"Job {self._job_name} was cancelled"))
        else:
            cancelled = CancelledWhileRunning(
                f"Job {self._job_name} was cancelled, but Kubernetes did not delete it"
                " and it may still be running",
                on_work_ended=self._job_ended.add_done_callback,
            )
            cancelled.__cause__ = deletion.refusal
            _settle_as_cancelled(self._outcome, cancelled)

        return deletion.deleted

    def running(self) -> bool:
        return self._outcome.running()

    def done(self) -> bool:
        return self._outcome.done()

    def result(self, timeout: ty.Optional[float] = None) -> bool:
        return self._outcome.result(timeout)

    def exception(self, timeout: ty.Optional[float] = None) -> ty.Optional[BaseException]:
        return self._outcome.exception(timeout)

    def add_done_callback(self, fn: ty.Callable[["futures.PFuture[bool]"], None]) -> None:
        self._outcome.add_done_callback(fn)

    def set_result(self, result: bool) -> None:
        self._job_ended.set_result(result)

    def set_exception(self, exception: BaseException) -> None:
        self._job_ended.set_exception(exception)


def make_job_completion_future(
    job_name: str, *, namespace: str = "", kubeconfig_context: str = ""
) -> futures.PFuture[bool]:
    """This is a natural boundary for a serializable lazy future - something that represents
    work being done across process boundaries (since Kubernetes jobs will be listed via an API.

    If True is returned, the Job has definitely succeeded.

    If False is returned, the Job may have succeeded but we saw no evidence of it.

    If the Job definitely failed, an Exception will be raised.
    """
    target = resolve_target(kubeconfig_context or None, namespace or None)
    # ^ resolved once, here: the interpreter below runs later, on watcher threads, where
    # ambient config must not be consulted.

    JOB_SEEN = False

    def job_completion_interpreter(
        job: ty.Optional[client.models.V1Job], last_seen_at: float
    ) -> ty.Union[uncertain_future.NotYetDone, bool]:
        nonlocal JOB_SEEN
        if not job:
            time_since_last_seen = uncertain_future.official_timer() - last_seen_at
            if JOB_SEEN:
                return _check_seen_job_without_news(job_name, target, time_since_last_seen)

            if time_since_last_seen > config.k8s_watch_object_stale_seconds():
                # this is 5 minutes by default as of 2025-07-15.
                # Before timing out, check the actual job state - we might be able to recover
                recovery_result = _check_job_before_timeout(
                    job_name, target, JOB_SEEN, time_since_last_seen
                )
                if recovery_result is not None:
                    return recovery_result

                raise TimeoutError(
                    f"Job {job_name} has not been seen for {time_since_last_seen:.1f} seconds - assuming failure!"
                )

            # we don't know what's going on but things aren't truly stale yet.
            return uncertain_future.NotYetDone()

        JOB_SEEN = True

        if is_job_succeeded(job):
            newly_succeeded = _check_newly_finished(job_name, target)
            if newly_succeeded:
                logger.info(SUCCEEDED(f"Job {job_name} Succeeded! {newly_succeeded}"))
            return True

        if is_job_failed(job):
            newly_failed = _check_newly_finished(job_name, target)
            if is_mops_exception_failure(job):
                # The user function raised — the exception is serialized in blob storage.
                # Return True so PostShimResultGetter reads it via the normal path.
                if newly_failed:
                    logger.info(f"Job {job_name} exited with mops exception code {newly_failed}")
                return True

            if newly_failed:
                logger.error(FAILED(f"Job {job_name} Failed! {newly_failed}"))
            raise job_failure.job_failed_error(
                f"Job {job_name} has failed with status: {job.status}",
                job_failure.job_pods(job_name, target),
            )

        return uncertain_future.NotYetDone()  # job is still in progress

    return _CancellableJobFuture(
        job_source().create_future(job_completion_interpreter, job_name, target=target),
        job_name=job_name,
        target=target,
    )


def make_lazy_completion_future(
    job_name: str, *, namespace: str = "", kubeconfig_context: str = ""
) -> futures.LazyFuture[bool]:
    """This is a convenience function that will create a job completion future and then
    immediately process it, returning the result. See docs on function above.
    """
    target = resolve_target(kubeconfig_context or None, namespace or None)
    # ^ resolve eagerly - the LazyFuture realizes later, possibly on a thread where ambient
    # config must not be consulted.
    return futures.make_lazy(make_job_completion_future)(
        job_name,
        namespace=target.namespace,
        kubeconfig_context=target.kubeconfig_context,
    )
