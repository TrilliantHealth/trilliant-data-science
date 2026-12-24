import typing as ty
from datetime import datetime, timezone

import kubernetes.config
import urllib3.exceptions
from kubernetes import client

from . import auth, config, narrow
from ._shared import logger
from .retry import k8s_sdk_retry
from .target import K8sTarget, resolve_target
from .watch import EventType, WatchingObjectSource, watch_forever


def _batch_api(target: K8sTarget) -> client.BatchV1Api:
    return client.BatchV1Api(api_client=auth.api_client(target.kubeconfig_context))


@k8s_sdk_retry()
def _get_job(target: K8sTarget, job_name: str) -> ty.Optional[client.models.V1Job]:
    logger.debug(f"Reading job {job_name}")
    return _batch_api(target).read_namespaced_job(
        namespace=target.namespace,
        name=job_name,
    )


_JOB_SOURCE = WatchingObjectSource(
    lambda target, _: _batch_api(target).list_namespaced_job,
    narrow.name_of,
    _get_job,
    typename="Job",
)


def job_source() -> WatchingObjectSource[client.models.V1Job]:
    return _JOB_SOURCE


def get_job(job_name: str, target: ty.Optional[K8sTarget] = None) -> ty.Optional[client.models.V1Job]:
    return _JOB_SOURCE.get(job_name, target=target)


class EmptyJobReadError(Exception):
    pass


_API_ERRORS = (
    client.exceptions.ApiException,
    urllib3.exceptions.HTTPError,
    kubernetes.config.ConfigException,
)
READ_ERRORS = (*_API_ERRORS, EmptyJobReadError)


@k8s_sdk_retry(max_retries=2)
def read_job(job_name: str, target: K8sTarget | None = None) -> client.models.V1Job | None:
    """Bypasses the watch cache. None only for a 404; raises one of READ_ERRORS otherwise."""
    target = target or resolve_target()
    try:
        job = _batch_api(target).read_namespaced_job(
            namespace=target.namespace,
            name=job_name,
            _request_timeout=(
                config.k8s_watch_connection_timeout_seconds(),
                config.k8s_watch_read_timeout_seconds(),
            ),
        )
    except client.exceptions.ApiException as e:
        if e.status == 404:
            return None

        raise

    if job is None:
        raise EmptyJobReadError(f"Reading Job {job_name} returned success with no Job")

    return job


def job_was_deleted(job_name: str, target: ty.Optional[K8sTarget] = None) -> bool:
    """The watch saw the Job deleted. `get_job` still returns its final state."""
    return _JOB_SOURCE.was_deleted(job_name, target=target)


class JobDeletion(ty.NamedTuple):
    deleted: bool
    refusal: Exception | None = None
    """Set if the Job may still be running. None if it was deleted or was already gone."""


@k8s_sdk_retry()
def _delete_job(job_name: str, target: K8sTarget) -> JobDeletion:
    try:
        _batch_api(target).delete_namespaced_job(
            name=job_name, namespace=target.namespace, propagation_policy="Foreground"
        )
        logger.info(f"Deleted job {target}/{job_name}")
        return JobDeletion(True)
    except client.exceptions.ApiException as e:
        if e.status == 404:
            logger.info(f"Job {target}/{job_name} already gone; nothing to delete")
            return JobDeletion(False)

        logger.exception(f"Failed to delete job {target}/{job_name}; the pod will run to completion")
        return JobDeletion(False, e)


def request_job_deletion(job_name: str, target: ty.Optional[K8sTarget] = None) -> JobDeletion:
    """`delete_job`, for a caller that must tell a Job already gone from one not deleted."""
    target = target or resolve_target()
    try:
        return _delete_job(job_name, target)
    except _API_ERRORS as e:
        logger.exception(f"Could not ask Kubernetes to delete job {target}/{job_name}")
        return JobDeletion(False, e)


def delete_job(job_name: str, target: ty.Optional[K8sTarget] = None) -> bool:
    """Delete a Job, cascading to its pod(s). Returns True if the Job was
    deleted, False if it couldn't be - for ANY reason. `propagation_policy=
    "Foreground"` deletes the Job's dependents (the pod) too - deleting just the
    pod is wrong, the Job controller would recreate it.

    Never raises: this backs a future's `cancel()`, and like
    `concurrent.futures.Future.cancel()` (pure local state, bool-only) cancel
    must be infallible from the caller's view. mops does not try to classify the
    many ways the shim's delete can fail (forbidden, throttled, API-server down,
    admission webhook, ...) into a raise-vs-return taxonomy - any failure to
    effect the delete collapses to False. `request_job_deletion` returns the
    distinction, and the logs preserve it: a 404 (Job already gone) is the one
    expected non-success and logs quietly; everything else logs with a full
    stack trace so nothing is swallowed silently (e.g. a 403 = the orchestrator
    SA lacks `delete` on jobs.batch, an RBAC gap worth fixing)."""
    return request_job_deletion(job_name, target).deleted


# https://github.com/kubernetes/kubernetes/issues/68712#issuecomment-514008330
# https://kubernetes.io/docs/concepts/workloads/controllers/job/#terminal-job-conditions


def job_completion_time(job: client.models.V1Job) -> ty.Optional[datetime]:
    if not job.status:
        return None

    if job.status.completion_time:
        return job.status.completion_time

    for condition in narrow.required(job.status, "status").conditions or tuple():
        if condition.type == "Complete" and condition.status == "True":
            return (
                condition.last_transition_time
                if condition.last_transition_time
                else datetime.now(tz=timezone.utc)
            )

    return None


def is_job_succeeded(job: client.models.V1Job) -> bool:
    return bool(job_completion_time(job))


def is_job_failed(job: client.models.V1Job) -> bool:
    if not job.status:
        return False

    for condition in narrow.required(job.status, "status").conditions or tuple():
        if condition.type == "Failed" and condition.status == "True":
            return True

    return False


def is_mops_exception_failure(job: client.models.V1Job) -> bool:
    """True when the job failed because the user function raised an exception.

    The mops entry point exits with MOPS_EXCEPTION_EXIT_CODE, which triggers the
    podFailurePolicy FailJob rule. k8s records this as reason='PodFailurePolicy'.
    The serialized exception is already in blob storage — the caller should retrieve
    it via the normal result-reading path rather than raising K8sJobFailedError.
    """
    for condition in narrow.required(job.status, "status").conditions or tuple():
        if condition.reason == "PodFailurePolicy" and condition.status == "True":
            return True

    return False


def watch_jobs(
    namespace: str, timeout: ty.Optional[int] = None
) -> ty.Iterator[ty.Tuple[client.models.V1Job, EventType]]:
    yield from watch_forever(
        lambda target, _: _batch_api(target).list_namespaced_job,
        resolve_target(namespace=namespace or None),
        typename="Job",
        timeout=timeout,
    )


def watch_jobs_cli() -> None:
    import argparse
    from datetime import datetime

    parser = argparse.ArgumentParser(description="Watch Kubernetes jobs")
    parser.add_argument("namespace", help="Kubernetes namespace to watch")
    parser.add_argument("--timeout", type=int, help="Timeout in seconds", default=None)
    args = parser.parse_args()

    for job, event_type in watch_jobs(args.namespace, timeout=args.timeout):
        completion_time = job_completion_time(job)
        creation_time = narrow.required(
            narrow.required(job.metadata, "metadata").creation_timestamp, "creation_timestamp"
        )

        status = ""
        if is_job_failed(job):
            status = "FAILED"
        elif completion_time := job_completion_time(job):
            job_duration = completion_time - creation_time
            status = f"completed_after={job_duration}"
        else:
            status = "incomplete" + " " * 20

        print(
            datetime.now().isoformat(),
            f"{event_type:<10}",
            f"{narrow.name_of(job):<64}",
            creation_time,
            status,
        )


if __name__ == "__main__":
    watch_jobs_cli()
