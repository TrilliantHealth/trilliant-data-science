import contextlib
import typing as ty
from unittest import mock

import kubernetes.config
import pytest
import urllib3
import urllib3.exceptions
from kubernetes import client

from thds.mops import k8s
from thds.mops.k8s import auth, job_failure, job_future
from thds.mops.k8s.target import K8sTarget

_TARGET = K8sTarget(kubeconfig_context="ctx-z", namespace="ns-y")


def _pod(reason: str, memory_limit: str = "") -> client.V1Pod:
    return client.V1Pod(
        spec=client.V1PodSpec(
            containers=[
                client.V1Container(
                    name="main",
                    resources=client.V1ResourceRequirements(
                        limits={"memory": memory_limit} if memory_limit else None
                    ),
                )
            ]
        ),
        status=client.V1PodStatus(
            container_statuses=[
                client.V1ContainerStatus(
                    name="main",
                    image="img",
                    image_id="",
                    ready=False,
                    restart_count=0,
                    state=client.V1ContainerState(
                        terminated=client.V1ContainerStateTerminated(exit_code=137, reason=reason)
                    ),
                )
            ]
        ),
    )


def test_oom_killed_pod_raises_the_oom_error_naming_the_container_and_its_limit() -> None:
    err = job_failure.job_failed_error("Job j failed", [_pod("OOMKilled", "240G")])
    assert isinstance(err, k8s.K8sJobOOMKilledError)
    assert str(err) == "Job j failed; OOM-killed: main (memory limit 240G)"


def test_oom_error_is_still_a_job_failure_for_existing_handlers() -> None:
    with pytest.raises(k8s.K8sJobFailedError):
        raise job_failure.job_failed_error("Job j failed", [_pod("OOMKilled")])


@pytest.mark.parametrize("pods", [[_pod("Error")], [client.V1Pod()], []])
def test_other_failures_raise_the_plain_job_failure(pods: list[client.V1Pod]) -> None:
    err = job_failure.job_failed_error("Job j failed", pods)
    assert type(err) is k8s.K8sJobFailedError
    assert str(err) == "Job j failed"


def test_job_pods_lists_by_job_name_label() -> None:
    with mock.patch.object(auth, "api_client"), mock.patch.object(client, "CoreV1Api") as api:
        api.return_value.list_namespaced_pod.return_value = client.V1PodList(items=[_pod("OOMKilled")])
        assert len(job_failure.job_pods("job-x", _TARGET)) == 1
        assert (
            api.return_value.list_namespaced_pod.call_args.kwargs["label_selector"] == "job-name=job-x"
        )


_POOL = urllib3.HTTPConnectionPool("api.example")
_LOOKUP_FAILURES = {
    "forbidden": client.exceptions.ApiException(status=403),
    "connection": urllib3.exceptions.MaxRetryError(_POOL, "/api/v1/pods"),
    "read timeout": urllib3.exceptions.ReadTimeoutError(_POOL, "/api/v1/pods", "timed out"),
    "credentials": kubernetes.config.ConfigException("no credentials"),
}


@contextlib.contextmanager
def _pod_lookup_raising(exc: Exception) -> ty.Iterator[None]:
    with mock.patch.object(client, "CoreV1Api") as api:
        api.return_value.list_namespaced_pod.side_effect = exc
        if isinstance(exc, kubernetes.config.ConfigException):
            with mock.patch.object(auth, "api_client", side_effect=exc):
                yield
        else:
            with mock.patch.object(auth, "api_client"):
                yield


def _failed_job() -> client.V1Job:
    return client.V1Job(
        status=client.V1JobStatus(conditions=[client.V1JobCondition(type="Failed", status="True")])
    )


def _watch_interpreter() -> ty.Callable[[ty.Optional[client.V1Job], float], object]:
    source = mock.MagicMock()
    with mock.patch.object(job_future, "job_source", return_value=source):
        job_future.make_job_completion_future("job-x", namespace="ns-y", kubeconfig_context="ctx-z")
    return source.create_future.call_args.args[0]


@pytest.mark.parametrize("exc", _LOOKUP_FAILURES.values(), ids=_LOOKUP_FAILURES.keys())
def test_watched_failed_job_raises_its_failure_when_pods_cannot_be_listed(exc: Exception) -> None:
    interpret = _watch_interpreter()
    with _pod_lookup_raising(exc), pytest.raises(k8s.K8sJobFailedError) as raised:
        interpret(_failed_job(), 0.0)
    assert type(raised.value) is k8s.K8sJobFailedError


@pytest.mark.parametrize("exc", _LOOKUP_FAILURES.values(), ids=_LOOKUP_FAILURES.keys())
def test_backup_fetched_failed_job_raises_its_failure_when_pods_cannot_be_listed(
    exc: Exception,
) -> None:
    with (
        mock.patch.object(job_future, "get_job", return_value=_failed_job()),
        _pod_lookup_raising(exc),
        pytest.raises(k8s.K8sJobFailedError) as raised,
    ):
        job_future._check_job_before_timeout("job-x", _TARGET, True, 600.0)
    assert type(raised.value) is k8s.K8sJobFailedError
