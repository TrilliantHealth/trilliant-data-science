import contextlib
import subprocess
import sys
import threading
import typing as ty
from unittest import mock

import pytest
from kubernetes import client

from thds.mops.k8s import _launch, config, cost, retry, target


@contextlib.contextmanager
def _mock_batch_api() -> ty.Iterator[ty.Tuple[mock.MagicMock, mock.MagicMock]]:
    with (
        mock.patch.object(_launch, "api_client"),
        mock.patch.object(_launch, "upsert_namespace") as upsert,
        mock.patch.object(_launch, "require_service_account"),
        mock.patch.object(cost, "ensure_started"),
        mock.patch.object(retry.time, "sleep"),
        mock.patch.object(client, "BatchV1Api") as api,
    ):
        yield api.return_value, upsert


def _launch_job() -> None:
    _launch.launch(
        "example.io/image:tag",
        ["run"],
        full_name="job-a",
        namespace="ns-b",
        kubeconfig_context="ctx-c",
        transform_job=lambda job: job,
    )


def test_job_name_is_the_same_on_every_create_attempt() -> None:
    with _mock_batch_api() as (api, _):
        api.create_namespaced_job.side_effect = [
            client.exceptions.ApiException(status=503),
            mock.DEFAULT,
        ]
        _launch_job()
    assert [c.kwargs["body"].metadata.name for c in api.create_namespaced_job.call_args_list] == [
        "job-a",
        "job-a",
    ]


def test_already_exists_after_a_retried_create_reads_the_existing_job() -> None:
    with _mock_batch_api() as (api, _):
        api.create_namespaced_job.side_effect = [
            client.exceptions.ApiException(status=504),
            client.exceptions.ApiException(status=409),
        ]
        _launch_job()
    api.read_namespaced_job.assert_called_once_with(name="job-a", namespace="ns-b")


def test_already_exists_on_the_first_create_raises() -> None:
    with _mock_batch_api() as (api, _):
        api.create_namespaced_job.side_effect = client.exceptions.ApiException(status=409)
        with pytest.raises(client.exceptions.ApiException):
            _launch_job()
    api.read_namespaced_job.assert_not_called()


_provision = mock.Mock()
# ^ `launch` imports this by the dotted path in `mops.k8s.job_provisioner`


@pytest.fixture
def provision() -> ty.Iterator[mock.Mock]:
    _provision.reset_mock(side_effect=True)
    with _launch.JOB_PROVISIONER.set_local(f"{__name__}._provision"):
        yield _provision


def test_a_launch_provisions_the_transformed_job_in_its_target_before_creating_it(
    provision: mock.Mock,
) -> None:
    calls: list[tuple] = []

    def transform(job: client.V1Job) -> client.V1Job:
        job.spec.template.spec.service_account_name = "sa-from-transform"
        return job

    def create_job(**kwargs: ty.Any) -> ty.Any:
        calls.append(("create",))
        return mock.DEFAULT

    provision.side_effect = lambda job, launch_target: calls.append(
        ("provision", job.spec.template.spec.service_account_name, launch_target)
    )
    with (
        _mock_batch_api() as (api, upsert),
        config.kubeconfig_context.set_local("ctx-config"),
        config.k8s_namespace.set_local("ns-config"),
    ):
        upsert.side_effect = lambda *args, **kwargs: calls.append(("namespace",))
        api.create_namespaced_job.side_effect = create_job
        _launch.launch(
            "example.io/image:tag",
            ["run"],
            full_name="job-a",
            namespace="ns-b",
            kubeconfig_context="ctx-c",
            transform_job=transform,
        )

    assert calls == [
        ("namespace",),
        ("provision", "sa-from-transform", target.K8sTarget("ctx-c", "ns-b")),
        ("create",),
    ]


def test_a_dry_run_assembles_the_job_and_provisions_nothing(provision: mock.Mock) -> None:
    assembled: list[str] = []

    def transform(job: client.V1Job) -> client.V1Job:
        assembled.append(job.metadata.name)
        return job

    with _mock_batch_api() as (api, _):
        _launch.launch(
            "example.io/image:tag",
            ["run"],
            full_name="job-a",
            namespace="ns-b",
            kubeconfig_context="ctx-c",
            dry_run=True,
            transform_job=transform,
        )

    assert assembled == ["job-a"]
    provision.assert_not_called()
    api.create_namespaced_job.assert_not_called()


def test_already_exists_after_a_retried_namespace_setup_raises() -> None:
    with _mock_batch_api() as (api, upsert):
        upsert.side_effect = [client.exceptions.ApiException(status=503), None]
        api.create_namespaced_job.side_effect = client.exceptions.ApiException(status=409)
        with pytest.raises(client.exceptions.ApiException):
            _launch_job()
    api.read_namespaced_job.assert_not_called()


def test_by_default_a_launch_does_not_read_its_service_account() -> None:
    """A fresh process with no job transform or provisioner configured: the public default."""
    script = """
import sys

# as in the open-source copy, which leaves these out, and with them our own config
for internal in ("thds_std", "thds_std_gpu", "job_transforms"):
    sys.modules[f"thds.mops.k8s.{internal}"] = None

from unittest import mock
from kubernetes import client
from thds.mops.k8s import _launch, auth, config, cost

assert not config.check_service_accounts()
assert not _launch.JOB_TRANSFORM() and not _launch.JOB_PROVISIONER()
with (
    mock.patch.object(_launch, "api_client"),
    mock.patch.object(_launch, "upsert_namespace"),
    mock.patch.object(cost, "ensure_started"),
    mock.patch.object(client, "BatchV1Api"),
    mock.patch.object(auth, "require_service_account") as require,
    mock.patch.object(_launch, "require_service_account", require),
):
    _launch.launch(
        "example.io/image:tag",
        ["run"],
        full_name="job-a",
        namespace="ns-b",
        kubeconfig_context="ctx-c",
        service_account_name="custom-sa",
    )
require.assert_not_called()
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_launches_stalled_on_one_service_account_do_not_hold_up_other_launches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from thds.mops.k8s import auth

    slow_read_started = threading.Event()
    release_slow_read = threading.Event()

    def read(name: str, namespace: str, **kwargs: ty.Any) -> None:
        if name == "slow-sa":
            slow_read_started.set()
            release_slow_read.wait(timeout=30)

    core_api = mock.MagicMock()
    core_api.read_namespaced_service_account.side_effect = read
    monkeypatch.setattr(config.check_service_accounts, "global_value", True)
    monkeypatch.setattr(auth, "_found_service_accounts", {("ctx-other", "ns-b", "cached-sa")})
    monkeypatch.setattr(auth, "_service_account_locks", dict())
    monkeypatch.setattr(auth, "api_client", lambda kubeconfig_context="": None)
    monkeypatch.setattr(client, "CoreV1Api", lambda api_client=None: core_api)
    monkeypatch.setattr(_launch, "api_client", mock.Mock())
    monkeypatch.setattr(_launch, "upsert_namespace", mock.Mock())
    monkeypatch.setattr(cost, "ensure_started", mock.Mock())
    monkeypatch.setattr(client, "BatchV1Api", mock.MagicMock())

    def launch(job: str, service_account: str, context: str) -> None:
        _launch.launch(
            "example.io/image:tag",
            ["run"],
            full_name=job,
            namespace="ns-b",
            kubeconfig_context=context,
            service_account_name=service_account,
            transform_job=lambda j: j,
        )

    stalled = [
        threading.Thread(target=launch, args=(f"stalled-{i}", "slow-sa", "ctx-c"), daemon=True)
        for i in range(20)  # as many as there are launch slots
    ]
    try:
        for thread in stalled:
            thread.start()
        assert slow_read_started.wait(timeout=10)
        other = threading.Thread(target=launch, args=("other", "cached-sa", "ctx-other"), daemon=True)
        other.start()
        other.join(timeout=10)
        assert not other.is_alive()
    finally:
        release_slow_read.set()
        for thread in stalled:
            thread.join(timeout=10)
