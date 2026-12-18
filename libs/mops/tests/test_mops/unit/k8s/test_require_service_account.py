import threading
import typing as ty
from unittest import mock

import pytest
import urllib3.exceptions
from kubernetes import client

from thds.mops.k8s import auth


@pytest.fixture(autouse=True)
def _fresh_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(auth, "_found_service_accounts", set())
    monkeypatch.setattr(auth, "_service_account_locks", dict())


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> mock.MagicMock:
    core_api = mock.MagicMock()
    monkeypatch.setattr(auth, "api_client", lambda kubeconfig_context="": None)
    monkeypatch.setattr(client, "CoreV1Api", lambda api_client=None: core_api)
    return core_api


def _require(service_account: str, kubeconfig_context: str = "ctx-b") -> None:
    auth.require_service_account("ns-a", service_account, kubeconfig_context)


def test_raises_when_the_service_account_is_missing(api: mock.MagicMock):
    api.read_namespaced_service_account.side_effect = client.exceptions.ApiException(status=404)

    with pytest.raises(auth.MissingServiceAccountError, match="workload-sa"):
        _require("workload-sa")


def test_reads_a_found_service_account_once_per_process(api: mock.MagicMock):
    _require("workload-sa")
    _require("workload-sa")

    api.read_namespaced_service_account.assert_called_once_with(
        name="workload-sa", namespace="ns-a", _request_timeout=auth._SERVICE_ACCOUNT_READ_TIMEOUT
    )


def test_reads_a_missing_service_account_again_on_the_next_launch(api: mock.MagicMock):
    # so a ServiceAccount created after a failed launch is found without restarting
    api.read_namespaced_service_account.side_effect = [client.exceptions.ApiException(status=404), None]

    with pytest.raises(auth.MissingServiceAccountError):
        _require("workload-sa")
    _require("workload-sa")


@pytest.mark.parametrize("service_account", ["", "default"])
def test_does_not_read_the_default_service_account(api: mock.MagicMock, service_account: str):
    _require(service_account)

    api.read_namespaced_service_account.assert_not_called()


def test_launches_anyway_when_not_allowed_to_read_service_accounts(api: mock.MagicMock):
    api.read_namespaced_service_account.side_effect = client.exceptions.ApiException(status=403)

    _require("workload-sa")


def test_launches_anyway_and_reads_again_when_the_read_times_out(api: mock.MagicMock):
    api.read_namespaced_service_account.side_effect = [
        urllib3.exceptions.TimeoutError("timed out"),
        None,
    ]

    _require("workload-sa")
    _require("workload-sa")

    assert api.read_namespaced_service_account.call_count == 2


def test_a_slow_read_does_not_hold_up_a_launch_under_a_cached_service_account(api: mock.MagicMock):
    _require("cached-sa", kubeconfig_context="ctx-other")
    slow_read_started = threading.Event()
    release_slow_read = threading.Event()

    def read(name: str, namespace: str, **kwargs: ty.Any) -> None:
        if name == "slow-sa":
            slow_read_started.set()
            release_slow_read.wait(timeout=10)

    api.read_namespaced_service_account.side_effect = read
    slow = threading.Thread(target=_require, args=("slow-sa",))
    slow.start()
    try:
        assert slow_read_started.wait(timeout=5)
        cached = threading.Thread(target=_require, args=("cached-sa", "ctx-other"))
        cached.start()
        cached.join(timeout=2)
        assert not cached.is_alive()
    finally:
        release_slow_read.set()
        slow.join(timeout=5)


def test_concurrent_launches_under_one_service_account_read_it_once(api: mock.MagicMock):
    first_read_started = threading.Event()
    release_first_read = threading.Event()

    def read(name: str, namespace: str, **kwargs: ty.Any) -> None:
        first_read_started.set()
        release_first_read.wait(timeout=10)

    api.read_namespaced_service_account.side_effect = read
    first = threading.Thread(target=_require, args=("workload-sa",))
    first.start()
    assert first_read_started.wait(timeout=5)
    second = threading.Thread(target=_require, args=("workload-sa",))
    second.start()
    release_first_read.set()
    first.join(timeout=5)
    second.join(timeout=5)

    assert api.read_namespaced_service_account.call_count == 1
