from unittest import mock

import pytest
from kubernetes import client

from thds.mops.k8s import jobs
from thds.mops.k8s.target import K8sTarget

_TARGET = K8sTarget(kubeconfig_context="ctx-z", namespace="ns-y")


def _api_reading(**read: object) -> mock.MagicMock:
    api = mock.MagicMock()
    api.read_namespaced_job = mock.Mock(**read)
    return api


def test_read_job_returns_none_only_for_a_404() -> None:
    api = _api_reading(side_effect=client.exceptions.ApiException(status=404))
    with mock.patch.object(jobs, "_batch_api", return_value=api):
        assert jobs.read_job("job-x", _TARGET) is None


def test_read_job_rejects_a_successful_read_with_no_job() -> None:
    with (
        mock.patch.object(jobs, "_batch_api", return_value=_api_reading(return_value=None)),
        pytest.raises(jobs.READ_ERRORS),
    ):
        jobs.read_job("job-x", _TARGET)
