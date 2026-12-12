from unittest import mock

import pytest
import urllib3
import urllib3.exceptions
from kubernetes import client

from thds.core import futures
from thds.mops.k8s import job_future
from thds.mops.k8s.uncertain_future import UncertainFuturesTracker


def _running_job() -> client.V1Job:
    return client.V1Job(status=client.V1JobStatus(active=1))


def _succeeded_job() -> client.V1Job:
    return client.V1Job(
        status=client.V1JobStatus(conditions=[client.V1JobCondition(type="Complete", status="True")])
    )


def _seen_job_future(
    tracker: UncertainFuturesTracker[str, client.V1Job],
) -> futures.PFuture[bool]:
    source = mock.MagicMock()
    source.create_future.side_effect = lambda interpreter, name, target: tracker.create(
        name, interpreter
    )
    with mock.patch.object(job_future, "job_source", return_value=source):
        future = job_future.make_job_completion_future(
            "job-x", namespace="ns-y", kubeconfig_context="ctx-z"
        )
    tracker.update("job-x", _running_job())
    return future


_POOL = urllib3.HTTPConnectionPool("api.example")


@pytest.mark.parametrize(
    "read_job",
    [
        mock.Mock(return_value=_running_job()),
        mock.Mock(side_effect=urllib3.exceptions.MaxRetryError(_POOL, "/apis/batch/v1")),
        mock.Mock(side_effect=client.exceptions.ApiException(status=503)),
    ],
    ids=["direct read shows it running", "connection error", "server error"],
)
def test_seen_job_stays_pending_when_the_watch_goes_quiet_without_evidence_it_is_gone(
    read_job: mock.Mock,
) -> None:
    tracker = UncertainFuturesTracker[str, client.V1Job](allowed_stale_seconds=0.0)
    future = _seen_job_future(tracker)
    with (
        mock.patch.object(job_future, "job_was_deleted", return_value=False),
        mock.patch.object(job_future, "read_job", read_job),
    ):
        assert tracker.gc_stale() == []

    assert not future.done()
    read_job.assert_called_once()


def test_seen_job_resolves_unusual_success_when_the_watch_saw_its_delete() -> None:
    tracker = UncertainFuturesTracker[str, client.V1Job](allowed_stale_seconds=0.0)
    future = _seen_job_future(tracker)
    with (
        mock.patch.object(job_future, "job_was_deleted", return_value=True),
        mock.patch.object(job_future, "read_job") as read_job,
    ):
        assert [key for key, _ in tracker.gc_stale()] == ["job-x"]

    assert future.result(timeout=1) is False
    read_job.assert_not_called()


@pytest.mark.parametrize(
    ("read", "expected"),
    [(None, False), (_succeeded_job(), True)],
    ids=["404 is unusual success", "succeeded is success"],
)
def test_seen_job_resolves_on_what_a_direct_read_finds(
    read: client.V1Job | None, expected: bool
) -> None:
    tracker = UncertainFuturesTracker[str, client.V1Job](allowed_stale_seconds=0.0)
    future = _seen_job_future(tracker)
    with (
        mock.patch.object(job_future, "job_was_deleted", return_value=False),
        mock.patch.object(job_future, "read_job", return_value=read),
    ):
        tracker.gc_stale()

    assert future.result(timeout=1) is expected
