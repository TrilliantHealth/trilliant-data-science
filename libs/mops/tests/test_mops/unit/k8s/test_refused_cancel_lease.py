"""After Kubernetes refuses to delete a cancelled Job, the caller is done, but the running Job
still holds its invocation's lease against every other caller."""

import concurrent.futures
import pickle
import time
import typing as ty
from collections import abc
from pathlib import Path
from unittest import mock

import pytest
import urllib3
import urllib3.exceptions
from kubernetes import client

from thds.core import futures
from thds.mops.k8s import job_future, jobs
from thds.mops.k8s.uncertain_future import UncertainFuturesTracker
from thds.mops.pure._futures import MopsFuture
from thds.mops.pure.pickling.mprunner import MemoizingPicklingRunner
from thds.mops.pure.runner import lease_waiter
from thds.mops.pure.runner.cancellation import CancelledWhileRunning
from thds.mops.pure.runner.get_results import lease_maintaining_future
from thds.mops.pure.runner.simple_shims import samethread_shim

_FORBIDDEN = client.exceptions.ApiException(status=403, reason="Forbidden")
_UNREACHABLE = urllib3.exceptions.LocationValueError("no route to the API server")


def _square(n: int) -> int:
    return n * n


def _job(condition: str = "") -> client.V1Job:
    return client.V1Job(
        status=client.V1JobStatus(
            active=0 if condition else 1,
            conditions=[client.V1JobCondition(type=condition, status="True")] if condition else [],
        )
    )


class _Cluster:
    """A Job watch and a delete endpoint, both controlled by the test."""

    def __init__(self, delete: mock.Mock, storage_root: str) -> None:
        self.watch = UncertainFuturesTracker[str, client.V1Job](allowed_stale_seconds=0.0)
        self.delete = delete
        self.launched = list[ty.Sequence[str]]()
        self._runner = MemoizingPicklingRunner(self._shim, storage_root)

    def _shim(self, shim_args: ty.Sequence[str]) -> futures.PFuture[bool]:
        self.launched.append(shim_args)
        name = f"job-{len(self.launched)}"
        future = job_future.make_job_completion_future(
            name, namespace="ns-y", kubeconfig_context="ctx-z"
        )
        self.watch.update(name, _job())
        return future

    def submit(self) -> MopsFuture[int]:
        return self._runner.submit(_square, 3)


@pytest.fixture
def cluster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> abc.Iterator[_Cluster]:
    monkeypatch.setattr(lease_waiter, "_INITIAL_BACKOFF_S", 0.01)
    monkeypatch.setattr(lease_waiter, "_MAX_BACKOFF_S", 0.05)
    delete = mock.Mock(side_effect=_FORBIDDEN)
    cluster = _Cluster(delete, tmp_path.as_uri())
    source = mock.Mock()
    source.create_future.side_effect = lambda interpreter, name, target: cluster.watch.create(
        name, interpreter
    )
    with (
        mock.patch.object(job_future, "job_source", return_value=source),
        mock.patch.object(job_future.job_failure, "job_pods", return_value=[]),
        mock.patch.object(jobs, "_batch_api", return_value=mock.Mock(delete_namespaced_job=delete)),
    ):
        yield cluster


def _wait_until(condition: ty.Callable[[], bool]) -> None:
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


def _assert_still_waiting(cluster: _Cluster, other_caller: MopsFuture[int]) -> None:
    with pytest.raises(concurrent.futures.TimeoutError):
        other_caller.result(timeout=0.5)  # many polls, each of which tries to take the lease
    assert len(cluster.launched) == 1


@pytest.mark.parametrize("error", [_FORBIDDEN, _UNREACHABLE], ids=["forbidden", "unreachable"])
def test_refused_cancel_is_final_for_the_caller_and_blocks_a_second_launch(
    cluster: _Cluster, error: Exception
) -> None:
    cluster.delete.side_effect = error
    cancelled = cluster.submit()

    assert cancelled.cancel() is False
    assert cancelled.done()
    with pytest.raises(concurrent.futures.CancelledError, match="may still be running") as raised:
        cancelled.result(timeout=1)
    assert raised.value.__cause__ is error

    other_caller = cluster.submit()
    _assert_still_waiting(cluster, other_caller)

    samethread_shim(cluster.launched[0])
    cluster.watch.update("job-1", _job("Complete"))

    assert other_caller.result(timeout=10) == 9
    assert len(cluster.launched) == 1
    with pytest.raises(concurrent.futures.CancelledError):
        cancelled.result(timeout=1)


def _fail(cluster: _Cluster) -> None:
    cluster.watch.update("job-1", _job("Failed"))


def _disappear(cluster: _Cluster) -> None:
    with (
        mock.patch.object(job_future, "job_was_deleted", return_value=False),
        mock.patch.object(job_future, "read_job", return_value=None),
    ):
        cluster.watch.gc_stale()


@pytest.mark.parametrize("end_job", [_fail, _disappear])
def test_lease_is_released_when_the_undeleted_job_ends_without_a_result(
    cluster: _Cluster, end_job: ty.Callable[[_Cluster], None]
) -> None:
    cluster.submit().cancel()
    other_caller = cluster.submit()
    _assert_still_waiting(cluster, other_caller)

    end_job(cluster)

    _wait_until(lambda: len(cluster.launched) == 2)
    samethread_shim(cluster.launched[1])
    cluster.watch.update("job-2", _job("Complete"))
    assert other_caller.result(timeout=10) == 9


@pytest.mark.parametrize(
    ("second_delete", "deleted"),
    [(None, True), (client.exceptions.ApiException(status=404), False)],
    ids=["deleted", "already gone"],
)
def test_a_second_cancel_that_removes_the_job_releases_the_lease(
    cluster: _Cluster, second_delete: Exception | None, deleted: bool
) -> None:
    cancelled = cluster.submit()
    cancelled.cancel()
    other_caller = cluster.submit()
    _assert_still_waiting(cluster, other_caller)

    cluster.delete.side_effect = second_delete
    assert cancelled.cancel() is deleted

    _wait_until(lambda: len(cluster.launched) == 2)


def test_deleting_a_job_that_just_completed_delivers_its_result_and_releases_the_lease(
    cluster: _Cluster,
) -> None:
    cluster.delete.side_effect = None
    shim_future = futures.LazyFuture(lambda: cluster._shim(()))
    release_lease = mock.Mock()
    acquired = mock.Mock(writer_id="just-completed", expire_s=88.0, release=release_lease)
    shim_future.add_done_callback(lambda _: cancels.append(caller.cancel()))
    # registered before the runner's callbacks, so it cancels before they see the completion.
    cancels = list[bool]()
    getter = mock.Mock(side_effect=lambda _: getter.release_lease() or "the result")
    caller = lease_maintaining_future(acquired, getter, shim_future)

    cluster.watch.update("job-1", _job("Complete"))

    assert cancels == [True]
    assert caller.result(timeout=1) == "the result"
    release_lease.assert_called_once_with()


def test_the_cancelled_caller_gets_no_handle_that_can_cancel_the_watch(cluster: _Cluster) -> None:
    cancelled = cluster.submit()
    cancelled.cancel()
    error = cancelled.exception()
    assert isinstance(error, CancelledWhileRunning)

    assert [futures.try_cancel(value) for value in vars(error).values()] == [None]
    _assert_still_waiting(cluster, cluster.submit())


def test_job_that_completes_during_a_refused_delete_delivers_its_result(cluster: _Cluster) -> None:
    def complete_then_refuse(**_kwargs: ty.Any) -> None:
        samethread_shim(cluster.launched[0])
        cluster.watch.update("job-1", _job("Complete"))
        raise _FORBIDDEN

    cluster.delete.side_effect = complete_then_refuse
    future = cluster.submit()

    assert future.cancel() is False
    assert future.result(timeout=1) == 9


def test_refused_cancellation_pickles_as_a_plain_cancellation(cluster: _Cluster) -> None:
    future = cluster.submit()
    future.cancel()

    restored = pickle.loads(pickle.dumps(future.exception()))

    assert type(restored) is concurrent.futures.CancelledError
    assert "may still be running" in str(restored)
