import logging
import threading
import time

import pytest
from kubernetes import client

from thds.mops.k8s import api_errors, config, watch
from thds.mops.k8s.target import K8sTarget
from thds.mops.k8s.uncertain_future import NotYetDone


def test_is_stale_ignores_dead_api():
    now = time.monotonic()
    api_last_update_time = now - config.k8s_watch_object_stale_seconds() - 1
    assert not watch.is_stale(api_last_update_time, api_last_update_time - 1000000)


def test_not_stale_if_updated_recently():
    now = time.monotonic()
    api_last_update_time = now - 1
    assert not watch.is_stale(api_last_update_time, now - 17)


def test_stale_if_not_updated_recently():
    now = time.monotonic()
    api_last_update_time = now - 1
    assert watch.is_stale(api_last_update_time, now - config.k8s_watch_object_stale_seconds() - 1)


def test_deleted_objects_keep_their_final_state_but_are_known_deleted():
    seen: watch._SeenObjectContainer[str, dict] = watch._SeenObjectContainer()
    seen.set_object("job-a", {"phase": "running"})
    assert not seen.was_deleted("job-a")

    seen.set_object("job-a", {"phase": "complete"}, deleted=True)
    assert seen.was_deleted("job-a")
    assert seen.get("job-a") == {"phase": "complete"}  # the final state still answers `get`

    seen.set_object("job-a", {"phase": "running"})  # re-created under the same name
    assert not seen.was_deleted("job-a")
    assert not seen.was_deleted("never-seen")


def _named(name: str) -> client.V1Job:
    return client.V1Job(metadata=client.V1ObjectMeta(name=name))


_TARGET_A = K8sTarget(kubeconfig_context="ctx-a", namespace="ns-a")
_TARGET_B = K8sTarget(kubeconfig_context="ctx-b", namespace="ns-b")


def _source_with_no_stale_grace() -> watch.WatchingObjectSource[client.V1Job]:
    with config.k8s_watch_object_stale_seconds.set_local(0):
        return watch.WatchingObjectSource[client.V1Job](lambda target, _: None, typename="Job")


def _wait_for_sweep(source: watch.WatchingObjectSource[client.V1Job]) -> None:
    assert source._sweeping.acquire(timeout=2)
    source._sweeping.release()


def test_a_future_resolved_on_watch_silence_logs_why_for_its_own_target(
    caplog: pytest.LogCaptureFixture,
):
    source = _source_with_no_stale_grace()
    future = source._uncertain_futures.create(
        (_TARGET_A, "job-a"), lambda job, last_seen_at: NotYetDone() if job else False
    )
    source._record_listed(_TARGET_A)  # an empty list still counts as a list
    source._add_object(_TARGET_A, _named("job-a"), "FETCH")
    source._uncertain_futures._keyed_futures_state[(_TARGET_A, "job-a")].last_seen_at -= 9
    source._answered_at[_TARGET_A] -= 7
    source._listed_at[_TARGET_A] -= 8
    api_errors.record(ConnectionError("pool is full"))
    with caplog.at_level(logging.WARNING):
        source._add_object(_TARGET_B, _named("job-b"), "MODIFIED")
        assert future.result(timeout=2) is False
        _wait_for_sweep(source)

    (line,) = [r.getMessage() for r in caplog.records if "went quiet" in r.getMessage()]
    assert f"job-a in {_TARGET_A}" in line
    assert "last seen 9s ago" in line
    assert "its watch last heard from the API 7s ago" in line
    assert "last listed 8s ago" in line
    assert "stale threshold 0s" in line
    assert "process-wide, " in line
    assert "K8S API errors in the last 9s, latest 0s ago: ConnectionError: pool is full" in line


def test_watch_keeps_consuming_events_while_a_stale_sweep_waits_on_a_slow_read():
    source = _source_with_no_stale_grace()
    read_finished = threading.Event()

    def _slow_read(job: client.V1Job | None, last_seen_at: float) -> object:
        if job:
            return NotYetDone()

        read_finished.wait(timeout=5)
        return NotYetDone()

    source._uncertain_futures.create((_TARGET_A, "stale"), _slow_read)
    source._add_object(_TARGET_A, _named("stale"), "FETCH")
    finished = source._uncertain_futures.create(
        (_TARGET_A, "done"), lambda job, last_seen_at: True if job else NotYetDone()
    )
    try:
        source._add_object(_TARGET_A, _named("other"), "MODIFIED")  # starts the sweep
        source._add_object(_TARGET_A, _named("done"), "MODIFIED")
        assert finished.result(timeout=1) is True
        assert not read_finished.is_set()
    finally:
        read_finished.set()
        _wait_for_sweep(source)
