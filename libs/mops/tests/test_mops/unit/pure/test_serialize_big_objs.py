import gc
import threading
import typing as ty
from pathlib import Path

import pytest

from thds.mops.pure.core import file_blob_store
from thds.mops.pure.core.serialize_big_objs import (
    ByIdRegistry,
    ByIdSerializer,
    NeedsToBeWeakReferenceable,
)
from thds.mops.pure.pickling.mprunner import MemoizingPicklingRunner
from thds.mops.pure.runner.simple_shims import samethread_shim


class _Input:
    # Unused slots give instances a size few other objects share, so a freed
    # instance's address is reliably reused by the next one.
    __slots__ = ("number", "__weakref__", *(f"_pad{n}" for n in range(20)))
    __hash__ = None

    def __init__(self, number: int) -> None:
        self.number = number


def _read_number(obj: _Input) -> int:
    return obj.number


def _new_input_at(address: int, number: int) -> tuple[_Input, list[_Input]]:
    """Returns an _Input at a freed object's address, and the batch keeping it alive."""
    batch = [_Input(number) for _ in range(20_000)]
    for candidate in batch:
        if id(candidate) == address:
            return candidate, batch

    pytest.skip("the allocator did not reuse the freed address")


def test_new_object_at_a_reused_id_is_serialized_afresh() -> None:
    registry: ByIdRegistry[ty.Any, ty.Callable] = ByIdRegistry()
    serialize = ByIdSerializer(registry)
    first = _Input(11)
    registry[first] = _read_number
    assert serialize(first) == 11

    address = id(first)
    del first
    second, _batch = _new_input_at(address, 22)
    assert second not in registry

    registry[second] = _read_number
    assert serialize(second) == 22


def test_runner_returns_the_new_shared_input_at_a_reused_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    runner = MemoizingPicklingRunner(samethread_shim, tmp_path.as_uri())
    with file_blob_store.MOPS_ROOT.set_local(tmp_path):
        first = _Input(11)
        runner.shared(first)
        assert runner.submit(_read_number, first).result() == 11

        address = id(first)
        del first
        second, _batch = _new_input_at(address, 22)
        runner.shared(second)
        assert runner.submit(_read_number, second).result() == 22


def test_repeated_registration_of_a_live_object_serializes_once() -> None:
    calls: list[int] = []

    def serializer(obj: _Input) -> int:
        calls.append(obj.number)
        return obj.number

    registry: ByIdRegistry[ty.Any, ty.Callable] = ByIdRegistry()
    serialize = ByIdSerializer(registry)
    obj = _Input(7)
    for _ in range(3):
        registry[obj] = serializer
        assert serialize(obj) == 7

    assert calls == [7]


def test_each_serializer_serializes_a_shared_object_once() -> None:
    calls: list[int] = []

    def serializer(obj: _Input) -> int:
        calls.append(obj.number)
        return obj.number

    registry: ByIdRegistry[ty.Any, ty.Callable] = ByIdRegistry()
    obj = _Input(5)
    registry[obj] = serializer
    root_a, root_b = ByIdSerializer(registry), ByIdSerializer(registry)
    assert [root_a(obj), root_b(obj), root_a(obj), root_b(obj)] == [5, 5, 5, 5]
    assert calls == [5, 5]


def test_entries_for_freed_objects_are_dropped() -> None:
    registry: ByIdRegistry[ty.Any, ty.Callable] = ByIdRegistry()
    serialize = ByIdSerializer(registry)
    freed = [_Input(n) for n in range(63)]
    survivor = freed.pop()
    for obj in [*freed, survivor]:
        registry[obj] = _read_number
        serialize(obj)

    del obj
    freed.clear()
    gc.collect()
    batch = [_Input(n) for n in range(64)]
    for obj in batch:
        registry[obj] = _read_number
        serialize(obj)

    for cache in (registry, serialize._serializations):
        assert all(ref() is not None for ref, _ in cache._entries.values())
        assert len(cache._entries) == len(batch) + 1
    assert serialize(survivor) == 62


def test_a_stored_none_is_still_present() -> None:
    registry: ByIdRegistry[ty.Any, None] = ByIdRegistry()
    obj = _Input(1)
    registry[obj] = None
    assert obj in registry
    assert registry[obj] is None


def test_a_rejected_registration_runs_no_object_code_under_the_lock() -> None:
    registry: ByIdRegistry[ty.Any, int] = ByIdRegistry()

    class _NotWeakReferenceable:
        __slots__ = ()

        def __str__(self) -> str:
            registry[_Input(0)] = 0
            return "not weak-referenceable"

    errors: list[BaseException] = []

    def register() -> None:
        try:
            registry[_NotWeakReferenceable()] = 1
        except NeedsToBeWeakReferenceable as err:
            errors.append(err)

    thread = threading.Thread(target=register, daemon=True)
    thread.start()
    thread.join(5)
    assert not thread.is_alive()
    assert len(errors) == 1


class _RegistersWhenFreed:
    def __init__(self, registry: ByIdRegistry[ty.Any, ty.Any], registered: list[_Input]) -> None:
        self._registry = registry
        self._registered = registered

    def __call__(self, obj: _Input) -> int:
        return obj.number

    def __del__(self) -> None:
        obj = _Input(0)
        self._registry[obj] = _read_number
        self._registered.append(obj)


def _finishes_with_gc_disabled(run: ty.Callable[[], None]) -> bool:
    def run_without_gc() -> None:
        gc.disable()
        try:
            run()
        finally:
            gc.enable()

    thread = threading.Thread(target=run_without_gc, daemon=True)
    thread.start()
    thread.join(5)
    return not thread.is_alive()


def test_a_value_replaced_under_the_lock_is_freed_after_it() -> None:
    registry: ByIdRegistry[ty.Any, ty.Any] = ByIdRegistry()
    registered: list[_Input] = []
    obj = _Input(1)

    def replace() -> None:
        registry[obj] = _RegistersWhenFreed(registry, registered)
        registry[obj] = _read_number

    assert _finishes_with_gc_disabled(replace)
    assert len(registered) == 1
    assert registered[0] in registry


def test_a_value_swept_under_the_lock_is_freed_after_it() -> None:
    registry: ByIdRegistry[ty.Any, ty.Any] = ByIdRegistry()
    registered: list[_Input] = []
    batch = [_Input(n) for n in range(63)]

    def sweep() -> None:
        freed = _Input(-1)
        registry[freed] = _RegistersWhenFreed(registry, registered)
        del freed
        for obj in batch:
            registry[obj] = _read_number

    assert _finishes_with_gc_disabled(sweep)
    assert len(registered) == 1
    assert registered[0] in registry


def test_concurrent_registration_and_serialization_serialize_once() -> None:
    calls: list[int] = []
    started = threading.Event()
    release = threading.Event()

    def slow_serializer(obj: _Input) -> int:
        calls.append(obj.number)
        started.set()
        release.wait(5)
        return obj.number

    registry: ByIdRegistry[ty.Any, ty.Callable] = ByIdRegistry()
    serialize = ByIdSerializer(registry)
    obj = _Input(3)
    results: list[object] = []

    def register_and_serialize() -> None:
        registry[obj] = slow_serializer
        results.append(serialize(obj))

    threads = [threading.Thread(target=register_and_serialize) for _ in range(16)]
    for thread in threads:
        thread.start()
    assert started.wait(5)
    release.set()
    for thread in threads:
        thread.join(5)

    assert calls == [3]
    assert results == [3] * 16
