"""Bring your own serialization."""

import threading
import typing as ty
import weakref

from thds.core.log import getLogger

from ..._utils.once import Once
from .types import Deserializer, Serializer, T

V = ty.TypeVar("V")

logger = getLogger(__name__)

_MIN_SWEEP_SIZE = 64


class NeedsToBeWeakReferenceable(TypeError):
    pass


def _weak_ref(obj: object) -> weakref.ref:
    try:
        return weakref.ref(obj)
    except TypeError as te:
        raise NeedsToBeWeakReferenceable(f"{type(obj)} needs to be weak-referenceable") from te


class ByIdRegistry(ty.Generic[T, V]):
    """When you want to use something as the key for a runtime-only
    dictionary, but the thing doesn't support being hashed.

    Python reuses an object's id once the object is freed, so each entry keeps a weak
    reference to its object, and a lookup finds only the exact object that was stored.
    Entries for freed objects are dropped when additions double the entry count since
    the last sweep, so the registry holds at most about twice its peak count of live
    objects. A registry that stops growing keeps its dead entries. Sweeping here,
    rather than in weakref callbacks, means no registry code runs during garbage
    collection.

    Lookups take no lock: they read one dict entry, and a sweep replaces the whole
    dict rather than changing it in place. Additions take the lock, because a sweep
    rebuilds the dict from its entries, and an addition from another thread during
    the rebuild would raise or be lost. It also makes `setdefault` atomic, which is
    what lets ByIdSerializer serialize each object once.

    The lock is non-reentrant, so nothing under it may call into user objects: the
    weak reference is made before taking it, and the sweep only calls weak
    references. Keys are ints, so inserting runs no user `__hash__` or `__eq__`.
    Dropping the last reference to an object runs its finalizer at once, so the
    entries and objects an addition lets go of are dropped only after unlocking.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: dict[int, tuple[weakref.ref, V]] = dict()
        self._sweep_size = _MIN_SWEEP_SIZE

    def _add(self, obj: T, ref: weakref.ref, value: V) -> list[object]:
        """Returns every reference the addition let go of, for the caller to drop after
        unlocking.
        """
        released: list[object] = [self._entries.get(id(obj))]
        self._entries[id(obj)] = (ref, value)
        if len(self._entries) >= self._sweep_size:
            referents = [(key, entry, entry[0]()) for key, entry in self._entries.items()]
            released += [self._entries, referents]
            self._entries = {key: entry for key, entry, referent in referents if referent is not None}
            self._sweep_size = max(_MIN_SWEEP_SIZE, 2 * len(self._entries))
        return released

    def _entry(self, obj: T) -> None | tuple[weakref.ref, V]:
        entry = self._entries.get(id(obj))
        if entry is None or entry[0]() is not obj:
            return None

        return entry

    def get(self, obj: T) -> None | V:
        entry = self._entry(obj)
        return None if entry is None else entry[1]

    def setdefault(self, obj: T, value: V) -> V:
        ref = _weak_ref(obj)
        with self._lock:
            entry = self._entry(obj)
            if entry is not None:
                return entry[1]

            released = self._add(obj, ref, value)
        del released
        return value

    def __setitem__(self, obj: T, value: V) -> None:
        ref = _weak_ref(obj)
        with self._lock:
            released = self._add(obj, ref, value)
        del released

    def __contains__(self, obj: T) -> bool:
        return self._entry(obj) is not None

    def __getitem__(self, obj: T) -> V:
        entry = self._entry(obj)
        if entry is None:
            raise KeyError(str(obj))

        return entry[1]


class _Serialization:
    """One object's serialization, run once and run again after a failure."""

    def __init__(self) -> None:
        self._once = Once()
        self._deserializer: None | Deserializer = None

    def get(self, serialize: ty.Callable[[], Deserializer]) -> Deserializer:
        def run() -> None:
            self._deserializer = serialize()

        self._once.run_once(None, run)
        assert self._deserializer is not None
        return self._deserializer


class ByIdSerializer:
    """Proxies id()-based memoizing serialization for large in-memory objects.

    For use with something like CallablePickler, which will allow this
    object to recognize registered objects and provide their
    serialization.

    Thread-safe for concurrent registration and serialization. Each object
    is serialized at most once per ByIdSerializer while it stays alive:
    `setdefault` hands every thread the same _Serialization for an object,
    and its Once makes the other threads wait for the first upload.

    The Deserializer returned by the Serializer should ideally not
    occupy much memory, as it will be cached.
    """

    def __init__(self, registry: ByIdRegistry[ty.Any, Serializer]) -> None:
        self._registry = registry
        self._serializations: ByIdRegistry[ty.Any, _Serialization] = ByIdRegistry()

    def __call__(self, obj: ty.Any) -> None | Deserializer:
        serializer = self._registry.get(obj)
        if serializer is None:
            return None

        def serialize() -> Deserializer:
            logger.info(f"Serializing object {type(obj)} {id(obj)}")
            return serializer(obj)

        serialization = self._serializations.get(obj) or self._serializations.setdefault(
            obj, _Serialization()
        )
        return serialization.get(serialize)
