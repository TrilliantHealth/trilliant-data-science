import functools
import inspect
import sys
import threading
import typing as ty

from . import protocols as proto

if sys.version_info >= (3, 10):  # pragma: no cover
    from typing import ParamSpec
else:  # pragma: no cover
    from typing_extensions import ParamSpec


class HashedTuple(tuple):
    """A tuple that ensures that `hash` will be called no more than once
    per element, since cache decorators will hash the key multiple
    times on a cache miss.  See also `_HashedSeq` in the standard
    library `functools` implementation.
    """

    __hashvalue: ty.Optional[int] = None

    def __hash__(self, hash=tuple.__hash__) -> int:
        hashvalue = self.__hashvalue
        if hashvalue is None:
            self.__hashvalue = hashvalue = hash(self)
        return hashvalue

    def __add__(self, other, add=tuple.__add__) -> "HashedTuple":
        return HashedTuple(add(self, other))

    def __radd__(self, other, add=tuple.__add__) -> "HashedTuple":
        return HashedTuple(add(other, self))

    def __getstate__(self) -> ty.Dict:
        return {}


# used for separating keyword arguments; we do not use an object
# instance here so identity is preserved when pickling/unpickling
_kwmark = (HashedTuple,)


def hashkey(args: tuple, kwargs: ty.Mapping) -> HashedTuple:
    """Return a cache key for the specified hashable arguments."""

    if kwargs:
        return HashedTuple(args + sum(sorted(kwargs.items()), _kwmark))
    else:
        return HashedTuple(args)


# above keying code borrowed from `cachetools`: https://github.com/tkem/cachetools/tree/master
# I have added some type information


def make_bound_hashkey(func: ty.Callable) -> ty.Callable[..., HashedTuple]:
    """Makes a hashkey function that binds its `*args, **kwargs` to the function signature of `func`.

    The resulting bound hashkey function makes cache keys that are robust to variations in how arguments are passed to
    the cache-wrapped `func`. Note that `*args`, by definition, are order dependent.
    """
    signature = inspect.signature(func)

    def bound_hashkey(args: tuple, kwargs: ty.Mapping) -> HashedTuple:
        bound_arguments = signature.bind(*args, **kwargs)
        bound_arguments.apply_defaults()
        return hashkey(bound_arguments.args, bound_arguments.kwargs)

    return bound_hashkey


class _CacheInfo(ty.NamedTuple):
    # typed version of what is in `functools`
    hits: int
    misses: int
    maxsize: ty.Optional[int]
    currsize: int


_P = ParamSpec("_P")
_R = ty.TypeVar("_R")


def _locking_factory(
    cache_lock: proto.ContextManager,
    make_func_lock: ty.Callable[[HashedTuple], proto.ContextManager],
    make_cache: ty.Callable[[], ty.MutableMapping[HashedTuple, ty.Any]],
) -> ty.Callable[[ty.Callable[_P, _R]], ty.Callable[_P, _R]]:
    def decorator(func: ty.Callable[_P, _R]) -> ty.Callable[_P, _R]:
        cache: ty.MutableMapping[HashedTuple, _R] = make_cache()
        in_flight: dict[HashedTuple, tuple[proto.ContextManager, int]] = {}
        hits = misses = 0
        bound_hashkey = make_bound_hashkey(func)
        sentinel = ty.cast(_R, object())  # unique object used to signal cache misses

        @functools.wraps(func)
        def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            nonlocal hits, misses

            key = bound_hashkey(args, kwargs)
            maybe_value = cache.get(key, sentinel)
            if maybe_value is not sentinel:
                hits += 1
                return maybe_value

            # Count waiters too. Eviction or a clear can cause another miss while they wait.
            with cache_lock:
                if key in in_flight:
                    func_lock, users = in_flight[key]
                else:
                    func_lock, users = make_func_lock(key), 0
                in_flight[key] = func_lock, users + 1

            try:
                with func_lock:
                    maybe_value = cache.get(key, sentinel)
                    if maybe_value is not sentinel:
                        hits += 1
                        return maybe_value

                    misses += 1
                    result = func(*args, **kwargs)
                    cache[key] = result
                    return result
            finally:
                with cache_lock:
                    _, users = in_flight[key]
                    if users == 1:
                        del in_flight[key]
                    else:
                        in_flight[key] = func_lock, users - 1

        def cache_info() -> _CacheInfo:
            # concurrent usage of cached function may result in incorrect hit and miss counts
            # incrementing them is not threadsafe
            with cache_lock:
                # A caller-supplied bounded mapping (e.g. `cachetools.LRUCache`) reports its own
                # `maxsize`; a plain dict has none.
                return _CacheInfo(hits, misses, getattr(cache, "maxsize", None), len(cache))

        def clear_cache() -> None:
            nonlocal hits, misses
            with cache_lock:
                cache.clear()
                hits = misses = 0

        wrapper.cache_info = cache_info  # type: ignore[pyrefly:missing-attribute]
        wrapper.clear_cache = clear_cache  # type: ignore[pyrefly:missing-attribute]

        return wrapper

    return decorator


@ty.overload
def locking(func: ty.Callable[_P, _R]) -> ty.Callable[_P, _R]: ...  # pragma: no cover


@ty.overload
def locking(
    func: None = ...,
    *,
    cache_lock: ty.Optional[proto.ContextManager] = ...,
    make_func_lock: ty.Optional[ty.Callable[[HashedTuple], proto.ContextManager]] = ...,
    make_cache: ty.Optional[ty.Callable[[], ty.MutableMapping[HashedTuple, ty.Any]]] = ...,
) -> ty.Callable[[ty.Callable[_P, _R]], ty.Callable[_P, _R]]: ...  # pragma: no cover


# overloads cover typical usage of `locking_cache` but aren't comprehensive
# if you need typing coverage of a usage that these overloads do not cover, feel free to add it


def locking(
    func: ty.Optional[ty.Callable[_P, _R]] = None,
    *,
    cache_lock: ty.Optional[proto.ContextManager] = None,
    make_func_lock: ty.Optional[ty.Callable[[HashedTuple], proto.ContextManager]] = None,
    make_cache: ty.Optional[ty.Callable[[], ty.MutableMapping[HashedTuple, ty.Any]]] = None,
):
    """A threadsafe, simple, unbounded-by-default cache.

    Unlike common cache implementations, such as `functools.cache` or `cachetools.cached({})`,
    `locking` makes sure only one invocation of the wrapped function will occur per key across concurrent
    threads.

    When using `locking` to call the same function with the same arguments concurrently, care should be taken
    that the wrapped function, `func`, handles exceptions gracefully. A worst-case scenario exists where the wrapped
    function *F* is long-running and deterministically errors towards the end of its run. If this exception raising *F*
    is called with the same arguments *N* times, *F* will run (and error) in serial, *N* times.

    Users can optionally supply their own context manager supporting `cache_lock` and `make_func_lock` callable that
    returns a context manager supporting lock based on the cache key. By default, the `cache_lock` is a `Lock` and
    each unique cache key gets a unique `Lock`.

    `make_cache` builds the backing store (a fresh one per decorated function), defaulting to an
    unbounded `dict`. Pass a factory returning a bounded mapping - e.g.
    `make_cache=lambda: cachetools.LRUCache(maxsize=2)` - when keys are unbounded over a process's
    life and only the newest few are ever read. `cachetools` is deliberately NOT a `thds.core`
    dependency; the caller supplies it. Note that eviction alone does not make the cache
    threadsafe - single-flight still comes from the locks above, which is why this is a parameter
    here rather than a reason to reach for `cachetools.cached`.

    Please also note that `hits` and `misses` in `cache_info` may not be accurate as they are not incremented in
    a threadsafe matter. Doing that incrementation in a threadsafe manner would incur a performance penalty on threaded
    usage that is not worth the cost.
    """

    def default_make_func_lock(_key: HashedTuple) -> threading.Lock:
        return threading.Lock()

    decorator = _locking_factory(
        cache_lock or threading.Lock(),  # type: ignore[pyrefly:bad-argument-type]  # legacy
        make_func_lock or default_make_func_lock,  # type: ignore[pyrefly:bad-argument-type]  # legacy
        make_cache or dict,
    )

    if func:
        return decorator(func)
    return decorator
