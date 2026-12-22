"""Provides concrete serialization/deserialization (via pickling) for the basic memoizing runner algorithm.

Contains default config, core 'state' and some rarely-used customization interfaces.

See runner.local.py for the core runner implementation.
"""

import json
import typing as ty
from collections import defaultdict
from functools import partial

from typing_extensions import Self

from thds.core import cache, log
from thds.core.stack_context import StackContext

from ..._utils.once import Once
from .._futures import MopsFuture
from ..core import memo, uris
from ..core.serialize_big_objs import ByIdRegistry, ByIdSerializer
from ..core.serialize_paths import CoordinatingPathSerializer
from ..core.source import hashref_context, stacklocal_hashrefs
from ..core.types import Args, F, Kwargs, Serializer, T
from ..runner import local, peek, shim_builder
from ..runner.types import FutureShim, Shim, ShimBuilder
from ..tools.summarize import run_summary
from ..tools.summarize.argument_uris import ArgumentUris
from . import _pickle, pickles, sha256_b64

RUNNER_NAME = "mops2-mpf"
Redirect = ty.Callable[[F, Args, Kwargs], F]
NO_REDIRECT = lambda f, _args, _kwargs: f  # noqa: E731
_ARGS_CONTEXT = StackContext[ty.Sequence]("args_kwargs", tuple())
_KWARGS_CONTEXT = StackContext[ty.Mapping]("args_kwargs", dict())
logger = log.getLogger(__name__)


def mp_shim(base_shim: ty.Union[Shim, FutureShim], shim_args: ty.Sequence[str]) -> ty.Any:
    return base_shim((RUNNER_NAME, *shim_args))


def _runner_prefix_for_pickled_functions(storage_root: str) -> str:
    return uris.lookup_blob_store(storage_root).join(storage_root, RUNNER_NAME)


class MemoizingPicklingRunner:
    """
    Runs callables in a process as defined by the Shim.
    This is often a remote process, however a local shim may be provided.
    """

    def __init__(
        self,
        shim: ty.Union[ShimBuilder, Shim, FutureShim],
        blob_storage_root: uris.UriResolvable,
        *,
        rerun_exceptions: bool = True,
        serialization_registry: ByIdRegistry[ty.Any, Serializer] = ByIdRegistry(),  # noqa: B008
        redirect: Redirect = NO_REDIRECT,
    ):
        """Construct a memoizing shim runner.

        Transmitted Path resources will be content-hash-addressed
        below the runner_prefix to save storage and increase chances
        of memoization. Named objects will be treated
        similarly. Function invocations will be pickled and stored
        under the current pipeline id since we do not have a way of
        inferring whether their associated code is safely content-addressable
        across runs.

        The Shim must forward control in the remote environment to a
        wrapper that will pull the function and arguments from the URI(s).

        A ShimBuilder will receive the original function and its
        original arguments, which you can use to determine which
        concrete Shim implementation to return for the given function
        call.

        `rerun_exceptions` will cause a pre-existing `exception`
        result to be ignored, as though Exceptions in your function
        are the result of transient errors and not an expected return
        value of a (simulated) pure function. If you do not want this
        behavior, turn it off.

        `redirect` changes only the function that is actually invoked
        on the remote side of the runner. It does not change the
        computed memoization key, which is still based on the original
        function and the args, kwargs pair passed in. A common use for
        this would be allowing a contextually-aware function to be
        invoked in the manner of initializer/initargs, without those
        additional bits being part of the function invocation and
        therefore the memoization key, especially where they're not
        picklable at all.
        """
        self._shim_builder = shim_builder.make_builder(shim)
        self._get_storage_root = uris.to_lazy_uri(blob_storage_root)
        self._rerun_exceptions = rerun_exceptions
        self._by_id_registry = serialization_registry
        self._redirect = redirect

        self._run_directory = run_summary.resolve_run_directory_path()

        self._calls_registry: dict[ty.Callable, list[ty.Callable]] = defaultdict(list)

    def calls(self, caller: ty.Callable, *callees: ty.Callable) -> Self:
        """Register that the first Callable calls the provided Callables(s).

        This is (currently) used to ensure that function-logic-keys on the callees affect
        the memoization of the caller. Callees that do not have a function-logic-key will
        be ignored for this purpose; however there are no known reasons why your
        underlying Callable should not have a function-logic-key, unless it has never been
        modified since its creation.

        The interface is more general and could in theory be used for other purposes in
        the future.
        """
        self._calls_registry[caller].extend(callees)
        return self  # returns self mainly to faciliate use with use_runner.

    def shared(self, *objs: ty.Any, **named_objs: ty.Any) -> None:
        """Set up memoizing pickle serialization for these objects.

        Provided names are used for debugging purposes only.
        """
        for obj in objs:
            self._by_id_registry[obj] = sha256_b64.Sha256B64Pickler()
        for name, obj in named_objs.items():
            self._by_id_registry[obj] = sha256_b64.Sha256B64Pickler(name)

    @cache.locking
    def _get_stateful_dumper(self, _root: str) -> _pickle.Dumper:
        """We want one of these per blob storage root, because the
        invocation and result must exist on the same blob store as
        any other automatically dumped objects, e.g. Paths or named
        objects, such that the full invocation payload is
        byte-for-byte identical, since its hash is our memoization
        key.
        """
        return _pickle.Dumper(
            ByIdSerializer(self._by_id_registry),
            CoordinatingPathSerializer(sha256_b64.Sha256B64PathStream(), Once()),
            _pickle.SourceArgumentPickler(),
            _pickle.NestedFunctionWithLogicKeyPickler(),
        )

    def _serialize_args_kwargs(
        self,
        storage_root: str,
        func: ty.Callable[..., T],
        args: Args,
        kwargs: Kwargs,
        *,
        summary_inputs: ArgumentUris | None = None,
    ) -> bytes:
        # Why do we need func in order to serialize args and kwargs? Because
        # we use it to bind the arguments to the function first, which makes that part
        # deterministic and also 'reifies' any default arguments, so we don't have any implicit state.
        return _pickle.freeze_args_kwargs(
            self._get_stateful_dumper(storage_root),
            func,
            args,
            kwargs,
            summary_inputs,
        )

    def _serialize_invocation(
        self, storage_root: str, func: ty.Callable[..., T], args_kwargs: bytes
    ) -> bytes:
        # The hashref map was populated as a side effect of _serialize_args_kwargs
        # (via SourceArgumentPickler). Embed it as a JSON header so the remote side
        # can resolve all Source arguments from the invocation file alone.
        hashref_map = stacklocal_hashrefs()
        if hashref_map is None:
            raise RuntimeError(
                "No hashref context is open, so any Source arguments recorded during"
                " argument serialization would be lost. submit() opens this context;"
                " serialization outside it means a runner failed to carry submit's"
                " context onto the thread running this invocation."
            )
        header = json.dumps({"hashrefs": hashref_map} if hashref_map else {}, indent=2)
        return (
            header.encode("utf-8")
            + b"\n"
            + _pickle.gimme_bytes(
                self._get_stateful_dumper(storage_root),
                pickles.Invocation(
                    _pickle.wrap_f(self._redirect(func, _ARGS_CONTEXT(), _KWARGS_CONTEXT())),
                    args_kwargs,
                ),
            )
        )

    def _wrap_shim_builder(self, func: F, args: Args, kwargs: Kwargs) -> ty.Union[Shim, FutureShim]:
        base_shim = self._shim_builder(func, args, kwargs)
        return partial(mp_shim, base_shim)

    def submit(self, func: ty.Callable[..., T], /, *args: ty.Any, **kwargs: ty.Any) -> MopsFuture[T]:
        """Now that mops supports Futures, we can have an 'inner' API that returns a PFuture.

        We are trying to mimic the interface that concurrent.futures.Executors provide.
        """
        return self._submit_in_memospace(
            memo.make_function_memospace(
                _runner_prefix_for_pickled_functions(self._get_storage_root()), func
            ),
            func,
            args,
            kwargs,
        )

    def _submit_in_memospace(
        self, function_memospace: str, func: ty.Callable[..., T], args: Args, kwargs: Kwargs
    ) -> MopsFuture[T]:
        """`submit`, but into an already-derived function memospace.

        The memospace fixes everything about the memo URI except the arguments hash -
        blob root, pipeline id, memospace handlers and config, function name and logic
        keys - so a caller holding one (`peek`) can invoke later without re-resolving
        any of it from ambient context.
        """
        logger.debug("Preparing to run function via remote shim")
        with _ARGS_CONTEXT.set(args), _KWARGS_CONTEXT.set(kwargs), hashref_context({}):
            summary_inputs = ArgumentUris() if run_summary.RUN_NAME() else None
            return local.invoke_via_shim_or_return_memoized(
                partial(self._serialize_args_kwargs, summary_inputs=summary_inputs),
                self._serialize_invocation,
                self._wrap_shim_builder,
                _pickle.read_metadata_and_object,
                self._run_directory,
                self._calls_registry,
                collect_argument_uris=summary_inputs.collect if summary_inputs is not None else None,
            )(
                self._rerun_exceptions,
                function_memospace,
                func,
                args,
                kwargs,
            )

    def peek(
        self, func: ty.Callable[..., T], /, *args: ty.Any, **kwargs: ty.Any
    ) -> ty.Union[T, peek.Unmemoized[T]]:
        """The memoized result this call would return without computing, or `Unmemoized`.

        Derives the memo key exactly as `submit` would (same contexts, same
        serialization) but writes no invocation, result, exception, or lease state;
        `.shared()` argument bytes are the exception, see runner/peek.py.
        `Unmemoized.invoke()` performs the call as `__call__` would, into the
        memospace this peek resolved, so the location does not depend on the ambient
        context still being in place."""
        function_memospace = memo.make_function_memospace(
            _runner_prefix_for_pickled_functions(self._get_storage_root()), func
        )
        with _ARGS_CONTEXT.set(args), _KWARGS_CONTEXT.set(kwargs), hashref_context({}):
            return peek.peek_memoized(
                self._serialize_args_kwargs,
                _pickle.read_metadata_and_object,
                self._calls_registry,
                self._rerun_exceptions,
                function_memospace,
                func,
                args,
                kwargs,
                invoke=lambda peeked_uri: peek.invoke_filling(
                    peeked_uri,
                    lambda: self._derive_memo_uri(function_memospace, func, args, kwargs),
                    lambda: self._submit_in_memospace(function_memospace, func, args, kwargs),
                ),
            )

    def _derive_memo_uri(
        self, function_memospace: str, func: ty.Callable, args: Args, kwargs: Kwargs
    ) -> str:
        """Where this call would store its result, without reading or writing anything."""
        with _ARGS_CONTEXT.set(args), _KWARGS_CONTEXT.set(kwargs), hashref_context({}):
            return peek.derive_memo_uri(
                self._serialize_args_kwargs, self._calls_registry, function_memospace, func, args, kwargs
            )

    def __call__(self, func: ty.Callable[..., T], args: Args, kwargs: Kwargs) -> T:
        """Return result of running this function remotely via the shim.

        Passes data to shim process via pickles in a Blob Store.

        May return cached (previously-computed) results found via the
        derived function memo URI, which contains the determinstic
        hashed bytes of all the function arguments, but also
        additional namespacing including pipeline_id as documented
        in memo.function_memospace.py.
        """
        return self.submit(func, *args, **kwargs).result()
