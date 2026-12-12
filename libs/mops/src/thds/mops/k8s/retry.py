import time
import typing as ty
from functools import wraps

import urllib3.exceptions
from kubernetes import client

from . import api_errors, auth, config
from ._shared import logger

F = ty.TypeVar("F", bound=ty.Callable)


# The first thing you should know about the Kubernetes SDK is that it
# is riddled with race conditions and timeouts and all kinds of
# horrible gremlins.  This first function/decorator is an _ongoing_
# attempt to deal with the fallout from that.  Hopefully from now on
# we'll be able to consolidate/maintain all of that logic in a single
# place:


_URLLIB_COMMON = (
    urllib3.exceptions.ProtocolError,
    urllib3.exceptions.MaxRetryError,
)
_TRANSIENT_API_STATUSES = frozenset({429, 500, 502, 503, 504})
# A gateway or overloaded API server answers with these; they usually clear within seconds,
# so they get a short exponential backoff rather than the full retry budget.


def _is_transient_api_error(ex: Exception) -> bool:
    return isinstance(ex, client.exceptions.ApiException) and ex.status in _TRANSIENT_API_STATUSES


def k8s_sdk_retry(
    get_retry_args_kwargs: ty.Optional[ty.Callable[[int], ty.Tuple[tuple, dict]]] = None,
    should_retry: ty.Callable[[Exception], bool] = lambda _: False,
    max_retries: int = 20,
) -> ty.Callable[[F], F]:
    """Handle the common cases - lets you decide about uncommon ones."""

    def decorator(f: F) -> F:
        @wraps(f)
        # type: ignore[pyrefly:implicit-any-parameter, pyrefly:unannotated-return]
        def wrapper(*args, **kwargs):
            i = 0
            transient_api_retries = 0

            def _raise_if_max(i: int) -> None:
                if i >= max_retries:
                    logger.warning(f"Failing after {i} tries")
                    raise

            while True:
                try:
                    return f(*args, **kwargs)
                except Exception as ex:
                    # some shared behavior for all exceptions means we want a single except block
                    api_errors.record(ex)
                    _raise_if_max(i)
                    delay = config.k8s_monitor_delay()
                    if isinstance(ex, _URLLIB_COMMON):
                        # these are extremely common and should always be retried
                        logger.debug(
                            "Encountered probable connection timeout - retrying",
                            exc=str(ex),
                        )
                        # necessary b/c https://github.com/kubernetes-client/python/issues/1234
                    elif isinstance(ex, client.exceptions.ApiException) and ex.reason == "Unauthorized":
                        # this one is fairly common - who knows why their SDK can't handle this automatically.
                        #
                        # https://github.com/kubernetes-client/python/blob/release-18.0/kubernetes/client/exceptions.py?ts=4#L84
                        logger.info(f"{ex} - retrying after auth failure")
                        auth.cache_clear()
                        # ^ Retried callables build their API objects via auth.api_client(ctx), so
                        # clearing forces fresh credentials on the next attempt. (Bare-client code
                        # that calls auth.load_config() per attempt self-heals the same way - the
                        # clear makes its next load_config() a real reload instead of a cached no-op.)
                    elif _is_transient_api_error(ex):
                        if transient_api_retries >= config.k8s_transient_api_error_max_retries():
                            raise

                        delay = 2**transient_api_retries
                        transient_api_retries += 1
                    elif not should_retry(ex):
                        raise

                    i += 1
                    logger.info(f"Will retry after K8S error {str(ex)}; attempt {i}")
                    time.sleep(delay)
                if get_retry_args_kwargs:
                    args, kwargs = get_retry_args_kwargs(i)

        return ty.cast(F, wrapper)

    return decorator
