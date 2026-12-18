import contextlib
import os
import typing as ty
from threading import Lock, RLock

import urllib3.exceptions
from cachetools import TTLCache
from kubernetes import client, config

from thds.core import fretry, log, scope

from .._utils.locked_cache import locked_cached
from . import narrow
from .config import kubeconfig_context

logger = log.getLogger(__name__)


def _retry_config(exc: Exception) -> bool:
    if isinstance(exc, config.ConfigException):
        logger.debug("Retrying config load...")
        return True
    return False


empty_config_retry = fretry.retry_sleep(_retry_config, fretry.expo(retries=3, delay=0.2))

_AUTH_RLOCK = RLock()


def _with_env_no_proxy(
    configuration: client.Configuration, environ: ty.Mapping[str, str]
) -> client.Configuration:
    """The kubernetes client reads HTTPS_PROXY from the environment but discards NO_PROXY, so in a
    pod with a forward proxy every API server call would go through it. Restore NO_PROXY."""
    configuration.no_proxy = environ.get("no_proxy") or environ.get("NO_PROXY") or None
    return configuration


def _new_api_client(kubeconfig_context: str) -> client.ApiClient:
    if "KUBERNETES_SERVICE_HOST" in os.environ:
        # in-pod there is exactly one cluster; the context is irrelevant. (Skipping the
        # kube-config probe also avoids the kubernetes library's root-logger WARNING about
        # falling back to inCluster config, which otherwise recurs on every token refresh.)
        config.load_incluster_config()
        return client.ApiClient(
            configuration=_with_env_no_proxy(client.Configuration.get_default_copy(), os.environ)
        )

    if not kubeconfig_context:
        return config.new_client_from_config()

    try:
        return config.new_client_from_config(context=kubeconfig_context)
    except config.ConfigException as e:
        raise config.ConfigException(
            f"`mops` was asked to use the kubeconfig context {kubeconfig_context!r} but it was"
            f" not found in your kubeconfig. Use your cloud provider's CLI to add credentials"
            f" for that cluster, then retry. (original error: {e})"
        ) from e


# TTL'd because exec-plugin credentials (kubelogin) expire, and rebuilding the client
# re-resolves them. Keyed per context, so launches targeting different clusters each get a
# client bound to their own cluster, independent of the process-global default configuration.
@locked_cached(TTLCache(8, ttl=120), lock=_AUTH_RLOCK)
def api_client(kubeconfig_context: str = "") -> client.ApiClient:
    logger.debug("Building Kubernetes ApiClient for context %r...", kubeconfig_context)
    return empty_config_retry(_new_api_client)(kubeconfig_context)


@locked_cached(TTLCache(1, ttl=120), lock=_AUTH_RLOCK)
def load_config() -> None:
    """__Here for backwards-compatibility.__

    Set the kubernetes library's process-global default Configuration - what bare
    `client.FooApi()` constructors read - to the configured context's configuration.

    This exists for code outside the mops launch->watch->logs pipeline (`apply_yaml`, external
    bare-client callers); mops's own machinery passes `api_client(context)` explicitly. It is
    just a promotion of `api_client`'s configuration, so both views share one loader, one
    retry policy, and one credential-refresh cadence."""
    logger.debug("Loading Kubernetes config...")
    try:
        client.Configuration.set_default(api_client(kubeconfig_context()).configuration)
    except config.ConfigException:
        logger.error("Failed to load kube-config")


def cache_clear() -> None:
    """Manually clearing the cache is hacky, but we found a bug that necessitated it."""
    load_config.cache_clear()  # type: ignore[pyrefly:missing-attribute]
    api_client.cache_clear()  # type: ignore[pyrefly:missing-attribute]


@scope.bound
def upsert_namespace(
    namespace: str,
    kubeconfig_context: str = "",
    created_cache: ty.Set[ty.Tuple[str, str]] = set(),  # noqa: B006
) -> None:
    scope.enter(_AUTH_RLOCK)
    key = (kubeconfig_context, namespace)
    if key in created_cache:
        return
    logger.debug("Creating namespace if not exists: %s" % namespace)
    kubeapi = client.CoreV1Api(api_client=api_client(kubeconfig_context))
    ns_obj = client.V1Namespace(metadata=client.V1ObjectMeta(name=namespace))
    namespaces = set([narrow.name_of(item) for item in kubeapi.list_namespace().items])
    if namespace not in namespaces:
        logger.info(f"Creating namespace {namespace}")
        kubeapi.create_namespace(ns_obj)
    created_cache.add(key)


class MissingServiceAccountError(Exception):
    """The Job's ServiceAccount does not exist in its namespace."""


_ServiceAccountKey = ty.Tuple[str, str, str]  # (kubeconfig context, namespace, ServiceAccount)
_SERVICE_ACCOUNT_READ_TIMEOUT = (5.0, 10.0)  # (connect, read) seconds
_found_service_accounts: ty.Set[_ServiceAccountKey] = set()
_service_account_locks: ty.Dict[_ServiceAccountKey, Lock] = dict()
_service_account_locks_lock = Lock()


def _service_account_lock(key: _ServiceAccountKey) -> Lock:
    with _service_account_locks_lock:
        return _service_account_locks.setdefault(key, Lock())


def require_service_account(
    namespace: str,
    service_account: str,
    kubeconfig_context: str = "",
    read_slot: ty.ContextManager[ty.Any] = contextlib.nullcontext(),
) -> None:
    """Raise if the ServiceAccount is missing, rather than create a Job that never starts.

    Kubernetes refuses every pod of such a Job, and the Job never fails, so its caller
    would wait forever. Reads once per process for each ServiceAccount found; a missing
    one is read again on the next launch. The `default` ServiceAccount is not read: every
    namespace gets one, a moment after the namespace is created.

    Each ServiceAccount has its own lock, so a slow read holds up only launches under that
    ServiceAccount. `read_slot` is held only for the read itself. A read that cannot reach
    the API, or is not allowed, launches anyway."""
    if not service_account or service_account == "default":
        return
    key = (kubeconfig_context, namespace, service_account)
    if key in _found_service_accounts:
        return
    with _service_account_lock(key):
        if key in _found_service_accounts:
            return
        kubeapi = client.CoreV1Api(api_client=api_client(kubeconfig_context))
        try:
            with read_slot:
                kubeapi.read_namespaced_service_account(
                    name=service_account,
                    namespace=namespace,
                    _request_timeout=_SERVICE_ACCOUNT_READ_TIMEOUT,
                )
        except client.exceptions.ApiException as e:
            if e.status == 404:
                raise MissingServiceAccountError(
                    f"ServiceAccount {service_account} does not exist in namespace {namespace}."
                    " Kubernetes would create no pods for this Job. Create the ServiceAccount,"
                    " or launch the Job under one that exists."
                ) from e
            if e.status != 403:
                raise
            logger.warning(
                "Cannot read ServiceAccount %s in namespace %s, so cannot check that it exists",
                service_account,
                namespace,
            )
        except urllib3.exceptions.HTTPError as e:
            # not cached, so the next launch reads again
            logger.warning(
                "Could not read ServiceAccount %s in namespace %s (%s); launching without checking it",
                service_account,
                namespace,
                e,
            )
            return
        _found_service_accounts.add(key)


def core_client() -> client.CoreV1Api:
    """Returns a CoreV1Api client bound to the configured kubeconfig context."""
    return client.CoreV1Api(api_client=api_client(kubeconfig_context()))
    # Passing the config item's value (rather than "") preserves load_config's behavior of
    # honoring `mops.k8s.kubeconfig_context` - api_client("") means kubernetes-default loading,
    # which deliberately does NOT consult the config item.
