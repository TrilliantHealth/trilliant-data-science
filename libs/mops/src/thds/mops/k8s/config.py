from datetime import timedelta

from thds.core import config

from .namespace import parse_namespace, user_namespace

k8s_namespace = config.item("mops.k8s.namespace", user_namespace(), parse=parse_namespace)
k8s_namespace_env_var_key = config.item("mops.k8s.namespace_env_var_key", "MOPS_K8S_NAMESPACE")
# the above is used to embed the current namespace _inside_ the container as an
# environment variable.  it will not affect how your namespace is selected in the first
# place.

k8s_watch_object_stale_seconds = config.item("mops.k8s.watch.object_stale_seconds", 5 * 60, parse=int)
k8s_acr_url = config.item("mops.k8s.acr.url", "")
k8s_job_retry_count = config.item("mops.k8s.job.retry_count", 6, parse=int)
k8s_job_cleanup_ttl_seconds_after_completion = config.item(
    "mops.k8s.job.cleanup_ttl_seconds", int(timedelta(minutes=60).total_seconds()), parse=int
)

# https://github.com/kubernetes-client/python/blob/master/examples/watch/timeout-settings.md
# Server timeout is enforced server-side and more reliable than client-side read timeout.
# We use 2 minutes to ensure the watch restarts regularly and re-lists jobs, providing
# a reliable fallback when the watch stream stops delivering events (which happens often).
k8s_watch_server_timeout_seconds = config.item(
    "mops.k8s.watch.server_timeout", int(timedelta(minutes=2).total_seconds()), parse=int
)
k8s_watch_connection_timeout_seconds = config.item(
    "mops.k8s.watch.connection_timeout", int(timedelta(seconds=5).total_seconds()), parse=int
)
k8s_watch_read_timeout_seconds = config.item(
    "mops.k8s.watch.read_timeout", int(timedelta(seconds=20).total_seconds()), parse=int
)
# the above values are designed to retry aggressively if we're not receiving events; from
# what I've read online, k9s exhibits similar behavior (though I don't know what their
# values are, and it's not 100% clear to me that they have different types of timeouts
# from trying to grep their codebase.).

# whereas the below values are designed to timeout slowly, since many k8s pods don't emit logs
# on a regular basis.
k8s_logs_watch_connection_timeout_seconds = config.item(
    "mops.k8s.logs.watch.connection_timeout", int(timedelta(seconds=10).total_seconds()), parse=int
)
k8s_logs_watch_read_timeout_seconds = config.item(
    "mops.k8s.logs.watch.read_timeout", int(timedelta(seconds=180).total_seconds()), parse=int
)

k8s_monitor_delay = config.item("mops.k8s.monitor.delay_seconds", 5, parse=int)
k8s_monitor_max_attempts = config.item("mops.k8s.monitor.max_attempts", 100, parse=int)
k8s_transient_api_error_max_retries = config.item(
    "mops.k8s.transient_api_error.max_retries", 5, parse=int
)
# retries of a 429 or 5xx API response, which back off 1, 2, 4, 8, 16s... rather than
# waiting the monitor delay.

# Deprecated, and no longer read: mops adds no AAD Pod Identity label. Kept so that existing
# imports and config files keep working.
aad_pod_managed_identity = config.item("mops.k8s.azure.aad_pod_managed_identity", "")

# Deprecated, and no longer read: whether a Job's pods get Workload Identity is up to its job
# transform. Kept so that existing imports and config files keep working.
namespaces_supporting_workload_identity = config.item(
    "mops.k8s.azure.namespaces_supporting_workload_identity", ["default"]
)

# Read a Job's ServiceAccount before creating the Job, and raise if it does not exist.
# Kubernetes creates no pods for such a Job, and the Job never fails.
check_service_accounts = config.item("mops.k8s.check_service_accounts", False, parse=config.tobool)

# Pin which kubeconfig context this mops config targets. When set, mops loads that
# context regardless of the user's current-context, so the same config can't
# accidentally route pods to a different cluster the user happens to have selected.
# Empty string means "use whatever kubernetes.config.load_config picks by default".
kubeconfig_context = config.item("mops.k8s.kubeconfig_context", "")
