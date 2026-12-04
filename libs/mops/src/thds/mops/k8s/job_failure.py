import typing as ty
from collections import abc

import kubernetes.config
import urllib3.exceptions
from kubernetes import client

from . import auth
from ._shared import logger
from .target import K8sTarget

_POD_LIST_TIMEOUT_SECONDS = 30.0


class K8sJobFailedError(Exception):
    """Raised by `launch` when a Job is seen to terminate in a Failed state."""


class K8sJobOOMKilledError(K8sJobFailedError):
    """The Job failed and Kubernetes reports a container in its pod as OOM-killed. That
    may be the container exceeding its own memory limit, or the node running out of
    memory as a whole."""


def _oom_killed_containers(pods: abc.Iterable[client.V1Pod]) -> list[str]:
    """Each container whose termination reason is `OOMKilled`, with its memory limit when
    it declares one: `"main (memory limit 240G)"`."""

    def limit(pod: client.V1Pod, container_name: str) -> str:
        for container in getattr(pod.spec, "containers", None) or ():
            if container.name == container_name:
                return ((container.resources and container.resources.limits) or {}).get("memory", "")
        return ""

    return [
        f"{status.name} (memory limit {mem})" if (mem := limit(pod, status.name)) else status.name
        for pod in pods
        for status in getattr(pod.status, "container_statuses", None) or ()
        if status.state and status.state.terminated and status.state.terminated.reason == "OOMKilled"
    ]


def job_failed_error(message: str, pods: abc.Iterable[client.V1Pod]) -> K8sJobFailedError:
    if killed := _oom_killed_containers(pods):
        return K8sJobOOMKilledError(f"{message}; OOM-killed: {', '.join(killed)}")

    return K8sJobFailedError(message)


def job_pods(job_name: str, target: K8sTarget) -> ty.Sequence[client.V1Pod]:
    """Best effort: a pod that can't be listed only costs the failure its reason, so a
    failure to reach or authenticate to the API is logged and yields no pods."""
    try:
        return (
            client.CoreV1Api(api_client=auth.api_client(target.kubeconfig_context))
            .list_namespaced_pod(
                namespace=target.namespace,
                label_selector=f"job-name={job_name}",
                _request_timeout=_POD_LIST_TIMEOUT_SECONDS,
            )
            .items
        )
    except (
        client.exceptions.ApiException,
        urllib3.exceptions.HTTPError,
        kubernetes.config.ConfigException,
    ):
        logger.warning(
            "Could not list pods of failed Job %s to learn why it failed", job_name, exc_info=True
        )
        return ()
