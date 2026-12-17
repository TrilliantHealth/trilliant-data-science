import subprocess
import tempfile

import kubernetes
from kubernetes import client, utils

from . import auth


def format_yaml(yaml_template_str: str, **template_values: str) -> str:
    return yaml_template_str.format(**template_values)


def kubectl_apply_file(yaml_path: str, kubeconfig_context: None | str = None) -> None:
    context_args = [] if kubeconfig_context is None else [f"--context={kubeconfig_context}"]
    subprocess.run(["kubectl", "apply", *context_args, "-f", yaml_path], check=True)


def kubectl_apply(yaml_string: str) -> None:
    with tempfile.NamedTemporaryFile("w", prefix="kubectl-yaml") as f:
        f.write(yaml_string)
        f.flush()
        kubectl_apply_file(f.name)


def apply_yaml(yaml_path: str, kubeconfig_context: None | str = None) -> None:
    """Apply the objects in the YAML file to the cluster that `kubeconfig_context` names.

    None means the kubernetes library's process-global default configuration, which `auth.load_config`
    sets, or kubectl's current context with a kubernetes library older than 32.
    """
    if int(kubernetes.__version__.split(".")[0]) < 32:
        kubectl_apply_file(yaml_path, kubeconfig_context)  # best effort
        return

    # NOTE: Prior to 32.0.0, this function doesn't actually server-side apply.
    # https://github.com/kubernetes-client/python/pull/2252
    # Hence the check above to use kubectl for older versions.
    api_client = (
        client.ApiClient() if kubeconfig_context is None else auth.api_client(kubeconfig_context)
    )
    utils.create_from_yaml(api_client, yaml_path, apply=True)


def create_yaml_template(
    yaml_str: str, *, kubeconfig_context: None | str = None, **template_values: str
) -> None:
    """Format a YAML template with the given keyword arguments, then apply it with `apply_yaml`."""
    formatted_yaml = format_yaml(yaml_str, **template_values)
    with tempfile.NamedTemporaryFile("w", prefix="kubectl-yaml") as f:
        f.write(formatted_yaml)
        f.flush()
        apply_yaml(f.name, kubeconfig_context)
