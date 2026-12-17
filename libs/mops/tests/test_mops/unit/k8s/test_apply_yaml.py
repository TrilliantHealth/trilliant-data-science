import subprocess
import sys
import typing as ty
from pathlib import Path

import kubernetes
import pytest
from kubernetes import client, utils

from thds.mops.k8s import apply_yaml, auth


def test_imports_without_packaging() -> None:
    """mops does not declare `packaging`, so an install of its dependencies need not have it."""
    without_packaging = "import sys; sys.modules['packaging'] = None; import thds.mops.k8s.apply_yaml"
    result = subprocess.run([sys.executable, "-c", without_packaging], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "kubernetes_version, applied_by",
    [
        pytest.param("9.0.1", "kubectl", id="one-digit-major"),
        pytest.param("31.0.0", "kubectl", id="major-31"),
        pytest.param("32.0.0", "sdk", id="major-32"),
        pytest.param("37.0.1", "sdk", id="major-37"),
    ],
)
def test_the_sdk_applies_from_kubernetes_32(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kubernetes_version: str, applied_by: str
) -> None:
    applied: list[str] = []
    monkeypatch.setattr(kubernetes, "__version__", kubernetes_version)
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: applied.append("kubectl"))
    monkeypatch.setattr(utils, "create_from_yaml", lambda *args, **kwargs: applied.append("sdk"))
    yaml_path = tmp_path / "objects.yml"
    yaml_path.write_text("")

    apply_yaml.apply_yaml(str(yaml_path))

    assert applied == [applied_by]


@pytest.mark.parametrize(
    "kubernetes_version",
    [pytest.param("37.0.1", id="sdk-apply"), pytest.param("31.0.0", id="kubectl-apply")],
)
@pytest.mark.parametrize(
    "kubeconfig_context",
    [pytest.param("ctx-a", id="named-context"), pytest.param(None, id="default-config")],
)
def test_applies_in_the_named_context(
    monkeypatch: pytest.MonkeyPatch, kubernetes_version: str, kubeconfig_context: None | str
) -> None:
    built: dict[int, str] = {}
    contexts: list[None | str] = []

    def api_client(context: str = "") -> client.ApiClient:
        new_client = client.ApiClient()
        built[id(new_client)] = context
        return new_client

    def kubectl(args: list[str], **kwargs: ty.Any) -> None:
        contexts.append(
            next((a.removeprefix("--context=") for a in args if a.startswith("--context=")), None)
        )

    def create_from_yaml(k8s_client: client.ApiClient, yaml_file: str, **kwargs: ty.Any) -> None:
        contexts.append(built.get(id(k8s_client)))

    monkeypatch.setattr(kubernetes, "__version__", kubernetes_version)
    monkeypatch.setattr(auth, "api_client", api_client)
    monkeypatch.setattr(subprocess, "run", kubectl)
    monkeypatch.setattr(utils, "create_from_yaml", create_from_yaml)

    apply_yaml.create_yaml_template("", kubeconfig_context=kubeconfig_context)

    assert contexts == [kubeconfig_context]
