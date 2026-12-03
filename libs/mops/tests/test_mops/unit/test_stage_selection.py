import json
import os
import subprocess
import sys
from collections import abc
from pathlib import Path


def _selected(tmp_path: Path, marker_args: abc.Sequence[str]) -> set[str]:
    output = tmp_path / "selected.json"
    env = {
        **os.environ,
        "PYTHONPATH": str(tmp_path) + os.pathsep + os.environ.get("PYTHONPATH", ""),
        "THDS_TEST_SELECTION_OUTPUT": str(output),
        "PYTEST_ADDOPTS": "",
    }
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests",
            "--collect-only",
            "-q",
            "-p",
            "selection_probe",
            "--test-uri-root",
            (tmp_path / "memo").as_uri(),
            *marker_args,
        ],
        env=env,
        cwd=Path(__file__).resolve().parents[3],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return set(json.loads(output.read_text()))


def test_default_and_integration_selections_partition_the_suite(tmp_path: Path) -> None:
    (tmp_path / "selection_probe.py").write_text(
        "import json, os\n"
        "from pathlib import Path\n"
        "def pytest_collection_finish(session):\n"
        "    Path(os.environ['THDS_TEST_SELECTION_OUTPUT']).write_text(\n"
        "        json.dumps([item.nodeid for item in session.items]))\n"
    )
    all_tests = _selected(tmp_path, ["-m", ""])
    ordinary = _selected(tmp_path, [])
    integration = _selected(tmp_path, ["-m", "integration or pyspark"])
    assert ordinary and integration
    assert ordinary.isdisjoint(integration)
    assert ordinary | integration == all_tests
