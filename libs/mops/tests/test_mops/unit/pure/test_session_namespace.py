import json
import os
import subprocess
import sys
from pathlib import Path


def test_independent_sessions_have_distinct_namespaces_inherited_by_shims() -> None:
    program = """
import json
import os
import subprocess
import sys
from tests.test_mops.integration.pure import _util

child = subprocess.check_output([
    sys.executable, "-c",
    "import os; from tests.test_mops.integration.pure import _util; "
    "print(os.environ['THDS_MOPS_TEST_SESSION_ID'])",
], text=True).strip().splitlines()[-1]
print(json.dumps([os.environ['THDS_MOPS_TEST_SESSION_ID'], child]))
"""
    env = {key: value for key, value in os.environ.items() if key != "THDS_MOPS_TEST_SESSION_ID"}
    first, second = [
        json.loads(
            subprocess.check_output(
                [sys.executable, "-c", program],
                env=env,
                text=True,
                timeout=20,
                cwd=Path(__file__).resolve().parents[4],
            )
            .strip()
            .splitlines()[-1]
        )
        for _ in range(2)
    ]
    assert first[0] == first[1] and second[0] == second[1]
    assert first[0] != second[0]
