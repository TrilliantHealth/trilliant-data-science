import os
import subprocess
import uuid
from datetime import datetime

from thds.core.log import getLogger
from thds.mops.pure import MemoizingPicklingRunner, pipeline_id_mask, use_runner

from ...config import TEST_TMP_URI

logger = getLogger(__name__)

# Subprocess shims inherit this value so nested calls stay in the same test session.
_SESSION_ID = os.environ.setdefault(
    "THDS_MOPS_TEST_SESSION_ID",
    f"{datetime.utcnow().strftime('%Y-%m-%dT%H%M%S')}-{uuid.uuid4().hex}",
)


def _subprocess_remote(args_list):
    logger.info(f"Invoking shim runner with args {args_list}")
    subprocess.run(["python", "-m", "thds.mops.pure.core.entry.main", *args_list])
    logger.info("Completed shim runner")


runner = MemoizingPicklingRunner(_subprocess_remote, TEST_TMP_URI)


def clear_cache():
    pass


def _adls_shim_with_pipeline_id(func):
    """Wrap use_runner with a default pipeline_id for test identification."""
    pipeline_id = f"mops-test/{_SESSION_ID}"
    return pipeline_id_mask(pipeline_id)(use_runner(runner)(func))


adls_shim = _adls_shim_with_pipeline_id
