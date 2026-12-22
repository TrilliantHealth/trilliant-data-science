import datetime as dt
import json
import os
import pickle
import typing as ty
from pathlib import Path

from thds.core import cache, config, files, log, pickle_visit, source
from thds.mops.pure.core.memo import function_memospace
from thds.mops.pure.core.metadata import get_invoked_by

from ...core import metadata

MOPS_SUMMARY_DIR = config.item("thds.mops.summary.dir", default=Path(".mops/summary"), parse=Path)
RUN_NAME = config.item(
    "thds.mops.summary.run_name",
    default=f"{dt.datetime.utcnow().isoformat()}-pid{os.getpid()}-{get_invoked_by()}",
)

InvocationType = ty.Literal["memoized", "invoked", "awaited"]

logger = log.getLogger(__name__)


class LogEntryV1(ty.TypedDict):
    function_name: str
    memo_uri: str
    timestamp: str  # more or less "when did this complete?"
    status: InvocationType  # old name that we're retaining for compatibility


class LogEntry(LogEntryV1, total=False):
    runner_prefix: str  # includes env and any prefixes like mops2-mpf
    pipeline_id: str
    function_logic_key: str
    was_error: bool

    total_runtime_minutes: float
    remote_runtime_minutes: float
    invoked_by: str
    invoker_code_version: str
    remote_code_version: str

    uris_in_args_kwargs: ty.List[str]
    uris_in_rvalue: ty.List[str]

    extra: dict[str, str]


def resolve_run_directory_path() -> Path:
    """Compute the run directory path without creating it on disk.

    Safe to call at import time — no I/O side effects.
    """
    return MOPS_SUMMARY_DIR() / RUN_NAME()


@cache.locking
def _ensure_run_directory(run_directory: str) -> None:
    """Create the directory on disk (called at most once per path per process).

    Also propagates the run name to the environment so forked/spawned
    children inherit the same summary directory.
    """
    path = Path(run_directory)
    try:
        path.mkdir(parents=True, exist_ok=True)
    except Exception:
        mops_root = MOPS_SUMMARY_DIR()
        if mops_root.exists() and not mops_root.is_dir():
            logger.error(
                f"mops summary directory must be a directory: '{mops_root}'"
                " Please delete this file and allow mops to recreate it!"
            )
        else:
            raise
        return

    env_var = RUN_NAME.envname
    if env_var not in os.environ:
        os.environ[env_var] = RUN_NAME()


def _generate_log_filename(
    run_directory: Path, invoked_at: dt.datetime, name: str, args_hash: str
) -> Path:
    """Generate a log filename using an invoked_at timestamp, the function name, and part
    of the args hash, ensuring uniqueness.
    """
    timestamp = invoked_at.strftime("%Y%m%d%H%M%S")
    filename = f"{timestamp}-{args_hash[:20]}-{name}.json"
    return run_directory / filename


def _collect_source_uri(uris: set[str], unknown: ty.Any) -> None:
    if isinstance(unknown, type):
        return

    if hasattr(unknown, "stored_uri") and isinstance(unknown.stored_uri, str):
        uris.add(unknown.stored_uri)
    if isinstance(unknown, source.Source):
        uris.add(unknown.uri)
    if hasattr(unknown, "sa") and hasattr(unknown, "container") and hasattr(unknown, "path"):
        uris.add(str(unknown))
    if isinstance(unknown, str) and (unknown.startswith("adls://") or unknown.startswith("file://")):
        uris.add(unknown)
    if hasattr(unknown, "material"):
        material = unknown.material
        if callable(material):
            mat = material()
            # recurse!
            for uri in extract_source_uris(mat):
                uris.add(uri)


def collect_source_uri(uris: set[str], value: ty.Any) -> None:
    try:
        _collect_source_uri(uris, value)
    except Exception:
        logger.warning("Unable to inspect %s for run summary URIs", type(value).__name__, exc_info=True)


def extract_source_uris(obj: ty.Any) -> set[str]:
    uris: set[str] = set()
    try:
        pickle_visit.recursive_visit(lambda value: collect_source_uri(uris, value), obj)
    except pickle.PicklingError:
        pass
    except Exception as exc:
        logger.warning(f'Unexpected error trying to extract URIs from "%s"; {exc}', obj)

    return uris


def log_function_execution(
    run_directory: ty.Optional[Path],
    memo_uri: str,
    itype: InvocationType,
    metadata: ty.Optional[metadata.ResultMetadata] = None,
    runner_prefix: str = "",
    was_error: bool = False,
    return_value: ty.Any = None,
    args_kwargs_uris: ty.Collection[str] = (),
) -> None:
    if not run_directory:
        logger.debug("Not writing function summary for %s", memo_uri)
        return

    if not RUN_NAME():
        logger.debug("mops run summary is disabled.")
        return

    _ensure_run_directory(str(run_directory))

    invoked_at = metadata.invoked_at if metadata else dt.datetime.utcnow()

    parts = function_memospace.parse_memo_uri(memo_uri, runner_prefix)
    full_function_name = f"{parts.function_module}:{parts.function_name}"
    log_file = _generate_log_filename(run_directory, invoked_at, full_function_name, parts.args_hash)

    log_entry: LogEntry = {
        "function_name": full_function_name,
        "memo_uri": memo_uri,
        "runner_prefix": parts.runner_prefix,
        "pipeline_id": parts.pipeline_id,
        "function_logic_key": parts.function_logic_key,
        "timestamp": invoked_at.isoformat(),
        "status": itype,
        "was_error": was_error,
    }
    if metadata:
        log_entry["total_runtime_minutes"] = metadata.result_wall_minutes
        log_entry["remote_runtime_minutes"] = metadata.remote_wall_minutes
        log_entry["invoked_by"] = metadata.invoked_by
        log_entry["invoker_code_version"] = metadata.invoker_code_version
        log_entry["remote_code_version"] = metadata.remote_code_version
        if metadata.extra:
            log_entry["extra"] = metadata.extra
        # we don't bother with invoked_at or remote_started_at because they can be
        # inferred from the timestamp and the wall times
    if args_kwargs_uris:
        log_entry["uris_in_args_kwargs"] = sorted(args_kwargs_uris)
    if source_uris := extract_source_uris(return_value):
        log_entry["uris_in_rvalue"] = sorted(source_uris)

    try:
        with files.atomic_text_writer(log_file) as file:
            json.dump(log_entry, file, indent=2)
    except Exception:
        logger.exception(f"Failed to write mops function invocation log file at '{log_file}'")
