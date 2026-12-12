"""Recent Kubernetes API errors, kept so that a log line about a Job the watch lost
can say whether the API was struggling at the time."""

import collections
import threading
import time

_MAX_KEPT = 500
_RECENT = collections.deque[tuple[float, str]](maxlen=_MAX_KEPT)
_LOCK = threading.Lock()


def record(error: BaseException) -> None:
    with _LOCK:
        _RECENT.append((time.monotonic(), f"{type(error).__name__}: {error}"))


def summary(within_seconds: float) -> str:
    now = time.monotonic()
    with _LOCK:
        recent = [(at, message) for at, message in _RECENT if now - at <= within_seconds]

    if not recent:
        return f"no K8S API errors in the last {within_seconds:.0f}s"

    latest_at, latest = recent[-1]
    count = f"{len(recent)}+" if len(recent) == _MAX_KEPT else str(len(recent))
    return (
        f"{count} K8S API errors in the last {within_seconds:.0f}s,"
        f" latest {now - latest_at:.0f}s ago: {latest[:300]}"
    )
