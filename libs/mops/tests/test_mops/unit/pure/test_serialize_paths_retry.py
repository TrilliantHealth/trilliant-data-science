from pathlib import Path
from unittest.mock import Mock

import pytest

from thds.mops._utils import once
from thds.mops.pure.core import deferred_work
from thds.mops.pure.core.serialize_paths import CoordinatingPathSerializer

from ..bounded_attempt import BoundedAttempt


def _serialize_and_upload(serializer: CoordinatingPathSerializer, path: Path) -> None:
    with deferred_work.open_context():
        serializer(path)
        deferred_work.perform_all()


def test_upload_is_retried_after_a_failed_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(once, "_Attempt", BoundedAttempt)
    path = tmp_path / "input"
    path.write_bytes(b"input")
    stream = Mock()
    stream.local_to_remote.side_effect = [OSError("injected write failure"), None, None]
    serializer = CoordinatingPathSerializer(stream, once.Once())

    with pytest.raises(OSError, match="injected write failure"):
        _serialize_and_upload(serializer, path)

    _serialize_and_upload(serializer, path)
    assert stream.local_to_remote.call_count == 3

    _serialize_and_upload(serializer, path)
    assert stream.local_to_remote.call_count == 3
