import json
import pickle
from pathlib import Path
from unittest.mock import Mock

import pytest

from thds.core import files, source
from thds.mops import pure
from thds.mops.pure.tools.summarize import run_summary


class _Input:
    def __init__(self, uri: str):
        self.stored_uri = uri
        self.serializations = 0

    def __getstate__(self) -> str:
        self.serializations += 1
        return self.stored_uri


class _KeyedMaterial:
    def material(self, key: str) -> str:
        return key


def _consume(inputs: list[object]) -> int:
    return len(inputs)


@pytest.mark.parametrize("run_name", ["", "enabled"])
def test_cached_call_serializes_arguments_once(tmp_path: Path, run_name: str) -> None:
    with (
        run_summary.MOPS_SUMMARY_DIR.set_local(tmp_path / "summary"),
        run_summary.RUN_NAME.set_local(run_name),
    ):
        runner = pure.MemoizingPicklingRunner(Mock(), (tmp_path / "store").as_uri())
        item = _Input("file:///input")
        inputs = [source.Source(uri="file:///source"), _KeyedMaterial(), item]
        miss = runner.peek(_consume, inputs)
        assert isinstance(miss, pure.Unmemoized)
        result_path = files.path_from_uri(miss.memo_uri) / "result"
        result_path.parent.mkdir(parents=True)
        result_path.write_bytes(pickle.dumps(1))
        before = item.serializations
        assert runner.submit(_consume, inputs).result() == 1
        assert item.serializations == before + 1
        summaries = list((tmp_path / "summary").rglob("*.json"))
        if run_name:
            assert len(summaries) == 1
            assert json.loads(summaries[0].read_text())["uris_in_args_kwargs"] == [
                item.stored_uri,
                "file:///source",
            ]
        else:
            assert not summaries
