import types
from pathlib import Path

import pytest

from thds.core import link
from thds.tabularasa import __main__ as cli
from thds.tabularasa.schema import metaschema


def _sync_down(local_path: Path, downloaded: Path, monkeypatch: pytest.MonkeyPatch) -> bool:
    monkeypatch.setattr(
        cli, "sync_adls_data", lambda spec: [types.SimpleNamespace(local_path=downloaded)]
    )
    manager = object.__new__(cli.ReferenceDataManager)
    manager.logger = cli.logging.getLogger(__name__)
    blob_store = metaschema.RemoteBlobStoreSpec(
        adls_account="account", adls_filesystem="container", path="blobs"
    )
    return manager.sync_down(cli.TableSyncData(local_path, blob_store, md5="0" * 32), link_build=True)


@pytest.fixture
def stale_and_downloaded(tmp_path: Path) -> tuple[Path, Path]:
    local_path = tmp_path / "table.parquet"
    local_path.write_text("old")
    downloaded = tmp_path / "downloaded.parquet"
    downloaded.write_text("new")
    return local_path, downloaded


def test_sync_down_never_removes_the_existing_file(
    stale_and_downloaded: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
):
    local_path, downloaded = stale_and_downloaded
    existed_at_link_time: list[bool] = []
    real_link = link.link

    def spy_link(src, dest):
        existed_at_link_time.append(Path(dest).exists())
        return real_link(src, dest)

    monkeypatch.setattr(link, "link", spy_link)

    assert _sync_down(local_path, downloaded, monkeypatch)
    assert existed_at_link_time == [True]
    assert local_path.read_text() == "new"


def test_sync_down_reports_failure_when_no_link_can_be_made(
    stale_and_downloaded: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(link, "link", lambda src, dest: "")

    assert not _sync_down(*stale_and_downloaded, monkeypatch)
