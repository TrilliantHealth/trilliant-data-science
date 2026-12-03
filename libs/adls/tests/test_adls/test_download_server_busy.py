import typing as ty
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from azure.core.exceptions import HttpResponseError
from azure.storage.filedatalake import FileProperties

from thds.adls import azcopy, conf
from thds.adls.download import (
    _server_busy_backoff,
    async_download_or_use_verified,
    download_or_use_verified,
)

_KEY = "dims/codes.duckdb"


def _http_error(status: int) -> HttpResponseError:
    err = HttpResponseError(message=f"status {status}")
    err.status_code = status
    return err


def _fs_client(failures: ty.Iterator[HttpResponseError], attempts: list[int]) -> ty.Any:
    def download_file(**_: ty.Any) -> SimpleNamespace:
        attempts.append(1)
        if err := next(failures, None):
            raise err

        return SimpleNamespace(readinto=lambda writer: writer.write(b"dimension bytes"))

    file_client = mock.MagicMock(
        url=f"https://acct.example/dims-container/{_KEY}"
    )  # the download scope enters it
    file_client.get_file_properties.side_effect = lambda: FileProperties(name=_KEY)
    file_client.download_file.side_effect = download_file
    return SimpleNamespace(
        account_name="acct", file_system_name="dims-container", get_file_client=lambda key: file_client
    )


def _async_fs_client(failures: ty.Iterator[HttpResponseError], attempts: list[int]) -> ty.Any:
    async def readinto(writer: ty.IO[bytes]) -> None:
        writer.write(b"dimension bytes")

    async def download_file(**_: ty.Any) -> SimpleNamespace:
        attempts.append(1)
        if err := next(failures, None):
            raise err

        return SimpleNamespace(readinto=readinto)

    file_client = mock.MagicMock(url=f"https://acct.example/dims-container/{_KEY}")
    file_client.get_file_properties = mock.AsyncMock(side_effect=lambda: FileProperties(name=_KEY))
    file_client.download_file = download_file
    return SimpleNamespace(
        account_name="acct", file_system_name="dims-container", get_file_client=lambda key: file_client
    )


@pytest.fixture(autouse=True)
def _no_backoff_sdk_only() -> ty.Iterator[None]:
    with (
        conf.SERVER_BUSY_RETRIES.set_local(2),
        conf.SERVER_BUSY_BACKOFF_SECONDS.set_local(0.0),
        azcopy.download.DONT_USE_AZCOPY.set_local(True),
    ):
        yield


def test_server_busy_is_retried_until_the_download_succeeds(tmp_path: Path) -> None:
    attempts: list[int] = []
    dest = tmp_path / "codes.duckdb"

    download_or_use_verified(_fs_client(iter([_http_error(503)] * 2), attempts), _KEY, dest)

    assert len(attempts) == 3
    assert dest.read_bytes() == b"dimension bytes"


def test_server_busy_raises_once_retries_are_exhausted(tmp_path: Path) -> None:
    attempts: list[int] = []

    with pytest.raises(HttpResponseError) as exc_info:
        download_or_use_verified(
            _fs_client(iter([_http_error(503)] * 10), attempts), _KEY, tmp_path / "codes.duckdb"
        )

    assert exc_info.value.status_code == 503
    assert len(attempts) == 3


def test_server_busy_is_not_retried_by_default(tmp_path: Path) -> None:
    attempts: list[int] = []

    with conf.SERVER_BUSY_RETRIES.set_local(conf.SERVER_BUSY_RETRIES.global_value):
        with pytest.raises(HttpResponseError):
            download_or_use_verified(
                _fs_client(iter([_http_error(503)] * 10), attempts), _KEY, tmp_path / "codes.duckdb"
            )

    assert len(attempts) == 1


def test_other_http_errors_are_not_retried(tmp_path: Path) -> None:
    attempts: list[int] = []

    with pytest.raises(HttpResponseError):
        download_or_use_verified(
            _fs_client(iter([_http_error(403)]), attempts), _KEY, tmp_path / "codes.duckdb"
        )

    assert len(attempts) == 1


@pytest.mark.asyncio
async def test_async_server_busy_is_retried_until_the_download_succeeds(tmp_path: Path) -> None:
    attempts: list[int] = []
    dest = tmp_path / "codes.duckdb"

    await async_download_or_use_verified(
        _async_fs_client(iter([_http_error(503)] * 2), attempts), _KEY, dest
    )

    assert len(attempts) == 3
    assert dest.read_bytes() == b"dimension bytes"


def test_first_server_busy_retry_is_immediate_and_later_ones_back_off() -> None:
    with conf.SERVER_BUSY_RETRIES.set_local(4), conf.SERVER_BUSY_BACKOFF_SECONDS.set_local(15.0):
        delays = list(_server_busy_backoff())

    assert len(delays) == 4
    assert delays[0] == 0
    assert all(d > 0 for d in delays[1:])
