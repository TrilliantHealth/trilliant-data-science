import subprocess
from pathlib import Path

import pytest

from thds.core import calgitver

from .test_meta import envvars


def test_calgitver():
    """This is not an exhaustive test by any means. It's just a sanity check for some fairly simple code."""
    cgv = calgitver.uncached()
    print(cgv)
    chd = cgv.split("-")
    if len(chd) == 3:
        cal, git_hash, git_is_dirty = chd
        assert git_is_dirty == "dirty"
    else:
        cal, git_hash = chd
    assert len(git_hash) == 7  # std short hash length
    assert len(cal) == 13
    yyyymmdd, hhmm = cal.split(".")
    assert len(yyyymmdd) == 8
    assert len(hhmm) == 4
    yyyymmdd.startswith("20")  # this is gonna break someday :(
    assert hhmm[0] in ("0", "1", "2")


def test_parse_calgitver():
    gd = calgitver.parse_calgitver("20021130.0804-34afb29-dirty").groupdict()
    assert gd == dict(
        year="2002",
        month="11",
        day="30",
        hour="08",
        minute="04",
        git_commit="34afb29",
        dirty="-dirty",
    )

    n = calgitver.parse_calgitver("20021130.0804-34afb29")
    assert n.group("dirty") == ""


def test_calgitver_respects_envvar():
    # first, set a temporary environment variable
    with envvars(CALGITVER="20240101.0000-abcdef1"):
        assert calgitver.uncached() == "20240101.0000-abcdef1"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


@pytest.fixture
def clean_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A one-commit Git repository with a `.gitignore`, as the current directory."""
    _git(tmp_path, "init", "-q")
    (tmp_path / ".gitignore").write_text("*.ignored\n")
    (tmp_path / "a.txt").write_text("a")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "init")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CALGITVER", raising=False)
    return tmp_path


def test_strict_clean_calgitver_names_head(clean_repo: Path) -> None:
    (clean_repo / "scratch.ignored").write_text("ignored")
    short_hash = _git(clean_repo, "rev-parse", f"--short={calgitver.SHORT_HASH}", "HEAD")
    assert calgitver.clean_calgitver(strict=True).endswith(f"-{short_hash}")


def test_strict_clean_calgitver_rejects_an_untracked_file(clean_repo: Path) -> None:
    (clean_repo / "b.txt").write_text("b")
    assert calgitver.uncached().endswith(
        _git(clean_repo, "rev-parse", f"--short={calgitver.SHORT_HASH}", "HEAD")
    )
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)


def test_strict_clean_calgitver_rejects_an_untracked_file_git_status_would_hide(
    clean_repo: Path,
) -> None:
    _git(clean_repo, "config", "status.showUntrackedFiles", "no")
    (clean_repo / "b.txt").write_text("b")
    assert _git(clean_repo, "status", "--porcelain") == ""
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)


def test_strict_clean_calgitver_rejects_an_untracked_file_a_personal_exclusion_hides(
    clean_repo: Path,
) -> None:
    (clean_repo / "sub").mkdir()
    (clean_repo / "sub" / "b.txt").write_text("b")
    (clean_repo / ".git" / "info").mkdir(exist_ok=True)
    (clean_repo / ".git" / "info" / "exclude").write_text("sub/b.txt\n")
    assert _git(clean_repo, "status", "--porcelain") == ""
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)


def test_strict_clean_calgitver_finds_an_untracked_file_from_a_subdirectory(
    clean_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (clean_repo / "sub").mkdir()
    (clean_repo / "sub" / "c.ignored").write_text("ignored")
    monkeypatch.chdir(clean_repo / "sub")
    assert calgitver.clean_calgitver(strict=True)
    (clean_repo / "b.txt").write_text("b")
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)


def test_strict_clean_calgitver_rejects_an_untracked_file_in_a_submodule(
    clean_repo: Path, tmp_path_factory
) -> None:
    child = tmp_path_factory.mktemp("child")
    _git(child, "init", "-q")
    (child / "c.txt").write_text("c")
    _git(child, "add", ".")
    _git(child, "commit", "-q", "-m", "init")
    _git(clean_repo, "-c", "protocol.file.allow=always", "submodule", "-q", "add", str(child), "child")
    _git(clean_repo, "commit", "-q", "-m", "add submodule")
    assert calgitver.clean_calgitver(strict=True)
    (clean_repo / "child" / "new.txt").write_text("new")
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)


def test_strict_clean_calgitver_ignores_the_environment_variable(
    clean_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CALGITVER", "20021130.0804-34afb29")
    assert calgitver.uncached() == "20021130.0804-34afb29"
    assert not calgitver.clean_calgitver(strict=True).endswith("-34afb29")
    (clean_repo / "a.txt").write_text("changed")
    with pytest.raises(ValueError, match="dirty"):
        calgitver.clean_calgitver(strict=True)
