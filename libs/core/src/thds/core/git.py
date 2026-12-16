# some basic git utilities.
#
# All of these will error if git is not available, or if the repo is not present.  The
# caller is expected to catch subprocess.CalledProcessError as well as FileNotFoundError.
import os
import subprocess as sp
import typing as ty
from pathlib import Path

from . import log
from .lazy import lazy

LOGGER = log.getLogger(__name__)
CALGITVER_NO_SECONDS_FORMAT = "%Y%m%d.%H%M"


NO_GIT = (sp.CalledProcessError, FileNotFoundError)
# FileNotFoundError can happen if git is not installed at all.


def _simple_run(s_or_l_cmd: ty.Union[str, ty.List[str]], env=None, cwd=None) -> str:
    kwargs = dict(text=True, shell=True, env=env, cwd=cwd)
    if isinstance(s_or_l_cmd, list):
        kwargs["shell"] = False
    return sp.check_output(s_or_l_cmd, **kwargs).rstrip("\n")


def get_repo_name() -> str:
    return _simple_run("git remote get-url origin").split("/")[-1].rstrip().split(".")[0]


def get_commit_hash() -> str:
    LOGGER.debug("`get_commit` reading from Git repo.")
    return _simple_run("git rev-parse --verify HEAD")


def is_clean(*, untracked: bool = False) -> bool:
    """Whether the working tree has no staged or unstaged changes since the last commit.

    With `untracked`, an untracked file that the repository's `.gitignore` files do not exclude also makes
    the tree dirty. Personal exclusions, in `.git/info/exclude` or a global `core.excludesFile`, do not hide
    it. A submodule with changes or untracked files also makes the tree dirty; inside it, the submodule's own
    rules, personal exclusions included, decide what counts. Neither mode sees a change to a tracked file
    marked `skip-worktree` or `assume-unchanged`.
    """
    LOGGER.debug("`is_clean` reading from Git repo.")
    if untracked:
        # `ls-files` applies only `.gitignore` files because `--exclude-standard` is not given, and `:/`
        # lists from the repository root. Both commands print nothing for a clean tree.
        return "" == _simple_run(
            ["git", "status", "--porcelain", "--untracked-files=no", "--ignore-submodules=none"]
        ) and "" == _simple_run(
            ["git", "ls-files", "--others", "--exclude-per-directory=.gitignore", "--", ":/"]
        )
    # command will show changes (staged and unstaged) in the working tree since the last commit.
    # if there are none (i.e the repo is clean), an empty string will be printed
    # https://git-scm.com/docs/git-diff#Documentation/git-diff.txt-Variouswaystocheckyourworkingtree
    return "" == _simple_run("git diff HEAD")


def get_branch() -> str:
    LOGGER.debug("`get_branch` reading from Git repo.")
    return _simple_run("git branch --show-current")


def get_commit_datetime_and_hash(
    *file_patterns: str,
    cwd: ty.Optional[str] = None,
    date_format: str = CALGITVER_NO_SECONDS_FORMAT,
) -> ty.Tuple[str, str]:
    """Useful for making a CalGitVer from a file or set of matching files.

    If no file patterns were provided, it will return the commit datetime and hash of the
    most recent commit.
    """
    assert " " not in date_format, "date_format cannot contain spaces"
    dt, hash = (
        _simple_run(
            # the space between %cd and %h allows us to split on it
            f"git log -n 1 --date=format-local:{date_format} --format=format:'%cd %H' -- "
            + " ".join(file_patterns),
            env=dict(os.environ, TZ="UTC0"),
            cwd=cwd,
        )
        .strip("'")
        .split(" ")
    )
    return dt, hash


def get_merge_base(branch1: str = "", branch2: str = "main") -> str:
    return _simple_run(f"git merge-base {branch1 or get_branch()} {branch2}")


def get_commit_datetime_str(commit_hash: str, date_format: str = CALGITVER_NO_SECONDS_FORMAT) -> str:
    return _simple_run(
        f"git log -n 1 --date=format-local:{date_format} --format=format:'%cd' {commit_hash}",
        env=dict(os.environ, TZ="UTC0"),
    )


@lazy
def get_repo_root() -> Path:
    return Path(_simple_run(["git", "rev-parse", "--show-toplevel"]))
