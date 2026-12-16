"""Uses local git repo info to construct a more informative CalVer version string.

This time format was chosen to be CalVer-esque but to drop time
fractions smaller than minutes since they're exceeding rarely
semantically meaningful, and the git commit hash will in 99.999%
of cases be a great disambiguator for cases where multiple
versions happen to be generated within the same minute by
different users.

We use only dots as separators to be compatible with both Container Registry
formats and PEP440.
"""

import os
import re
from functools import lru_cache

from . import git

SHORT_HASH = 7


def uncached(*, strict: bool = False) -> str:
    """This is the 'proper', deterministic CalGitVer - unlike the nondeterministic
    meta.make_calgitver when the repo is dirty. It does allow for the possibility of
    override via environment variable, which is intended to support nonlocal runtime
    environments.

    Suitable for use any time you may be wanting to get this in a context where you're
    not sure that the git repo is present, but you expect the environment variable has
    been set if it isn't.

    In other words, prefer calling this one instead of meta.make_calgitver if you are
    trying to use this for production use cases, especially if in a Docker image or Spark
    cluster.

    With `strict`, the environment variable is ignored and an untracked file that the
    repository's `.gitignore` files do not exclude makes the version dirty (see `git.is_clean`).
    """
    env_var = os.getenv("CALGITVER")
    if env_var and not strict:
        return env_var

    commit_datetime, commit_hash = git.get_commit_datetime_and_hash()
    return "-".join(
        filter(
            None,
            (
                commit_datetime,
                commit_hash[:SHORT_HASH],
                "" if git.is_clean(untracked=strict) else "dirty",
            ),
        )
    )


@lru_cache(maxsize=1)
def cached() -> str:
    """`uncached()`, computed once per process."""
    return uncached()


calgitver = cached


def is_clean(cgv: str) -> bool:
    return bool(cgv and not cgv.endswith("-dirty"))


def clean_calgitver(*, strict: bool = False) -> str:
    """Only allow CalGitVer computed from a clean repository.

    Particularly useful for strict production environments.

    With `strict`, read Git on every call, ignoring the `CALGITVER` environment variable and
    the cache, and count an untracked file that the repository's `.gitignore` files do not
    exclude as dirty, even if a personal exclusion hides it. Use it for a cache key that must
    cover files a program finds by listing a directory. A change to a tracked file marked
    `skip-worktree` or `assume-unchanged` still goes unseen.
    """
    cgv = uncached(strict=True) if strict else calgitver()
    if not is_clean(cgv):
        raise ValueError(f"CalGitVer {cgv} was computed from a dirty repository!")
    return cgv


CALGITVER_EXTRACT_RE = re.compile(
    r"""
    (?P<year>\d{4})
    (?P<month>\d{2})
    (?P<day>\d{2})
    \.
    (?P<hour>\d{2})
    (?P<minute>\d{2})
    -
    (?P<git_commit>[a-f0-9]{7})
    (?P<dirty>(-dirty$)|$)
    """,
    re.X,
)


def parse_calgitver(maybe_calgitver: str):
    return CALGITVER_EXTRACT_RE.match(maybe_calgitver)
