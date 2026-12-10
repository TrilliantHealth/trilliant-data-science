import pytest

from thds.core import git
from thds.tabularasa import git_util


def test_blob_contents_raises_when_the_file_is_absent_at_the_ref():
    with pytest.raises(git_util.MissingBlobError, match="to compare against"):
        git_util.blob_contents(git.get_repo_root() / "no-such-file-at-any-ref.yaml", "HEAD")
