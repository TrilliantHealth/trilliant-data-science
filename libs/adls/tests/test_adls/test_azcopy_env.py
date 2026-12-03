from thds.adls.azcopy.system_resources import azcopy_env


def test_concurrency_is_left_to_azcopy_by_default() -> None:
    env = azcopy_env({}, num_cpus=4)
    assert "AZCOPY_CONCURRENCY_VALUE" not in env
    assert "AZCOPY_CONCURRENCY" not in env


def test_the_name_azcopy_reads_is_passed_through() -> None:
    assert azcopy_env({"AZCOPY_CONCURRENCY_VALUE": "4"}, num_cpus=4)["AZCOPY_CONCURRENCY_VALUE"] == "4"


def test_the_old_name_is_passed_as_the_one_azcopy_reads() -> None:
    assert azcopy_env({"AZCOPY_CONCURRENCY": "8"}, num_cpus=4)["AZCOPY_CONCURRENCY_VALUE"] == "8"


def test_the_name_azcopy_reads_wins_over_the_old_one() -> None:
    env = azcopy_env({"AZCOPY_CONCURRENCY": "8", "AZCOPY_CONCURRENCY_VALUE": "4"}, num_cpus=4)
    assert env["AZCOPY_CONCURRENCY_VALUE"] == "4"


def test_buffer_is_sized_from_cpus_unless_set() -> None:
    assert azcopy_env({}, num_cpus=4)["AZCOPY_BUFFER_GB"] == str(4 * 4 * 0.15)
    assert azcopy_env({"AZCOPY_BUFFER_GB": "0.5"}, num_cpus=4)["AZCOPY_BUFFER_GB"] == "0.5"
