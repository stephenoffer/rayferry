"""keep_mtime: a file's time in an object's mtime metadata, as rclone keeps it."""

from rayferry.backends.base import kept_ns, mtime_text
from rayferry.meta import FileMeta


def test_kept_times_read_as_rclone_writes_them() -> None:
    assert kept_ns({"meta:mtime": "1600000000.123456789"}) == 1_600_000_000_123_456_789
    assert kept_ns({"meta:mtime": "1600000000"}) == 1_600_000_000 * 10**9
    assert kept_ns({"meta:mtime": "1600000000.5"}) == 1_600_000_000_500_000_000
    assert kept_ns([("meta:mtime", "1600000000.25")]) == 1_600_000_000_250_000_000
    assert kept_ns({"meta:mtime": "yesterday"}) is None
    assert kept_ns({"meta:mtime": "-5"}) is None and kept_ns({}) is None


def test_a_files_time_is_written_to_the_nanosecond() -> None:
    meta = FileMeta("a", 1, mtime=1600000000.1234567, mtime_ns=1_600_000_000_123_456_789)
    assert mtime_text(meta) == "1600000000.123456789"
    assert kept_ns({"meta:mtime": mtime_text(meta)}) == meta.mtime_ns
    assert mtime_text(FileMeta("b", 1, mtime=1600000000.5)) == "1600000000.500000000"
