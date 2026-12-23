"""keep_mtime: a file's time in an object's mtime metadata, as rclone keeps it."""

from types import SimpleNamespace
from typing import Any, cast

from rayferry.backends.base import kept_ns, mtime_text
from rayferry.meta import FileMeta
from rayferry.worker import _with_time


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


def test_gcs_and_azure_keep_rfc3339_as_rclone_writes_it_there() -> None:
    """rclone writes mtime as RFC 3339 on Google Cloud Storage and Azure, and on GCS also
    goog-reserved-file-mtime: objects it wrote there are read, and those written here it reads."""
    ns = 1_600_000_000_123_456_789
    assert mtime_text(FileMeta("a", 1, mtime_ns=ns), rfc3339=True) == (
        "2020-09-13T12:26:40.123456789Z")
    assert kept_ns({"meta:mtime": "2020-09-13T12:26:40.123456789Z"}) == ns
    assert kept_ns({"meta:mtime": "2020-09-13T14:26:40.5+02:00"}) == 1_600_000_000_500_000_000
    assert kept_ns({"meta:mtime": "2020-09-13T12:26:40Z"}) == 1_600_000_000 * 10**9
    assert kept_ns({"meta:goog-reserved-file-mtime": "1600000000"}) == 1_600_000_000 * 10**9
    assert kept_ns({"meta:mtime": "2020-09-13"}) is None


def test_a_copy_between_stores_keeps_the_time_in_the_destinations_form() -> None:
    """S3 to GCS left S3's form on GCS, where rclone reads RFC 3339; and a source without a kept
    time gives its own."""
    f = FileMeta("a", 1, mtime=1700000000.0)

    def to(rfc3339: bool) -> Any:
        return cast(Any, SimpleNamespace(keep=True, dst=SimpleNamespace(
            caps=SimpleNamespace(dirs=False), mtime_rfc3339=rfc3339)))

    attrs, _ = _with_time(f, {"meta:mtime": "1600000000.123456789", "content_type": "x"}, to(True))
    assert attrs == {"meta:mtime": "2020-09-13T12:26:40.123456789Z", "content_type": "x"}
    attrs, _ = _with_time(f, {"meta:mtime": "2020-09-13T12:26:40.123456789Z"}, to(False))
    assert attrs["meta:mtime"] == "1600000000.123456789"
    assert _with_time(f, {}, to(False))[0]["meta:mtime"] == "1700000000.000000000"
