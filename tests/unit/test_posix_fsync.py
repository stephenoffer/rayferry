"""--dst-opt fsync=false on a local or network disk: no waiting for the disk."""

import os
from pathlib import Path
from typing import Any

import google_crc32c
import pytest

import rayferry
from rayferry.backends.posixfs import Posix
from rayferry.meta import FileMeta, Spec


def writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *options: tuple[str, str]) -> int:
    """How many fsyncs one file, a file in two parts and the flush after them cost."""
    synced: list[int] = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real(fd))[1])
    disk = Posix(Spec(str(tmp_path), options))
    disk.mkdir("")
    data = os.urandom(4096)
    disk.write("one", data, {}, FileMeta("one", len(data)), False, google_crc32c.value(data))
    meta, crc = FileMeta("two", 2 * len(data)), google_crc32c.value(data)
    upload = disk.mpu_start("two", {}, meta, True)
    parts = [(n, disk.mpu_part("two", upload, n, (n - 1) * len(data), data, crc), len(data), crc)
             for n in (1, 2)]
    disk.mpu_complete("two", upload, parts, {}, meta, google_crc32c.value(data * 2), False)
    disk.flush()
    assert (tmp_path / "one").read_bytes() == data and (tmp_path / "two").read_bytes() == data * 2
    return len(synced)


def test_without_fsync_nothing_waits_for_the_disk(tmp_path: Path,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    assert writes(tmp_path / "a", monkeypatch) > 0
    assert writes(tmp_path / "b", monkeypatch, ("fsync", "false")) == 0


def test_fsync_takes_true_or_false(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="true or false"):
        Posix(Spec(str(tmp_path), (("fsync", "sometimes"),)))


@pytest.mark.parametrize("run", [
    lambda src, dst: rayferry.transfer(src, dst, move=True, dst_options={"fsync": "false"}),
    lambda src, dst: rayferry.compact(src, dst, replace=True, dst_options={"fsync": "false"}),
])
def test_a_run_that_deletes_its_sources_refuses_fsync_false(tmp_path: Path, run: Any) -> None:
    """A move deletes each source once its unit ends, while the copy may be only in the page
    cache: a crash then lost both, and no rerun could bring it back."""
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "a").write_text("a")
    with pytest.raises(ValueError, match="a crash could lose both"):
        run(str(tmp_path / "src"), str(tmp_path / "dst"))
    assert (tmp_path / "src" / "a").read_text() == "a"
