"""Renames where one step is not to be had, parts of a file that changes underneath, and what a
filesystem must not be taken at its word for."""

import errno
import os
from pathlib import Path
from typing import Any

import pytest

from rayferry.backends import posixfs
from rayferry.backends.base import SourceChanged
from rayferry.backends.posixfs import Posix
from rayferry.meta import FileMeta, Spec

Sides = tuple[Posix, Posix, Path, Path]


@pytest.fixture
def sides(tmp_path: Path) -> Sides:
    src, dst = tmp_path / "s", tmp_path / "d"
    src.mkdir()
    dst.mkdir()
    (src / "f").write_text("content")
    return Posix(Spec(str(src))), Posix(Spec(str(dst))), src, dst


def meta(posix: Posix, rel: str = "f") -> FileMeta:
    found = posix.head(rel)
    assert found is not None
    return found


def fail_across(monkeypatch: pytest.MonkeyPatch, names: tuple[str, ...], code: int) -> None:
    """These calls fail with this error between the two directories, and work inside one."""
    for name in names:
        real = getattr(os, name)

        def call(a: str, b: str, *args: Any, real: Any = real, **kw: Any) -> None:
            if os.path.dirname(a) != os.path.dirname(b):
                raise OSError(code, os.strerror(code))
            real(a, b, *args, **kw)

        monkeypatch.setattr(os, name, call)


@pytest.mark.parametrize("ns", [0, 1, -1_500_000_000, 1_700_000_000_123_456_789])
def test_a_copy_keeps_the_time_to_the_nanosecond(sides: Sides, ns: int) -> None:
    """A float has room for some 200 ns of today's date, and 1970 was taken for no date."""
    s, d, src, dst = sides
    os.utime(src / "f", ns=(ns, ns))
    kept = (src / "f").stat().st_mtime_ns  # some filesystems are coarser
    d.copy(s, "f", meta(s), False)
    d.write("g", b"content", {}, meta(s), False, None)
    assert [(dst / name).stat().st_mtime_ns for name in "fg"] == [kept, kept]
    d.write("h", b"", {}, FileMeta("h", 0), False, None)  # from a store that does not say
    assert (dst / "h").stat().st_mtime > 1e9


@pytest.mark.parametrize("no_clobber", [False, True])
def test_a_folder_in_the_way_is_an_error(sides: Sides, no_clobber: bool) -> None:
    """With --overwrite never, the file counted as one that was there already."""
    s, d, _, dst = sides
    (dst / "f").mkdir()
    for write in (lambda: d.write("f", b"x", {}, FileMeta("f", 1), no_clobber, None),
                  lambda: d.rename_from(s, "f", meta(s), no_clobber)):
        with pytest.raises(IsADirectoryError):
            write()
    assert [p.name for p in dst.iterdir()] == ["f"] and meta(s).size == 7


def test_a_filesystem_that_takes_nothing_is_an_error(
        sides: Sides, monkeypatch: pytest.MonkeyPatch) -> None:
    """It was asked again for ever."""
    real, d, dst = os.pwrite, sides[1], sides[3]
    monkeypatch.setattr(os, "pwrite", lambda fd, data, at: real(fd, data[:3], at))
    d.write("part", b"0123456789", {}, FileMeta("part", 10), False, None)
    assert (dst / "part").read_bytes() == b"0123456789"
    monkeypatch.setattr(os, "pwrite", lambda fd, data, at: 0)
    with pytest.raises(OSError, match="takes no more") as err:
        d.write("none", b"0123456789", {}, FileMeta("none", 10), False, None)
    assert d.classify(err.value).retryable and [p.name for p in dst.iterdir()] == ["part"]


def test_deletes_are_made_durable_and_a_folder_that_fails_is_tried_again(
        sides: Sides, monkeypatch: pytest.MonkeyPatch) -> None:
    s, _, src, _ = sides
    (src / "sub").mkdir()
    (src / "sub" / "g").write_text("g")
    real, synced, fails = os.fsync, list[int](), [True]

    def fsync(fd: int) -> None:
        if fails.pop() if fails else False:
            raise OSError(errno.EIO, "Input/output error")
        synced.append(os.fstat(fd).st_ino)
        real(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    assert s.delete({rel: meta(s, rel).version for rel in ("f", "sub/g")}) == {}
    with pytest.raises(OSError, match="Input/output"):
        s.flush()
    s.flush()
    assert sorted(synced) == sorted(p.stat().st_ino for p in (src, src / "sub"))
    s.flush()  # nothing is left to do
    assert len(synced) == 2
    s._dirs.add(str(src / "gone"))  # deleted since
    s.flush()
    assert not s._dirs


@pytest.mark.parametrize("no_clobber", [False, True])
def test_a_rename_into_another_filesystem_copies_instead(
        sides: Sides, monkeypatch: pytest.MonkeyPatch, no_clobber: bool) -> None:
    """The two roots share one, but a directory below either can be a mount of its own:
    everything in it failed."""
    s, d, src, dst = sides
    fail_across(monkeypatch, ("rename", "replace", "link"), errno.EXDEV)
    os.utime(src / "f", (1e9, 1e9))
    d.rename_from(s, "f", meta(s), no_clobber)
    assert (dst / "f").read_text() == "content" and (dst / "f").stat().st_mtime == 1e9
    assert list(src.iterdir()) == [] and [p.name for p in dst.iterdir()] == ["f"]


def test_a_source_replaced_during_that_copy_stays(sides: Sides,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    s, d, src, _ = sides
    before, copy = meta(s), Posix.copy

    def then_replaced(self: Posix, *args: Any) -> None:
        copy(self, *args)
        (src / "new").write_text("newer")
        (src / "new").rename(src / "f")

    fail_across(monkeypatch, ("rename", "replace", "link"), errno.EXDEV)
    monkeypatch.setattr(Posix, "copy", then_replaced)
    with pytest.raises(SourceChanged):
        d.rename_from(s, "f", before, False)
    assert (src / "f").read_text() == "newer"


@pytest.mark.parametrize("then", ["deleted", "replaced"])
def test_a_copy_does_not_land_once_its_source_is_gone_or_replaced(
        sides: Sides, monkeypatch: pytest.MonkeyPatch, then: str) -> None:
    """The file still open looked the same, so an old copy went over a newer one that a move
    had made and whose source it had deleted."""
    s, d, src, dst = sides
    before, kernel_copy = meta(s), posixfs._kernel_copy

    def meanwhile(*args: Any) -> None:
        kernel_copy(*args)
        (src / "f").unlink()
        if then == "replaced":
            (src / "f").write_text("newer")

    (dst / "f").write_text("newer")
    monkeypatch.setattr(posixfs, "_kernel_copy", meanwhile)
    with pytest.raises(SourceChanged):
        d.copy(s, "f", before, False)
    assert os.listdir(dst) == ["f"] and (dst / "f").read_text() == "newer"


def test_a_no_clobber_rename_works_without_hard_links(sides: Sides,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """Files on exFAT or many FUSE mounts could not be moved with --overwrite never."""
    s, d, src, dst = sides
    fail_across(monkeypatch, ("link",), errno.EPERM)
    d.rename_from(s, "f", meta(s), True)
    assert (dst / "f").read_text() == "content" and not (src / "f").exists()
    (src / "f").write_text("second")
    with pytest.raises(FileExistsError):
        d.rename_from(s, "f", meta(s), True)
    assert (dst / "f").read_text() == "content" and (src / "f").read_text() == "second"


def test_a_source_replaced_after_it_was_linked_stays(sides: Sides,
                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """A no-clobber rename is a link and an unlink, which took whatever had come since."""
    s, d, src, dst = sides
    link = os.link

    def then_replaced(a: str, b: str, **kw: Any) -> None:
        link(a, b, **kw)
        if b == str(dst / "f"):
            (src / "new").write_text("newer")
            (src / "new").rename(src / "f")

    before = meta(s)
    monkeypatch.setattr(os, "link", then_replaced)
    with pytest.raises(SourceChanged):
        d.rename_from(s, "f", before, True)
    assert (dst / "f").read_text() == "content" and (src / "f").read_text() == "newer"


def test_a_part_of_a_file_that_changed_meanwhile_does_not_count(
        sides: Sides, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only its start was checked, so a part could be half old and half new."""
    s, d, src, _ = sides
    before, kernel_copy = meta(s), posixfs._kernel_copy

    def then_changed(*args: Any) -> None:
        kernel_copy(*args)
        (src / "f").write_text("changed")
        os.utime(src / "f", (5e8, 5e8))

    upload = d.mpu_start("f", {}, before, False)
    monkeypatch.setattr(posixfs, "_kernel_copy", then_changed)
    with pytest.raises(SourceChanged):
        d.copy_part(s, "f", upload, 1, 0, before.size, before.version)


@pytest.mark.skipif(posixfs._LIBC is None, reason="sync_file_range is Linux's")
def test_a_part_writes_only_its_own_bytes_to_disk(sides: Sides,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    """fsync after each part waited for every other part being written into the file too, and
    a run's network sat idle while they did. The size and the whole file still are, once each."""
    _, d, _, dst = sides
    synced: list[int] = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real(fd)))
    data = [bytes([65 + i]) * 1000 for i in range(4)]
    f = FileMeta("big", 4000, mtime=1.0)
    upload = d.mpu_start("big", {}, f, False)
    parts = [(i + 1, d.mpu_part("big", upload, i + 1, 1000 * i, b, None), 1000, None)
             for i, b in enumerate(data)]
    d.mpu_complete("big", upload, parts, {}, f, None, False)
    assert (dst / "big").read_bytes() == b"".join(data)
    assert len(synced) == 2  # the size when it was made, and all of it before its name
