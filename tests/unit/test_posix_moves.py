"""Renames where one step is not to be had, and parts of a file that changes underneath."""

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
