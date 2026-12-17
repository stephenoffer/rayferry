"""Nothing is deleted, overwritten or skipped without evidence: the ways a sync, a move or a
dry run could lose data, on one machine's Ray."""

import os
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from rayferry import TransferError, transfer
from rayferry.backends.posixfs import Posix
from rayferry.meta import FileMeta, Spec
from rayferry.plan import Plan
from rayferry.state import State, hold


def tree(root: Path) -> dict[str, bytes]:
    """Every path under root and its content; a special file or a link by its kind."""
    out = {}
    for path in sorted(root.rglob("*")):
        rel = str(path.relative_to(root))
        if path.is_symlink():
            out[rel] = b"link:" + os.readlink(path).encode()
        elif path.is_dir():
            out[rel] = b"dir"
        else:
            out[rel] = path.read_bytes() if path.is_file() else b"special"
    return out


@pytest.fixture
def dirs(tmp_path: Path) -> tuple[Path, Path]:
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    return src, dst


def run(src: Path, dst: Path, **kw: Any) -> dict[str, Any]:
    return transfer(str(src), str(dst), state_dir=str(src.parent / "state"), **kw)


def test_sync_from_an_empty_source_deletes_nothing(dirs: tuple[Path, Path]) -> None:
    """Our own marker file was counted as a source file, so an empty source emptied the
    destination."""
    src, dst = dirs
    (dst / "precious").write_text("x")
    (src / "folder").mkdir()
    summary = run(src, dst, mirror=True)
    assert tree(dst) == {"precious": b"x"}
    assert summary["failed"] == 1 and summary["removed"] == 0 and summary["listed"] == 0


def test_sync_whose_filters_select_nothing_deletes_nothing(dirs: tuple[Path, Path]) -> None:
    src, dst = dirs
    (src / "a.txt").write_text("a")
    (dst / "old.csv").write_text("x")
    assert run(src, dst, mirror=True, include=["*.csv"])["failed"] == 1
    assert tree(dst) == {"old.csv": b"x"}


def test_sync_into_a_parent_of_the_source_is_refused(tmp_path: Path) -> None:
    """Seen from the parent, the source's own files are ones the source lacks."""
    (tmp_path / "r" / "child").mkdir(parents=True)
    (tmp_path / "r" / "child" / "a").write_text("a")
    (tmp_path / "r" / "other").write_text("o")
    before = tree(tmp_path / "r")
    with pytest.raises(ValueError, match="inside"):
        run(tmp_path / "r" / "child", tmp_path / "r", mirror=True)
    assert tree(tmp_path / "r") == before


def test_one_place_spelled_two_ways_is_refused(dirs: tuple[Path, Path]) -> None:
    src, _ = dirs
    (src / "a").write_text("a")
    os.symlink(src, src.parent / "alias")
    for other in (f"file://{src}", str(src.parent / "alias")):
        with pytest.raises(ValueError, match="same"):
            transfer(str(src), other, move=True, overwrite="always")
    assert tree(src) == {"a": b"a"}


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read and write anything")
def test_sync_keeps_what_the_source_has_but_cannot_copy(dirs: tuple[Path, Path]) -> None:
    """A FIFO, an unreadable folder or a skipped link at the source is there: it is no reason
    to delete the file of that name at the destination."""
    src, dst = dirs
    (src / "ok").write_text("ok")
    os.mkfifo(src / "pipe")
    os.symlink(src / "ok", src / "link")
    os.symlink(src, src / "loop")
    (src / "private").mkdir()
    (src / "private" / "a").write_text("a")
    for rel in ("pipe", "link", "loop/x", "private/a", "private/b", "gone"):
        (dst / rel).parent.mkdir(exist_ok=True)
        (dst / rel).write_text("backup")
    (src / "private").chmod(0)
    try:
        summary = run(src, dst, mirror=True, symlinks="skip")
    finally:
        (src / "private").chmod(0o755)
    assert summary["removed"] == 1 and not (dst / "gone").exists()
    assert summary["status"] == "partial"  # what is in the unreadable folder was not copied
    assert {"pipe", "link", "loop/x", "private/a", "private/b", "ok"} <= set(tree(dst))


def test_names_that_are_not_utf8_are_reported_and_left(dirs: tuple[Path, Path]) -> None:
    src, dst = dirs
    (src / "ok").write_text("ok")
    (dst / "gone").write_text("x")
    try:
        (src / os.fsdecode(b"caf\xe9")).write_text("x")
        (dst / os.fsdecode(b"old\xe9")).write_text("x")
    except OSError:
        pytest.skip("this filesystem takes only UTF-8 names")
    summary = run(src, dst, mirror=True)
    assert set(tree(dst)) == {"ok", os.fsdecode(b"old\xe9")}
    assert (summary["special"], summary["removed"], summary["failed"]) == (2, 1, 0)
    assert summary["status"] == "partial"
    reported = pq.read_table(src.parent / "state" / "failures.parquet").to_pylist()
    assert {row["rel"] for row in reported} == {"caf\\xe9", "old\\xe9"}


def test_a_dry_run_writes_nothing(dirs: tuple[Path, Path]) -> None:
    """Not at either end, not a new destination, and nothing in the state directory, where an
    earlier run's failures and open uploads are, but the list of what a sync would delete."""
    src, dst = dirs
    state = src.parent / "state"
    (src / "a").write_text("a")
    (src / "pipe").parent.mkdir(exist_ok=True)
    os.mkfifo(src / "pipe")
    (dst / "extra").write_text("x")
    assert run(src, dst)["special"] == 1  # leaves failures.parquet
    (src / "b").write_text("b")
    before = {p: (tree(p), p.stat().st_mtime_ns) for p in (src, dst, state)}
    for kw in ({}, {"abort_incomplete": True}, {"mirror": True}):
        summary = run(src, dst, dry_run=True, **kw)
        assert summary["files_planned"] == 1
        assert summary["removed"] == (1 if "mirror" in kw else 0)
        if "mirror" in kw:
            assert (state / "removed.parquet").exists()
            (state / "removed.parquet").unlink()
            os.utime(state, ns=(before[state][1], before[state][1]))
        assert {p: (tree(p), p.stat().st_mtime_ns) for p in before} == before
    new = src.parent / "new" / "er"
    assert transfer(str(src), str(new), dry_run=True, move=True)["files_planned"] == 2
    assert not new.parent.exists()


def test_a_dry_run_keeps_an_interrupted_runs_uploads(dirs: tuple[Path, Path]) -> None:
    """It forgot them, or with --abort-incomplete aborted them, and their parts were lost."""
    src, dst = dirs
    (src / "big").write_bytes(b"x")
    state = State(Spec(str(src.parent / "state")), str(src), str(dst), {})
    upload = Posix(Spec(str(dst))).mpu_start("big", {}, FileMeta("big", 1), False)
    state.upload_opened("big", upload, 1, "another version", ())
    state.flush(100.0)
    before = tree(dst), tree(src.parent / "state")
    for abort in (False, True):
        assert run(src, dst, dry_run=True, abort_incomplete=abort)["files_planned"] == 1
        assert (tree(dst), tree(src.parent / "state")) == before


def test_a_move_keeps_the_content_behind_a_link(dirs: tuple[Path, Path]) -> None:
    """Renaming moved the link itself: a relative one then pointed nowhere."""
    src, dst = dirs
    (src.parent / "outside").write_text("out")
    (src / "data").write_text("in")
    os.symlink("../outside", src / "to-outside")
    os.symlink("data", src / "to-data")
    summary = run(src, dst, move=True)
    assert (dst / "to-outside").read_text() == "out" and not (dst / "to-outside").is_symlink()
    assert (dst / "data").read_text() == "in"
    assert (src.parent / "outside").read_text() == "out"  # only the link went
    assert tree(src) == {"to-data": b"link:data"}  # its target moved: left, and reported
    assert summary["special"] == 1 and summary["failed"] == 0


def test_the_state_directory_is_neither_copied_nor_deleted(tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    (src / "a").write_text("a")
    for state in (src / "state", dst / "state"):
        summary = transfer(str(src), str(dst), mirror=True, state_dir=str(state))
        assert summary["failed"] == 0 and summary["removed"] == 0
        assert (state / "summary.json").exists()
        assert not (dst / "state").exists() or state.parent == dst


def test_a_single_file_obeys_the_filters(dirs: tuple[Path, Path]) -> None:
    src, dst = dirs
    (src / "a.log").write_text("a")
    for kw in ({"exclude": ["*.log"]}, {"include": ["*.txt"]}, {"files_from": ["b.log"]}):
        assert run(src / "a.log", dst, move=True, **kw)["files"] == 0
    assert (src / "a.log").exists() and not tree(dst)


def test_a_move_keeps_a_source_replaced_after_its_copy(dirs: tuple[Path, Path],
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Deletes went by name alone, so the new file was deleted, and it was nowhere else."""
    src, dst = dirs
    for rel in ("a", "b", "c"):
        (src / rel).write_text(rel)
    flush = Plan.flush_deletes

    def replace_first(self: Plan, batch: int, final: bool) -> None:
        if final and self.deletes and not (src / "new").exists():
            (src / "new").write_text("B2")
            os.rename(src / "new", src / "b")
            (src / "new").write_text("only here to run this once")
        flush(self, batch, final)

    monkeypatch.setattr(Plan, "flush_deletes", replace_first)
    # local:// goes through fsspec: a second kind of store, so that this is not a rename
    summary = transfer(str(src), f"local://{dst}", move=True, state_dir=str(src.parent / "state"))
    assert tree(dst) == {"a": b"a", "b": b"b", "c": b"c"}
    assert tree(src) == {"b": b"B2", "new": b"only here to run this once"}
    assert summary["deleted"] == 2 and summary["failed"] == 1
    assert "it has changed" in summary["first_problems"][0]


def test_overwrite_always_replaces_a_file_written_a_moment_ago(dirs: tuple[Path, Path]) -> None:
    src, dst = dirs
    (src / "a").write_text("right")
    (dst / "a").write_text("wrong")
    for _ in range(2):  # and again after a finished run
        assert run(src, dst, overwrite="always")["files"] == 1
        assert (dst / "a").read_text() == "right"
        (dst / "a").write_text("wrong")


def test_two_runs_cannot_share_a_state_directory(dirs: tuple[Path, Path]) -> None:
    src, dst = dirs
    (src / "a").write_text("a")
    lock = hold(Spec(str(src.parent / "state")))
    assert lock is not None
    with pytest.raises(TransferError, match="another run"):
        run(src, dst)
    assert run(src, dst, dry_run=True)["files_planned"] == 1  # it only reads
    lock.close()
    assert run(src, dst)["files"] == 1 and run(src, dst)["same"] == 1


def test_a_move_stopped_before_its_deletes_finishes_them(dirs: tuple[Path, Path],
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    """A rerun found the copies in place, called the files the same and left every source."""
    src, dst = dirs
    for rel in ("a", "b", "c", "d"):
        (src / rel).write_text(rel)

    def move() -> dict[str, Any]:
        return transfer(str(src), f"local://{dst}", move=True,
                        state_dir=str(src.parent / "state"))

    def stop(self: Plan, batch: int, final: bool) -> None:
        if final and len(self.deletes) == 4:
            raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(Plan, "flush_deletes", stop)
        with pytest.raises(TransferError, match="interrupted"):
            move()
    assert len(tree(src)) == len(tree(dst)) == 4
    (src / "b").write_text("B2 ")  # changed since: copied again, and then deleted
    (dst / "c").unlink()  # its copy is gone: likewise
    (src / "new").write_text("new")
    summary = move()
    assert tree(src) == {} and summary["deleted"] == 5 and summary["failed"] == 0
    assert tree(dst) == {"a": b"a", "b": b"B2 ", "c": b"c", "d": b"d", "new": b"new"}
