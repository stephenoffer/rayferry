"""End to end on one machine's Ray: POSIX to POSIX with awkward inputs, resume and move."""

import gzip
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
import ray

import rayferry
from rayferry import TransferError, check, delete, hashes, transfer
from rayferry.backends.base import MiB
from rayferry.model import Model
from rayferry.packer import LIMITS


def digest(root: Path) -> dict[str, str]:
    """Regular files under root (file symlinks followed, directory symlinks not)."""
    out = {}
    for dirpath, _, names in os.walk(root):
        for name in names:
            path = Path(dirpath, name)
            if path.is_file():
                out[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return out


@pytest.fixture(scope="module")
def source(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("src")
    rng = random.Random(7)
    (root / "a.txt").write_text("hello\n")
    (root / "empty").write_bytes(b"")
    deep = root.joinpath(*[f"d{i}" for i in range(30)])
    deep.mkdir(parents=True)
    (deep / "leaf").write_bytes(b"x" * 1000)
    (root / "uni").mkdir()
    (root / "uni" / "héllo wörld ✓ 文件.bin").write_bytes(rng.randbytes(5000))
    (root / "many").mkdir()
    for i in range(1500):
        (root / "many" / f"f{i:05d}").write_bytes(rng.randbytes(rng.randrange(1, 9000)))
    (root / "mid.bin").write_bytes(rng.randbytes(20 * MiB))
    (root / "big.bin").write_bytes(os.urandom(300 * MiB))  # multipart-sized; too big for rng
    with open(root / "sparse.img", "wb") as f:
        f.truncate(64 * MiB)
        f.seek(32 * MiB)
        f.write(rng.randbytes(MiB))
    os.symlink(root / "a.txt", root / "link-to-a")
    os.symlink(root, root / "loop")  # a directory link back to the root: not followed
    os.mkfifo(root / "fifo")  # never opened, reported as skipped
    return root


@pytest.mark.parametrize("server_side", ["auto", "never"])
def test_copy_then_resync(source: Path, tmp_path: Path, server_side: str) -> None:
    dst = tmp_path / "dst"
    summary = transfer(str(source), str(dst), server_side=server_side, verify="checksum",
                       state_dir=str(tmp_path / "state"))
    assert summary["failed"] == 0, summary
    assert summary["special"] == 2  # the FIFO and the directory link
    assert summary["status"] == "complete"  # neither holds any data
    assert digest(dst) == digest(source)
    assert not (dst / "fifo").exists() and not (dst / "loop").exists()
    # holes stay holes: skipped zero blocks when streamed, SEEK_DATA extents in kernel copies
    assert os.stat(dst / "sparse.img").st_blocks * 512 < 16 * MiB
    again = transfer(str(source), str(dst), state_dir=str(tmp_path / "state"))
    assert again["files"] == 0 and again["same"] == summary["files"]


def test_single_file(source: Path, tmp_path: Path) -> None:
    dst = tmp_path / "one"
    summary = transfer(str(source / "mid.bin"), str(dst))
    assert summary["files"] == 1
    assert (dst / "mid.bin").read_bytes() == (source / "mid.bin").read_bytes()


def test_speeds_learned_are_reused_from_state_in_a_store(
        source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """profile.json was only looked for on local disk, so with state in a store every run
    started from the built-in estimates."""
    loaded: list[Any] = []
    load = Model.load_json

    def spy(self: Model, data: Any) -> None:
        loaded.append(data)
        load(self, data)

    monkeypatch.setattr(Model, "load_json", spy)
    where = f"memory://state-{tmp_path.name}"
    transfer(str(source / "mid.bin"), str(tmp_path / "one"), state_dir=where)
    assert not loaded
    transfer(str(source / "mid.bin"), str(tmp_path / "two"), state_dir=where)
    assert len(loaded) == 1 and loaded[0]


def test_overwrite_never_keeps_existing(source: Path, tmp_path: Path) -> None:
    dst = tmp_path / "keep"
    dst.mkdir()
    (dst / "a.txt").write_text("mine")
    transfer(str(source), str(dst), overwrite="never", include=["a.txt", "empty"])
    assert (dst / "a.txt").read_text() == "mine"
    assert (dst / "empty").exists()


def test_if_size_differs_leaves_a_file_of_the_same_size(tmp_path: Path) -> None:
    """A file rewritten in place at its size, and newer: if-size-differs leaves it, as aws and
    rclone --size-only do, and the default copies it."""
    src, dst = tmp_path / "ssrc", tmp_path / "sdst"
    src.mkdir()
    (src / "same").write_text("old!")
    (src / "grown").write_text("old")
    transfer(str(src), str(dst))
    (src / "same").write_text("new!")
    (src / "grown").write_text("newer")
    later = time.time() + 60
    for name in ("same", "grown"):
        os.utime(src / name, (later, later))
    s = transfer(str(src), str(dst), overwrite="if-size-differs")
    assert (s["files"], (dst / "same").read_text(), (dst / "grown").read_text()) == (
        1, "old!", "newer")
    transfer(str(src), str(dst))
    assert (dst / "same").read_text() == "new!"


def test_a_copy_without_fsync_is_the_same_copy(source: Path, tmp_path: Path) -> None:
    dst = tmp_path / "fast"
    s = transfer(str(source), str(dst), dst_options={"fsync": "false"}, verify="checksum")
    assert s["failed"] == 0 and s["files"] > 1500
    for rel in ("big.bin", "mid.bin", "uni/héllo wörld ✓ 文件.bin"):  # in parts, and whole
        assert (dst / rel).read_bytes() == (source / rel).read_bytes()


def test_move_deletes_only_what_was_copied(tmp_path: Path) -> None:
    src, dst = tmp_path / "msrc", tmp_path / "mdst"
    src.mkdir()
    for i in range(50):
        (src / f"f{i}").write_bytes(os.urandom(100 + i))
    expected = digest(src)
    summary = transfer(str(src), str(dst), move=True)
    assert summary["failed"] == 0
    assert digest(dst) == expected
    assert not any(p.is_file() for p in src.rglob("*"))


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="needs a second filesystem")
def test_move_across_filesystems(tmp_path: Path) -> None:
    src = Path("/dev/shm") / f"rayferry-test-{os.getpid()}"
    src.mkdir()
    for i in range(30):
        (src / f"f{i}").write_bytes(os.urandom(1000))
    expected = digest(src)
    summary = transfer(str(src), str(tmp_path / "x"), move=True)
    assert summary["deleted"] == 30
    assert digest(tmp_path / "x") == expected
    assert not list(src.iterdir())
    src.rmdir()


def test_destination_inside_source_is_left_out(tmp_path: Path) -> None:
    src = tmp_path / "s"
    src.mkdir()
    (src / "a").write_bytes(b"1")
    transfer(str(src), str(src / "backup"))
    transfer(str(src), str(src / "backup"))
    assert not (src / "backup" / "backup").exists()
    assert (src / "backup" / "a").read_bytes() == b"1"


def test_filters_from_the_command_line(source: Path, tmp_path: Path,
                                       capfd: pytest.CaptureFixture[str]) -> None:
    """--files-from, --min-size and --max-size through the CLI, as a user would type them. What
    the list names and the source has no file at is said, in a dry run too."""
    from rayferry.cli import main

    listing = tmp_path / "list.txt"
    listing.write_text("# wanted\na.txt\nmid.bin\nempty\nmany/f00001\nmany\nno/where\n")
    dst = tmp_path / "dst"
    for dry in (["--dry-run"], []):
        assert main(["copy", str(source), str(dst), "--files-from", str(listing), "--min-size",
                     "2", "--max-size", "30M", "--state-dir", str(tmp_path / "state"), "-q",
                     *dry]) == 0
        summary = json.loads(capfd.readouterr().out)
        assert summary["status"] == "complete" and summary["vanished"] == 2
        assert summary["first_problems"] == ["vanished: many: not found in the source",
                                             "vanished: no/where: not found in the source"]
    copied = set(digest(dst))
    assert "a.txt" in copied and "mid.bin" in copied
    assert copied <= {"a.txt", "mid.bin", "many/f00001"}  # f00001 is copied if 2+ bytes


def test_a_sync_of_a_list_says_what_neither_side_has(tmp_path: Path) -> None:
    """A name that only the destination has is in the list to be deleted: that is no mistake."""
    src, dst = tmp_path / "src", tmp_path / "dst"
    for path in (src / "a", dst / "old", dst / "unlisted"):
        path.parent.mkdir(exist_ok=True)
        path.write_text("x")
    for dry_run in (True, False):
        s = transfer(str(src), str(dst), mirror=True, files_from=["a", "old", "typo"],
                     dry_run=dry_run, state_dir=str(tmp_path / "state"))
        assert s["removed"] == 1 and s["first_removed"] == ["old"] and s["vanished"] == 1
        assert s["first_problems"] == ["vanished: typo: not found in the source"]
    assert set(digest(dst)) == {"a", "unlisted"}


def test_sync_deletes_only_what_the_source_lacks(tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "keep").mkdir(parents=True)
    (src / "keep" / "a").write_text("a")
    (src / "b").write_text("b")
    for rel in ("gone/x", "stale", "logs/y.log"):  # a directory only the destination has
        (dst / rel).parent.mkdir(parents=True, exist_ok=True)
        (dst / rel).write_text(rel)

    def sync(**kw: Any) -> dict[str, Any]:
        return transfer(str(src), str(dst), mirror=True, exclude=["logs/*"],
                        state_dir=str(tmp_path / f"state{len(list(tmp_path.iterdir()))}"), **kw)

    summary = sync()
    assert (summary["removed"], summary["failed"]) == (2, 0)
    assert set(digest(dst)) == {"keep/a", "b", "logs/y.log"}  # excluded: outside the mirror
    (dst / "stale2").write_text("s")
    trial = sync(dry_run=True)
    assert trial["removed"] == 1 and (dst / "stale2").exists()
    assert trial["first_removed"] == ["stale2"]  # says which, not only how many
    assert pq.read_table(f"{trial['state_dir']}/removed.parquet").to_pylist() == [
        {"rel": "stale2"}]
    refused = sync(max_delete=0)
    assert refused["failed"] == 1 and (dst / "stale2").exists()
    assert "max-delete" in str(refused["first_problems"])


@pytest.mark.parametrize("to", ["", "local://"])
def test_max_gbps_limits_what_is_written(tmp_path: Path, to: str) -> None:
    """It limited what was planned: one unit of a few large files ran as fast as it could."""
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    for i in range(4):
        (src / f"f{i}").write_bytes(os.urandom(10_000_000))
    summary = transfer(str(src), f"{to}{dst}", max_gbps=0.08, state_dir=str(tmp_path / "state"))
    assert summary["files"] == 4
    assert all((dst / f.name).read_bytes() == f.read_bytes() for f in src.iterdir())
    assert summary["seconds"] >= 4.0  # 40 MB at 10 MB/s


def test_a_short_run_reports_its_end_and_how_long_each_phase_took(tmp_path: Path) -> None:
    (tmp_path / "src").mkdir()
    (tmp_path / "dst").mkdir()
    (tmp_path / "src" / "f").write_text("x")
    (tmp_path / "dst" / "old").write_text("x")
    told: list[dict[str, Any]] = []
    s = transfer(str(tmp_path / "src"), str(tmp_path / "dst"), mirror=True, progress=told.append,
                 state_dir=str(tmp_path / "state"))
    assert (told[-1]["listing"], told[-1]["files"], told[-1]["removed"]) == (False, 1, 1)
    assert set(s["phases"]) == {"start", "list", "copy", "delete", "save"}
    assert s["phases"]["list"] <= s["phases"]["copy"] <= s["seconds"]
    assert s["phases"]["copy"] + s["phases"]["delete"] == pytest.approx(s["seconds"], abs=0.02)


def test_a_single_file_goes_into_a_folder_of_its_name(tmp_path: Path) -> None:
    (tmp_path / "f").write_text("x")
    (tmp_path / "dst" / "f").mkdir(parents=True)
    summary = transfer(str(tmp_path / "f"), str(tmp_path / "dst" / "f"),
                       state_dir=str(tmp_path / "state"))
    assert summary["files"] == 1 and (tmp_path / "dst" / "f" / "f").read_text() == "x"


@pytest.mark.parametrize("how", [KeyboardInterrupt, RuntimeError])
def test_a_run_that_ends_early_leaves_nothing_running(tmp_path: Path,
                                                      how: type[BaseException]) -> None:
    """After an error in the driver, units went on writing for as long as they took."""
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "f").write_bytes(os.urandom(100_000_000))

    def stop(p: dict[str, Any]) -> None:
        if p["t"] >= 3:
            raise how("stop")

    with pytest.raises((TransferError, RuntimeError), match=r"interrupted|stop") as stopped:
        transfer(str(tmp_path / "src"), str(tmp_path / "dst"), server_side="never",
                 max_gbps=0.04, progress=stop, state_dir=str(tmp_path / "state"))  # 20 s long
    if isinstance(stopped.value, TransferError):
        assert stopped.value.summary and stopped.value.summary["status"] == "stopped"
    deadline = time.monotonic() + 8
    while ray.available_resources().get("CPU") != ray.cluster_resources()["CPU"]:
        assert time.monotonic() < deadline
        time.sleep(0.1)


def test_folders_are_made_in_a_store_that_needs_them(tmp_path: Path) -> None:
    """Over SFTP only the files at the top were copied: the rest had no folder to go to."""
    src, dst = tmp_path / "src", tmp_path / "new" / "dst"
    for rel in ("top", "a/b/c/leaf", "a/other"):
        (src / rel).parent.mkdir(parents=True, exist_ok=True)
        (src / rel).write_text(rel)
    summary = transfer(str(src), f"local://{dst}", state_dir=str(tmp_path / "state"))
    assert summary["status"] == "complete" and digest(dst) == digest(src)
    again = transfer(str(src), f"local://{dst}", state_dir=str(tmp_path / "state"))
    assert (again["files"], again["same"]) == (0, 3)


def test_a_file_and_a_folder_of_one_name_do_not_stop_the_run(tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "a").mkdir(parents=True)
    (src / "a" / "b").write_text("b")
    (src / "c").write_text("c")
    (dst / "c").mkdir(parents=True)
    (dst / "a").write_text("a file")
    summary = transfer(str(src), str(dst), state_dir=str(tmp_path / "state"))
    assert summary["status"] == "partial"
    assert (summary["special"], summary["failed"], summary["files"]) == (1, 1, 0)
    assert (dst / "a").read_text() == "a file" and (dst / "c").is_dir()


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read anything")
def test_a_folder_that_cannot_be_read_makes_the_run_partial(tmp_path: Path) -> None:
    """Its files were left behind, and the run looked like any other."""
    (tmp_path / "src" / "closed").mkdir(parents=True)
    (tmp_path / "src" / "a").write_text("a")
    (tmp_path / "src" / "closed").chmod(0)
    try:
        summary = transfer(str(tmp_path / "src"), str(tmp_path / "dst"), manifest=True,
                           max_connections=2, state_dir=str(tmp_path / "state"))
    finally:
        (tmp_path / "src" / "closed").chmod(0o755)
    assert summary["status"] == "partial" and summary["files"] == 1 and summary["failed"] == 0
    [copied] = (tmp_path / "state").glob("copied-*.parquet")
    assert [r["rel"] for r in pq.read_table(copied).to_pylist()] == ["a"]


def test_a_dry_run_with_a_manifest_lists_what_it_would_copy(tmp_path: Path) -> None:
    """A dry run reported counts only: which files it would send, a reader had to guess."""
    src, dst, state = tmp_path / "src", tmp_path / "dst", tmp_path / "state"
    (src / "d").mkdir(parents=True)
    dst.mkdir()
    (src / "a").write_text("a")
    (src / "d" / "b").write_text("b")
    with open(src / "big", "wb") as f:  # listed apart from the small files
        f.truncate(LIMITS[-1])
    (src / "same").write_text("s")
    (dst / "same").write_text("s")  # there already, and written later
    s = transfer(str(src), str(dst), dry_run=True, manifest=True, state_dir=str(state))
    assert (s["files"], s["files_planned"]) == (0, 3)
    rows = [r for part in sorted(state.glob("planned-*.parquet"))
            for r in pq.read_table(part).to_pylist()]
    assert sorted(r["rel"] for r in rows) == ["a", "big", "d/b"]
    assert not list(state.glob("copied-*")) and sorted(p.name for p in dst.iterdir()) == ["same"]


def test_a_run_told_to_stop_still_writes_its_summary(tmp_path: Path) -> None:
    """Kubernetes and batch systems send SIGTERM. Copying stopped, but nothing said what had
    been done, and the list of failures was lost."""
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "f").write_bytes(os.urandom(100_000_000))
    (tmp_path / "src" / "g").write_bytes(b"x")
    run = subprocess.Popen(
        [sys.executable, "-m", "rayferry.cli", "copy", str(tmp_path / "src"),
         str(tmp_path / "dst"), "--server-side", "never", "--max-gbps", "0.04",
         "--state-dir", str(tmp_path / "state"), "--json-progress"],  # 20 s long
        stdout=subprocess.PIPE, text=True)
    assert run.stdout is not None
    for line in run.stdout:
        if json.loads(line)["t"] >= 3:
            break
    run.send_signal(signal.SIGTERM)
    last = json.loads(run.stdout.read().splitlines()[-1])
    assert (last["event"], last["status"]) == ("summary", "stopped")
    assert run.wait(60) != 0
    summary = json.loads((tmp_path / "state" / "summary.json").read_text())
    assert (summary["status"], summary["stopped"]) == ("stopped", "terminated")
    assert "finished" not in json.loads((tmp_path / "state" / "run.json").read_text())


@pytest.mark.parametrize("limit", [2, None])
def test_delete_removes_only_what_the_filters_select(tmp_path: Path, limit: int | None) -> None:
    """After a dry run that changes nothing, and a refusal: a limit below what it found. With a
    limit the whole listing comes first; without, files are deleted as they are listed."""
    root, outside = tmp_path / "data", tmp_path / "outside"
    for rel in ("a", "keep/b", "logs/x.log"):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(rel)
    outside.mkdir()
    (outside / "o").write_text("not under the root")
    (root / "linked").symlink_to(outside)

    def left() -> list[str]:
        return sorted(os.path.relpath(os.path.join(top, name), root)
                      for top, dirs, files in os.walk(root) for name in files + dirs
                      if not os.path.isdir(os.path.join(top, name))
                      or os.path.islink(os.path.join(top, name)))

    def remove(**kw: Any) -> dict[str, Any]:
        return delete(str(root), exclude=["logs/*"], **kw)

    trial = remove(dry_run=True)
    assert trial["deleted"] == 2 and left() == ["a", "keep/b", "linked", "logs/x.log"]
    refused = remove(max_delete=1)
    assert refused["status"] == "partial" and refused["deleted"] == 0 and len(left()) == 4
    done = remove(max_delete=limit)
    assert done["status"] == "complete" and done["deleted"] == 2 and done["special"] == 1
    assert done["files"] == done["files_planned"] == 2
    assert left() == ["linked", "logs/x.log"] and (outside / "o").exists()
    removed = pq.read_table(os.path.join(done["state_dir"], "removed.parquet"))
    assert sorted(removed["rel"].to_pylist()) == ["a", "keep/b"]


def test_check_finds_what_is_missing_different_and_extra_and_changes_nothing(
        tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    for root, files in ((src, {"same": "abc", "flip": "abc", "grew": "abc", "gone": "a"}),
                        (dst, {"same": "abc", "flip": "abC", "grew": "abcd", "extra": "e"})):
        root.mkdir()
        for rel, text in files.items():
            (root / rel).write_text(text)
    before = sorted(p.name for p in dst.iterdir())
    quick = check(str(src), str(dst))
    assert (quick["same"], quick["missing"], quick["different"], quick["extra"]) == (2, 1, 1, 1)
    full = check(str(src), str(dst), checksum=True)
    assert (full["same"], full["missing"], full["different"], full["extra"]) == (1, 1, 2, 1)
    assert full["bytes"] == 6  # flip and same, read at both ends
    details = {r["rel"]: (r["outcome"], r["detail"]) for r in
               pq.read_table(os.path.join(full["state_dir"], "failures.parquet")).to_pylist()}
    assert details["gone"][0] == "missing" and details["extra"][0] == "extra"
    assert details["flip"][1].startswith("bytes 0 to 3 differ")
    assert details["grew"][1] == "3 bytes at the source, 4 at the destination"
    assert sorted(p.name for p in dst.iterdir()) == before


def test_hashes_lists_every_file_with_its_digests(tmp_path: Path) -> None:
    src = tmp_path / "src"
    (src / "d").mkdir(parents=True)
    files = {"a": b"alpha", "d/b": b"", "d/c": b"c" * 100_000}
    for rel, data in files.items():
        (src / rel).write_bytes(data)
    s = hashes(str(src), algos=["md5", "crc32c"], exclude=["d/c"])
    assert (s["hashed"], s["bytes"], s["failed"]) == (2, 5, 0)
    got = {r["rel"]: r for r in pq.read_table(
        os.path.join(s["state_dir"], "hashes.parquet")).to_pylist()}
    assert {rel: r["md5"] for rel, r in got.items()} == {
        rel: hashlib.md5(files[rel]).hexdigest() for rel in ("a", "d/b")}
    assert got["d/b"]["crc32c"] == "00000000" and got["a"]["size"] == 5
    inventory = hashes(str(src), algos=[])
    assert (inventory["hashed"], inventory["bytes"]) == (3, 0)


def shout(data: bytes, meta: Any, end: str = "") -> Any:
    """A map's function, for every node to import as tests.e2e.test_local:shout."""
    if meta.rel.endswith(".skip"):
        return None
    if meta.rel.endswith(".count"):
        return len(data)
    if meta.rel.endswith(".bad"):
        raise ValueError("not text")
    return data.upper() + end.encode()


def test_map_writes_what_a_function_returns_and_redoes_only_what_changed(
        tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "d").mkdir(parents=True)
    for rel, data in {"a.txt": b"alpha", "d/b.txt.gz": b"beta", "c.skip": b"x",
                      "n.count": b"12345", "z.bad": b"z"}.items():
        (src / rel).write_bytes(data)
    s = rayferry.map(str(src), str(dst), fn="tests.e2e.test_local:shout", args={"end": "?"},
                     suffix=".up", replace_extension=True)
    assert (s["mapped"], s["failed"], s["status"]) == (4, 1, "partial")
    assert digest(dst) == {rel: hashlib.sha256(data).hexdigest() for rel, data in (
        ("a.up", b"ALPHA?"), ("d/b.up", b"BETA?"))}
    rows = {r["rel"]: r for r in pq.read_table(
        os.path.join(s["state_dir"], "results.parquet")).to_pylist()}
    assert (rows["a.txt"]["output"], rows["n.count"]["result"]) == ("a.up", "5")
    assert rows["c.skip"]["output"] is None and "z.bad" not in rows
    failed = pq.read_table(os.path.join(s["state_dir"], "failures.parquet")).to_pylist()
    assert [(f["rel"], "ValueError: not text" in f["detail"]) for f in failed] == [("z.bad", True)]
    # Those with an output newer than they are are done; the rest, and what changed, again.
    later = time.time() + 60
    os.utime(src / "a.txt", (later, later))
    again = rayferry.map(str(src), str(dst), fn="tests.e2e.test_local:shout",
                         args={"end": "?"}, suffix=".up", replace_extension=True)
    assert (again["same"], again["mapped"], again["failed"]) == (1, 3, 1)


def test_convert_makes_parquet_of_tables_in_parts_and_redoes_only_what_changed(
        tmp_path: Path) -> None:
    """CSV, gzipped JSON Lines and a JSON Lines file of three parts, to Parquet, and the rest
    left alone; the rows come out as they went in."""
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "d").mkdir(parents=True)
    rows = [{"id": i, "text": f"row {i} " + "y" * (i % 50)} for i in range(40_000)]
    big = b"".join(json.dumps(r).encode() + b"\n" for r in rows)
    assert 2 * MiB < len(big) <= 3 * MiB
    (src / "big.jsonl").write_bytes(big)
    (src / "d" / "small.jsonl.gz").write_bytes(gzip.compress(big[:1000].rpartition(b"\n")[0]))
    (src / "t.csv").write_bytes(b"id,text\n1,a\n2,\n")
    (src / "notes.txt").write_bytes(b"not a table")
    (src / "bad.json").write_bytes(b"{not json\n")
    s = rayferry.convert(str(src), str(dst), to="parquet", compression="zstd",
                         split_size=MiB)
    assert (s["mapped"], s["failed"], s["status"]) == (3, 1, "partial")
    made = sorted(str(p.relative_to(dst)) for p in dst.rglob("*.parquet"))
    assert made == ["big.part00000.parquet", "big.part00001.parquet", "big.part00002.parquet",
                    "d/small.parquet", "t.parquet"]
    back = [r for i in range(3) for r in pq.read_table(dst / f"big.part0000{i}.parquet")
            .to_pylist()]
    assert back == rows
    assert pq.read_table(dst / "t.parquet").to_pylist() == [{"id": 1, "text": "a"},
                                                            {"id": 2, "text": None}]
    assert pq.ParquetFile(dst / "t.parquet").metadata.row_group(0).column(0).compression == (
        "ZSTD")
    out = {r["rel"]: r["output"] for r in pq.read_table(
        os.path.join(s["state_dir"], "results.parquet")).to_pylist() if r["rel"] != "big.jsonl"}
    assert out == {"d/small.jsonl.gz": "d/small.parquet", "t.csv": "t.parquet"}
    # A file in parts is done once every part is there, newer than it.
    (dst / "big.part00001.parquet").unlink()
    later = time.time() + 60
    os.utime(src / "t.csv", (later, later))
    again = rayferry.convert(str(src), str(dst), to="parquet", compression="zstd",
                             split_size=MiB)
    assert (again["same"], again["mapped"], again["failed"]) == (1, 2, 1)
    assert (dst / "big.part00001.parquet").exists()


def test_convert_recompresses_byte_for_byte(tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    data = {f"f{i}.log.gz": os.urandom(1000).hex().encode() * 3 for i in range(20)}
    for rel, raw in data.items():
        (src / rel).write_bytes(gzip.compress(raw))
    s = rayferry.convert(str(src), str(dst), to="zstd", level=3)
    assert (s["mapped"], s["failed"]) == (20, 0)
    import pyarrow as pa

    for rel, raw in data.items():
        packed = (dst / rel.replace(".gz", ".zst")).read_bytes()
        assert pa.CompressedInputStream(pa.BufferReader(packed), "zstd").read() == raw


def test_stage_copies_onto_the_node_and_a_rerun_copies_nothing(source: Path,
                                                                tmp_path: Path) -> None:
    """Each node's copy runs in a Ray task of its own, on that node alone: here, one."""
    staged, state = tmp_path / "staged", str(tmp_path / "state")
    s = rayferry.stage(str(source), str(staged), state_dir=state)
    [(_, run)] = s["nodes"].items()
    assert (s["status"], run["status"]) == ("complete", "complete")
    assert s["files"] == run["files"] > 1500 and s["bytes"] == run["bytes"]
    assert digest(staged) == digest(source)  # and no marker of the check for a shared folder
    again = rayferry.stage(str(source), str(staged), state_dir=state)
    assert (again["status"], again["files"], again["same"]) == ("complete", 0, s["files"])


def test_pack_then_unpack_gives_back_every_file(tmp_path: Path) -> None:
    """Shards of about 1 MiB, each sample's files in one, and index.parquet right about where
    every file is; a rerun writes none; and unpacked, they are the files again."""
    src, packed, back = tmp_path / "src", tmp_path / "packed", tmp_path / "back"
    rng, made = random.Random(7), {}
    for i in range(300):
        for ext in ("jpg", "json"):
            made[f"d{i % 3}/s{i:04d}.{ext}"] = rng.randbytes(rng.randrange(0, 20_000))
    for rel, data in made.items():
        (src / rel).parent.mkdir(parents=True, exist_ok=True)
        (src / rel).write_bytes(data)
    s = rayferry.pack(str(src), str(packed), target_size=MiB, name="train")
    assert (s["mapped"], s["failed"], s["status"]) == (600, 0, "complete") and s["outputs"] > 3
    assert sorted(p.name for p in packed.iterdir()) == [  # no empty copies of src's folders
        "index.parquet", *(f"train-{i:06d}.tar" for i in range(s["outputs"]))]
    index = pq.read_table(packed / "index.parquet").to_pylist()
    assert sorted(r["rel"] for r in index) == sorted(made)
    for r in index:
        with open(packed / r["shard"], "rb") as f:
            f.seek(r["offset"])
            assert f.read(r["size"]) == made[r["rel"]]
    shard = {r["rel"]: r["shard"] for r in index}
    assert all(shard[f"d{i % 3}/s{i:04d}.jpg"] == shard[f"d{i % 3}/s{i:04d}.json"]
               for i in range(300))
    again = rayferry.pack(str(src), str(packed), target_size=MiB, name="train")
    assert (again["same"], again["mapped"], again["outputs"]) == (600, 0, 0)
    u = rayferry.unpack(str(packed), str(back))
    assert (u["mapped"], u["outputs"], u["failed"]) == (s["outputs"], 600, 0), u[
        "first_problems"]
    assert digest(back) == {rel: hashlib.sha256(data).hexdigest() for rel, data in made.items()}


def test_unpack_again_unpacks_only_what_is_new_changed_or_gone(tmp_path: Path) -> None:
    """Run again, unpack leaves each archive it unpacked before, unchanged, whose last file is
    still there, and writes none of its files. It unpacks a new archive, a changed one, and one
    whose last file was deleted. A new state directory unpacks them all."""
    import io
    import tarfile
    import zipfile

    src, dst, state = tmp_path / "src", tmp_path / "dst", tmp_path / "state"
    (src / "sub").mkdir(parents=True)

    def archive(rel: str, names: list[str]) -> None:
        if rel.endswith(".zip"):
            with zipfile.ZipFile(src / rel, "w") as z:
                for name in names:
                    z.writestr(name, name.encode())
            return
        with tarfile.open(src / rel, "w:gz" if rel.endswith(".gz") else "w") as t:
            for name in names:
                info = tarfile.TarInfo(name)
                info.size = len(name)
                t.addfile(info, io.BytesIO(name.encode()))

    def run(where: Path = state) -> dict[str, Any]:
        s = rayferry.unpack(str(src), str(dst), state_dir=str(where))
        assert (s["status"], s["failed"]) == ("complete", 0), s["first_problems"]
        return s

    archive("a.tar", ["x0", "x1", "x2"])
    archive("sub/b.tar.gz", ["y0", "y1", "y2"])
    archive("c.zip", ["z0", "z1", "z2"])
    s = run()
    assert (s["mapped"], s["same"], s["outputs"]) == (3, 0, 9)
    stamps = {p: p.stat().st_mtime_ns for p in dst.rglob("*") if p.is_file()}
    s = run()
    assert (s["mapped"], s["same"], s["outputs"]) == (0, 3, 0)
    assert {p: p.stat().st_mtime_ns for p in dst.rglob("*") if p.is_file()} == stamps
    (dst / "sub" / "y2").unlink()  # b's last file
    archive("c.zip", ["z0", "z1", "z2", "z3"])
    archive("d.tar", ["w0"])
    s = run()
    assert (s["mapped"], s["same"], s["outputs"]) == (3, 1, 8)
    assert (dst / "sub" / "y2").read_bytes() == b"y2" and (dst / "z3").read_bytes() == b"z3"
    assert (dst / "x0").stat().st_mtime_ns == stamps[dst / "x0"]
    assert run(tmp_path / "fresh")["mapped"] == 4


def test_compact_joins_a_folder_and_replace_deletes_what_it_joined(tmp_path: Path) -> None:
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "d").mkdir(parents=True)
    rows = [{"id": i, "name": f"n{i}"} for i in range(50)]
    import pyarrow as pa

    for i in range(5):
        pq.write_table(pa.Table.from_pylist(rows[i * 10:(i + 1) * 10]),
                       src / "d" / f"p{i}.parquet")
        (src / "d" / f"l{i}.jsonl.gz").write_bytes(gzip.compress(
            "".join(json.dumps(r) + "\n" for r in rows[i * 10:(i + 1) * 10]).encode()))
    (src / "d" / "keep.bin").write_bytes(b"not joined")
    s = rayferry.compact(str(src), str(dst), replace=True)
    assert (s["mapped"], s["outputs"], s["failed"]) == (10, 2, 0)
    [joined] = (dst / "d").glob("part-*.parquet")
    assert pq.read_table(joined).to_pylist() == rows
    [lined] = (dst / "d").glob("part-*.jsonl.gz")
    lines = gzip.decompress(lined.read_bytes()).splitlines()
    assert [json.loads(line) for line in lines] == rows
    assert sorted(p.name for p in (src / "d").iterdir()) == ["keep.bin"]
    # More arrive, and are joined into an output of their own: the first's are not lost.
    more = [{"id": i, "name": f"n{i}"} for i in range(50, 60)]
    pq.write_table(pa.Table.from_pylist(more), src / "d" / "p9.parquet")
    s = rayferry.compact(str(src), str(dst), replace=True)
    assert (s["mapped"], s["outputs"], s["failed"]) == (1, 1, 0)
    assert sorted(r["id"] for p in (dst / "d").glob("part-*.parquet")
                  for r in pq.read_table(p).to_pylist()) == list(range(60))


def test_a_compact_rerun_keeps_every_row_once_as_files_come_and_go(tmp_path: Path) -> None:
    """Without --replace. A file added in the middle moves the files after it into other
    outputs, whatever its time, and files deleted leave fewer outputs. After each rerun every
    row is in one output. An earlier --replace run's output, named otherwise, stays."""
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "d").mkdir(parents=True)

    def put(name: str, mtime: float) -> None:  # about 300 KB: four of them fill an output
        p = src / "d" / f"{name}.jsonl"
        p.write_text("".join(f'{{"f": "{name}", "i": {i}}}\n' for i in range(12_000)))
        os.utime(p, (mtime, mtime))

    def lines(paths: Any) -> list[str]:
        return sorted(line for p in paths for line in p.read_text().splitlines())

    def check() -> dict[str, Any]:
        s = rayferry.compact(str(src), str(dst), target_size=1 << 20)
        assert s["failed"] == 0
        assert lines(p for p in (dst / "d").glob("part-*.jsonl") if p != kept) == lines(
            (src / "d").glob("*.jsonl"))
        return s

    for i in range(7):
        put(f"f{i}", 1_000_000 + i)
    kept = dst / "d" / "part-0123456789abcdef.jsonl"
    assert check()["outputs"] == 2
    kept.write_text('{"from": "an earlier compact --replace"}\n')
    put("f1b", 2_000_000)  # newer than every output: f3 moves to the second
    check()
    put("f1c", 500)  # older than every output, as cp -p leaves it
    check()
    assert len(list((dst / "d").glob("part-*.jsonl"))) == 4  # three, and the earlier one
    (src / "d" / "f0.jsonl").unlink()
    (src / "d" / "f1.jsonl").unlink()  # one output fewer
    check()
    assert len(list((dst / "d").glob("part-*.jsonl"))) == 3
    s = check()
    assert (s["outputs"], s["same"]) == (0, 7)  # nothing changed, so nothing written
    assert kept.read_text() == '{"from": "an earlier compact --replace"}\n'


def noted(data: bytes, meta: Any, log: str) -> str:
    """Writes down each file it is given."""
    with open(log, "a") as f:
        f.write(meta.rel + "\n")
    return "seen"


def also_noted(data: bytes, meta: Any, log: str) -> str:
    return noted(data, meta, log)


def test_a_stopped_map_resumes_and_another_function_starts_afresh(tmp_path: Path) -> None:
    """With no destination only results.parquet says what a run did: run again after it
    stopped, it did every file again, as a Lambda function would invoke every object again. Only
    the same job is resumed, and only from what this run did."""
    src, log, state = tmp_path / "src", tmp_path / "log", tmp_path / "state"
    src.mkdir()
    for i in range(40):
        (src / f"f{i:02d}").write_bytes(b"x")
    every = {f"f{i:02d}" for i in range(40)}

    def run(fn: str, crash: bool = False) -> set[str]:
        before = len(log.read_text().split()) if log.exists() else 0

        def halt(p: dict[str, Any]) -> None:
            if crash:
                raise RuntimeError("stop")

        try:
            rayferry.map(str(src), fn=f"tests.e2e.test_local:{fn}", args={"log": str(log)},
                         state_dir=str(state), progress=halt)
            assert not crash
        except RuntimeError:
            assert crash
        return set(log.read_text().split()[before:])

    def stopped(keep: int) -> set[str]:
        """The last run, as a run stopped after keep files leaves it."""
        last = json.loads((state / "run.json").read_text())
        del last["finished"]
        (state / "run.json").write_text(json.dumps(last))
        rows = pq.read_table(state / "results.parquet").slice(0, keep)
        pq.write_table(rows, state / "results.parquet")
        return set(rows.column("rel").to_pylist())

    assert run("noted") == every
    done = stopped(15)
    assert run("noted") == every - done
    assert {r["rel"] for r in pq.read_table(state / "results.parquet").to_pylist()} == every
    stopped(15)
    assert run("also_noted") == every  # another function: not that run resumed
    assert run("noted") == every  # a new run, once the last finished
    run("noted", crash=True)  # stopped before it wrote results of its own
    assert run("noted") == every  # resumed: the run before's results are not what it did


def gated(data: bytes, meta: Any, log: str, gate: str) -> str:
    """Writes down each file it is given. The last two then wait for the gate to open."""
    noted(data, meta, log)
    if meta.rel >= "f10":
        until = time.monotonic() + 60
        while not os.path.exists(gate) and time.monotonic() < until:
            time.sleep(0.05)
    return "seen"


def test_a_map_stopped_by_an_interrupt_resumes_with_what_it_had_not_done(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Stopped partway as Ctrl-C stops it, a run's results.parquet holds what it did, and run
    again, it does only the rest. Each file is a unit of its own here, so that the stop falls
    between units: a unit reports its files when it ends."""
    monkeypatch.setattr("rayferry.packer.MAX_FILES", 1)
    src, log, state, gate = tmp_path / "src", tmp_path / "log", tmp_path / "state", tmp_path / "go"
    src.mkdir()
    for i in range(12):
        (src / f"f{i:02d}").write_bytes(b"x")

    def interrupt(p: dict[str, Any]) -> None:
        if p["files"] >= 10:  # the last two wait at the gate
            raise KeyboardInterrupt

    run = {"fn": "tests.e2e.test_local:gated", "args": {"log": str(log), "gate": str(gate)},
           "state_dir": str(state)}
    with pytest.raises(TransferError, match="stopped: interrupted"):
        rayferry.map(str(src), progress=interrupt, **run)
    done = {r["rel"] for r in pq.read_table(state / "results.parquet").to_pylist()}
    assert done == {f"f{i:02d}" for i in range(10)}
    before = len(log.read_text().split())
    gate.touch()
    s = rayferry.map(str(src), **run)
    assert sorted(log.read_text().split()[before:]) == ["f10", "f11"]
    assert (s["status"], s["same"], s["mapped"]) == ("complete", 10, 2)


def test_map_of_a_function_keeps_what_it_returns(tmp_path: Path) -> None:
    """A function defined anywhere, shipped to the nodes; with no destination, what it
    returns is the result."""
    src = tmp_path / "src"
    src.mkdir()
    for i in range(50):
        (src / f"f{i:02d}").write_bytes(b"x" * i)
    unit = "bytes"

    def size_of(data: bytes, meta: Any) -> str:
        return f"{len(data)} {unit}"

    s = rayferry.map(str(src), fn=size_of)
    assert (s["mapped"], s["bytes"], s["failed"]) == (50, sum(range(50)), 0)
    rows = pq.read_table(os.path.join(s["state_dir"], "results.parquet")).to_pylist()
    assert sorted((r["rel"], r["result"]) for r in rows) == [
        (f"f{i:02d}", f"{i} bytes") for i in range(50)]
    with pytest.raises(TransferError, match=r"cannot load tests\.e2e\.no_such_module:f"):
        rayferry.map(str(src), fn="tests.e2e.no_such_module:f")

