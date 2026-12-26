"""rayferry check: how pairs are judged, read at both ends, and counted."""

import math
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import pytest

from rayferry import cli, worker
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, Op, OpKind, OpResult, Outcome, Spec
from rayferry.model import Model
from rayferry.packer import CHECK_PIECE, Route, candidate, cost_of, files_candidate
from rayferry.plan import Plan
from rayferry.scan import ScanConfig, _Collector, differs
from rayferry.state import State
from rayferry.worker import Ctx, Meter, Pace

S3 = cast(Any, None)
ROUTE = Route("s3://a", "s3://b", True, True, False, False, False, S3, job="check")


@pytest.mark.parametrize(("dst", "how"), [
    (None, "missing"), (FileMeta("f", 9), "different"),
    (FileMeta("f", 10, crc32c=2), "different"), (FileMeta("f", 10, crc32c=1), ""),
    (FileMeta("f", 10), "")])
def test_a_pair_is_judged_by_size_and_a_crc32c_both_list(dst: FileMeta | None, how: str) -> None:
    assert differs(FileMeta("f", 10, crc32c=1), dst)[0] == how


def test_a_check_reads_only_pairs_its_listings_cannot_settle() -> None:
    """With checksum: alike by size, and no CRC32C listed at both ends."""
    src = [FileMeta("gone", 1), FileMeta("grew", 1), FileMeta("listed", 1, crc32c=5),
           FileMeta("read", 1)]
    dst = [FileMeta("grew", 2), FileMeta("listed", 1, crc32c=5), FileMeta("read", 1)]
    for checksum, read in ((False, []), (True, ["read"])):
        c = _Collector()
        c.decide(src, dst, ScanConfig("if-different", 0, check=True, checksum=checksum))
        assert [f.rel for f in c.small] == read
        assert [(rel, how) for rel, how, _ in c.info.differ] == [
            ("gone", "missing"), ("grew", "different")]
        assert c.info.same == 2 - len(read)


def test_a_check_reads_each_end_in_chunks_side_by_side(tmp_path: Path,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Read a chunk at a time, a piece of 256 MiB took one connection 512 MiB of reads, and a
    check of huge files ran 3 s past the rest on its last pieces. The CRC32Cs are of the bytes
    in order, whichever chunk comes first."""
    monkeypatch.setattr(worker, "STREAM_CHUNK", 4)
    for side, files in (("s", {"same": "abcdefghij", "flip": "abcdefghij", "gone": "x"}),
                        ("d", {"same": "abcdefghij", "flip": "abcdefghiJ"})):
        (tmp_path / side).mkdir()
        for rel, text in files.items():
            (tmp_path / side / rel).write_text(text)
    src, dst = Posix(Spec(str(tmp_path / "s"))), Posix(Spec(str(tmp_path / "d")))
    x = Ctx(cast(Any, None), src, dst, Meter(), Pace(math.inf))

    def checked(rel: str, start: int = 0, end: int = 10) -> str:
        f = cast(FileMeta, src.head(rel))
        r = worker._check(0, Op(OpKind.CHECK, f, start, min(end, f.size)), f, x)
        assert r.outcome is Outcome.DONE
        return r.detail

    assert checked("same") == "" and checked("flip", 0, 8) == ""
    assert checked("flip").startswith("bytes 0 to 10 differ: CRC32C")
    assert checked("gone").startswith("at the destination: ")
    assert x.meter.read == 10 * 2 + 8 * 2 + 10 * 2 + 1  # what each end gave
    at_once, most, lock, read = [0], [0], threading.Lock(), src.read

    def slow(*a: Any) -> Any:  # the first chunk the slowest: the others come back before it
        with lock:
            at_once[0] += 1
            most[0] = max(most[0], at_once[0])
        time.sleep(0.05 if a[1] == 0 else 0.01)
        with lock:
            at_once[0] -= 1
        return read(*a)

    monkeypatch.setattr(src, "read", slow)
    assert checked("same") == "" and most[0] > 1  # its chunks at once, given in order


def plan(tmp_path: Path) -> tuple[Plan, Ledger]:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger = Ledger(state)
    return Plan(ROUTE, cast(Any, None), state, ledger, move=False, verify=False), ledger


def test_a_large_file_is_checked_in_pieces_and_differs_if_one_does(tmp_path: Path) -> None:
    p, ledger = plan(tmp_path)
    big, small = FileMeta("big", 2 * CHECK_PIECE + 1), FileMeta("small", 5)
    p.add([big, small])
    ops = [op for q in p.queues.files for op in q]
    assert sorted((op.file.rel, op.start, op.end) for op in ops if op.file) == [
        ("big", 0, CHECK_PIECE), ("big", CHECK_PIECE, 2 * CHECK_PIECE),
        ("big", 2 * CHECK_PIECE, 2 * CHECK_PIECE + 1), ("small", 0, 5)]
    for op in ops:
        p.outcome(op, OpResult(0, Outcome.DONE, "bytes differ" if op.start == CHECK_PIECE else ""))
    assert ledger.counts["same"] == 1 and ledger.counts["different"] == 1
    assert [(f["rel"], f["detail"]) for f in ledger.failures.first] == [("big", "bytes differ")]
    assert ledger.done_bytes == big.size + small.size and not p.pieces


def test_a_file_that_changes_as_it_is_checked_is_not_known(tmp_path: Path) -> None:
    p, ledger = plan(tmp_path)
    p.add([FileMeta("f", 2 * CHECK_PIECE)])
    first, second = [op for q in p.queues.files for op in q]
    p.outcome(first, OpResult(0, Outcome.CHANGED, "it grew"))
    p.outcome(second, OpResult(0, Outcome.DONE))  # its other piece no longer counts
    assert ledger.counts["failed"] == 1 and ledger.counts["same"] == 0


def test_a_check_asks_each_store_for_reads_and_its_node_for_both() -> None:
    f = FileMeta("f", 64 << 20, type_key="bin")
    cand = candidate(0, cost_of([Op(OpKind.CHECK, f, 0, f.size)], ROUTE, Model()), 1, ROUTE,
                     Model())
    rate = f.size / cand.seconds
    assert cand.demand["rx"] == pytest.approx(2 * rate) and "tx" not in cand.demand
    assert cand.demand["s3://a|r|bytes"] == cand.demand["s3://b|r|bytes"] == pytest.approx(rate)
    assert {k for k in cand.demand if k.endswith("|ops")} == {"s3://a|r|ops", "s3://b|r|ops"}
    same = replace(ROUTE, dst_ep="s3://a")  # a store checked against itself
    cand = candidate(0, cost_of([Op(OpKind.CHECK, f, 0, f.size)], same, Model()), 1, same,
                     Model())
    assert cand.demand["s3://a|r|bytes"] == pytest.approx(2 * f.size / cand.seconds)


def test_a_unit_of_pieces_is_sized_by_their_bytes(tmp_path: Path) -> None:
    """Costed without their range, 300 large files made two units that took them all."""
    p, _ = plan(tmp_path)
    p.add([FileMeta(f"f{i}", 160 << 20, type_key="bin||") for i in range(300)])
    q = next(i for i, n in enumerate(p.queues.count) if n)
    cand = files_candidate(p.queues, q, ROUTE, Model(), 5.0, 3 << 30, 180e6)
    assert cand.n < 300 and cand.seconds <= 30.0, (cand.n, cand.seconds)


def test_near_the_end_a_unit_of_slow_checks_holds_fewer(tmp_path: Path) -> None:
    """A unit of 21 checks of large files, each slow where the cards were full, ran 24 s, sent
    15 s before the end, and with others like it on a few of 8 nodes, half the cards were idle.
    Near the end such a unit holds fewer, down to what the node's slots can make up for."""
    p, _ = plan(tmp_path)
    p.add([FileMeta(f"f{i}", 160 << 20, type_key="bin||") for i in range(300)])
    q = next(i for i, n in enumerate(p.queues.count) if n)
    # Each check reads its three chunks at once, three times the bytes a second of one read a
    # chunk at a time: a process's 540 MB/s holds as many as 180 MB/s did.
    full = files_candidate(p.queues, q, ROUTE, Model(), 0.5, 3 << 30, 540e6)
    fewer = files_candidate(p.queues, q, ROUTE, Model(), 0.5, 3 << 30, 540e6, fewest=0.5)
    assert full.threads > 1 and fewer.threads == -(-full.threads // 2)
    assert fewer.n == fewer.threads  # one wave: each op takes longer than the target


def test_a_checks_summary_line_and_command() -> None:
    s = {"same": 10, "missing": 1, "different": 2, "extra": 3, "failed": 0, "special": 0,
         "seconds": 4.0, "state_dir": "/tmp/st"}
    assert cli.describe(s, "check") == ("rayferry: checked 13 files in 4 s: 1 missing, "
                                        "2 different, 3 extra; see /tmp/st/failures.parquet")
    assert cli.describe({**s, "missing": 0, "different": 0, "extra": 0}, "check") == (
        "rayferry: checked 10 files in 4 s: all alike")
    args = cli._parser().parse_args(["check", "s3://a", "gs://b", "--checksum"])
    assert (args.src, args.dst, args.checksum, args.symlinks) == ("s3://a", "gs://b", True,
                                                                  "follow")
