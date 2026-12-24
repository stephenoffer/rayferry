"""rayferry hash: digests made as files are read, joined from pieces, or taken from listings."""

import hashlib
import math
import threading
import time
from pathlib import Path
from typing import Any, cast

import google_crc32c
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import rayferry
from rayferry import cli, worker
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, Op, OpKind, OpResult, Outcome, Spec
from rayferry.model import Model
from rayferry.packer import CHECK_PIECE, Route, candidate, cost_of, hash_key
from rayferry.plan import Plan
from rayferry.state import State
from rayferry.worker import Ctx, Meter, Pace


def route(*algos: str) -> Route:
    return Route("s3://a", "memory://h", True, False, False, False, False, cast(Any, None),
                 job="hash", algos=algos)


def plan(tmp_path: Path, *algos: str) -> tuple[Plan, Ledger]:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://h", {})
    ledger = Ledger(state)
    return Plan(route(*algos), cast(Any, None), state, ledger, move=False, verify=False), ledger


def rows(p: Plan) -> dict[str, dict[str, Any]]:
    return {r["rel"]: r for r in pq.read_table(pa.BufferReader(p.hashes.parquet())).to_pylist()}


def test_a_hash_digests_each_chunk_as_it_is_read(tmp_path: Path,
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker, "STREAM_CHUNK", 4)
    (tmp_path / "f").write_bytes(b"abcdefghij")
    src = Posix(Spec(str(tmp_path)))
    x = Ctx(cast(Any, None), src, src, Meter(), Pace(math.inf))
    f = cast(FileMeta, src.head("f"))
    r = worker._hash(0, Op(OpKind.HASH, f, 0, 10, algos=("crc32c", "md5", "sha256")), f, x)
    assert r.outcome is Outcome.DONE and r.crc32c == google_crc32c.value(b"abcdefghij")
    assert dict(r.attrs) == {"md5": hashlib.md5(b"abcdefghij").hexdigest(),
                             "sha256": hashlib.sha256(b"abcdefghij").hexdigest()}
    key = hash_key(f.type_key, ("crc32c", "md5", "sha256"))
    assert x.meter.stats[(src.endpoint, "r", key)].n == 3  # learned apart from plain reads


def test_a_hash_reads_chunks_side_by_side_and_digests_them_in_order(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """One chunk at a time, at a connection's 90 MB/s, an 8 GB file took 90 s. Read side by
    side, the first chunk can arrive last: the digests are still of the file in order."""
    monkeypatch.setattr(worker, "STREAM_CHUNK", 4)
    monkeypatch.setattr(worker, "HASH_AHEAD", 2)
    data = b"abcdefghijklmnopqrst"
    (tmp_path / "f").write_bytes(data)
    src = Posix(Spec(str(tmp_path)))
    reading, most, lock = [0], [0], threading.Lock()
    read = src.read

    def slow_first(rel: str, start: int, end: int | None, version: str | None) -> Any:
        with lock:
            reading[0] += 1
            most[0] = max(most[0], reading[0])
        time.sleep(0.1 if start % 8 == 0 else 0.02)  # every other chunk arrives after the next
        try:
            return read(rel, start, end, version)
        finally:
            with lock:
                reading[0] -= 1

    monkeypatch.setattr(src, "read", slow_first)
    x = Ctx(cast(Any, None), src, src, Meter(), Pace(math.inf))
    f = cast(FileMeta, src.head("f"))
    r = worker._hash(0, Op(OpKind.HASH, f, 0, len(data), algos=("crc32c", "md5")), f, x)
    assert r.crc32c == google_crc32c.value(data)
    assert dict(r.attrs) == {"md5": hashlib.md5(data).hexdigest()}
    assert most[0] == 2  # side by side, and no more than HASH_AHEAD at once


def test_crc32c_alone_is_read_in_pieces_and_joined(tmp_path: Path) -> None:
    p, ledger = plan(tmp_path, "crc32c")
    big = FileMeta("big", 2 * CHECK_PIECE + 3)
    p.add([big])
    ops = sorted((op for q in p.queues.files for op in q), key=lambda op: op.start)
    assert [(op.start, op.end) for op in ops] == [
        (0, CHECK_PIECE), (CHECK_PIECE, 2 * CHECK_PIECE), (2 * CHECK_PIECE, big.size)]
    data = bytes(range(256)) * (big.size // 256) + b"xyz"
    for op in reversed(ops):  # in any order
        p.outcome(op, OpResult(0, Outcome.DONE, crc32c=google_crc32c.value(data[op.start:op.end])))
    assert rows(p)["big"]["crc32c"] == f"{google_crc32c.value(data):08x}"
    assert ledger.counts["hashed"] == 1 and ledger.done_bytes == big.size and not p.pieces


def test_other_digests_read_each_file_whole(tmp_path: Path) -> None:
    p, _ = plan(tmp_path, "md5")
    p.add([FileMeta("big", 2 * CHECK_PIECE, crc32c=7)])
    (op,) = [op for q in p.queues.files for op in q]
    assert (op.start, op.end, op.algos) == (0, 2 * CHECK_PIECE, ("md5",))
    p.outcome(op, OpResult(0, Outcome.DONE, attrs=(("md5", "ab"),)))
    assert {k: v for k, v in rows(p)["big"].items() if k in ("crc32c", "md5")} == {
        "crc32c": "00000007", "md5": "ab"}  # with the CRC32C its listing has


def test_what_the_listing_has_is_not_read(tmp_path: Path) -> None:
    for algos, read in ((("crc32c",), ["unlisted"]), ((), [])):
        p, ledger = plan(tmp_path, *algos)
        p.add([FileMeta("listed", 5, crc32c=1, version="v"), FileMeta("unlisted", 5)])
        assert [op.file.rel for q in p.queues.files for op in q if op.file] == read
        assert rows(p)["listed"]["crc32c"] == "00000001" and rows(p)["listed"]["size"] == 5
        assert ledger.counts["hashed"] == 2 - len(read) and ledger.planned_files == len(read)


def test_a_hash_asks_only_its_source_and_learns_its_own_cost() -> None:
    r, f = route("sha256"), FileMeta("f", 64 << 20, type_key="bin")
    cand = candidate(0, cost_of([Op(OpKind.HASH, f, 0, f.size, algos=("sha256",))], r, Model()),
                     1, r, Model())
    assert set(cand.demand) == {"cpu", "rx", "s3://a|r|bytes", "s3://a|r|ops"}


def test_hash_commands_and_summary() -> None:
    with pytest.raises(ValueError, match="unknown digest sha3"):
        rayferry.hashes("/nowhere", algos=["sha3"])
    args = cli._parser().parse_args(["hash", "s3://a/b", "--algo", "md5,sha256"])
    assert (args.uri, args.algo) == ("s3://a/b", "md5,sha256")
    s = {"hashed": 3, "bytes": 2e9, "seconds": 5.0, "state_dir": "/tmp/st", "failed": 0}
    assert cli.describe(s, "hash") == ("rayferry: hashed 3 files (2.0 GB read) in 5 s; see "
                                       "/tmp/st/hashes.parquet")
