"""rayferry pack, compact and unpack: groups that come out the same every time, shards whose
layout is known before a byte is read, joins that keep every row once, and archives that are
never unpacked outside their folder."""

import gzip
import importlib
import io
import math
import pkgutil
import random
import re
import tarfile
import threading
import time
import zipfile
from dataclasses import replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import google_crc32c
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import rayferry
from rayferry import cli, shards, worker
from rayferry.backends.base import GiB, MiB
from rayferry.backends.posixfs import Posix
from rayferry.meta import FileMeta, MapJob, Op, OpKind, OpResult, Outcome, Spec
from rayferry.model import Model
from rayferry.packer import MAP_MOST, READERS, STREAM_CHUNK, Route, op_cost
from rayferry.plan import TOO_BIG
from rayferry.scan import ScanConfig, _beside
from rayferry.shards import compact_groups, join, pack_groups, sample, tar, unpack
from rayferry.worker import Ctx, Meter, Pace, TokenBucket
from tests.unit.test_map import ARN, HANDLER, WRITES, plan_of
from tests.unit.test_pack import S3 as S3_CAPS

PACK = MapJob("rayferry.shards:tar", "fn://rayferry.shards.tar", writes=True, gather="pack",
              target=MiB, name="shard")
COMPACT = MapJob("rayferry.shards:join", "fn://rayferry.shards.join", writes=True,
                 gather="compact", target=MiB, name="part")
UNPACK = MapJob("rayferry.shards:unpack", "fn://rayferry.shards.unpack", writes=True,
                unpacks=True)


def files(*names_sizes: tuple[str, int], mtime: float = 1000.0) -> list[FileMeta]:
    return [FileMeta(rel, size, mtime=mtime, version="v") for rel, size in names_sizes]


def body(m: FileMeta) -> bytes:
    return (m.rel.encode() * (m.size // max(len(m.rel), 1) + 1))[:m.size]


@pytest.mark.parametrize(("rel", "key"), [
    ("a/b/x.jpg", "a/b/x"), ("a/b/x.seg.png", "a/b/x"), ("x", "x"), ("a.b/c.d", "a.b/c"),
])
def test_a_sample_is_its_path_up_to_the_first_dot_of_its_name(rel: str, key: str) -> None:
    assert sample(rel) == key


def test_shards_are_laid_out_as_tar_reads_them() -> None:
    """Every file where index.parquet says it is, long and non-ASCII names included, and the
    shard the size it was planned at."""
    found = files(("a/1.jpg", 1000), ("a/1.json", 17), ("é/" + "n" * 150 + ".txt", 513),
                  ("b/empty", 0), ("b/2.cls", 512))
    [g] = pack_groups(found, GiB, "shard")
    data = tar([body(m) for m in g.members], g.members)
    assert len(data) == g.size == shards.tar_size(g.members)
    with tarfile.open(fileobj=io.BytesIO(data)) as t:
        got = t.getmembers()
        assert [(m.name, m.size, m.offset_data) for m in got] == [
            (m.rel, m.size, at) for m, at in zip(g.members, g.offsets, strict=True)]
        assert all(cast(Any, t.extractfile(m)).read() == body(f)
                   for m, f in zip(got, g.members, strict=True))


def test_a_shard_ends_at_a_sample_once_it_is_full(monkeypatch: pytest.MonkeyPatch) -> None:
    found = files(*((f"s{i // 3:03d}.{'abc'[i % 3]}", 300_000) for i in range(30)))
    groups = pack_groups(reversed(found), MiB, "train")  # in any order: sorted first
    assert [g.rel for g in groups] == [f"train-{i:06d}.tar" for i in range(len(groups))]
    assert all(len({sample(m.rel) for m in g.members}) * 3 == len(g.members) for g in groups)
    assert all(g.size >= MiB for g in groups[:-1])  # a sample's files stay together, past it
    assert [m.rel for g in groups for m in g.members] == sorted(f.rel for f in found)
    assert pack_groups(found, MiB, "train") == groups  # a rerun makes the same shards
    monkeypatch.setattr(shards, "GROUP_FILES", 4)
    assert [len(g.members) for g in pack_groups(found, GiB, "t")][:2] == [6, 6]


def test_a_file_read_at_another_size_fails_its_shard() -> None:
    [m] = files(("a", 10))
    with pytest.raises(ValueError, match="11 bytes now, not the 10"):
        tar([b"x" * 11], [m])


def test_compact_joins_each_folder_and_kind_apart() -> None:
    found = files(("d/a.parquet", 600_000), ("d/b.parquet", 600_000), ("d/c.parquet", 10),
                  ("d/x.jsonl.gz", 5), ("d/y.jsonl.gz", 5), ("d/z.jsonl", 5), ("e/a.csv", 1),
                  ("top.log", 3))
    groups = compact_groups(found, MiB, "part")
    assert all(re.fullmatch(r".*part-\d{5}-[0-9a-f]{8}\..*", g.rel) for g in groups)
    got = {re.sub(r"-[0-9a-f]{8}\.", ".", g.rel): [m.rel for m in g.members] for g in groups}
    assert [g.rel for g in groups if g.last] == [  # the last of each folder and kind
        g.rel for g in groups if not re.search(r"d/part-00000-\w+\.parquet", g.rel)]
    assert got == {"d/part-00000.parquet": ["d/a.parquet", "d/b.parquet"],
                   "d/part-00001.parquet": ["d/c.parquet"],
                   "d/part-00000.jsonl.gz": ["d/x.jsonl.gz", "d/y.jsonl.gz"],
                   "d/part-00000.jsonl": ["d/z.jsonl"], "e/part-00000.csv": ["e/a.csv"],
                   "part-00000.log": ["top.log"]}


def test_an_output_is_named_for_its_number_and_its_files() -> None:
    """Without --replace: the same files, the same name, whatever else changes; other files,
    another name, which then replaces the output of its number (stale)."""
    found = files(("d/a.jsonl", 5), ("d/b.jsonl", 5))
    [g] = compact_groups(found, MiB, "part")
    assert compact_groups(found, MiB, "part")[0].rel == g.rel
    for changed in (replace(found[1], size=6), replace(found[1], mtime=1.0),
                    replace(found[1], version="w"), replace(found[1], rel="d/b2.jsonl")):
        [other] = compact_groups([found[0], changed], MiB, "part")
        assert other.rel != g.rel and other.rel[:13] == g.rel[:13] == "d/part-00000-"
    there = [FileMeta(rel, 1) for rel in (
        "d/part-00000-00000000.jsonl", "d/part-00001-11111111.jsonl", "d/part-00000-22222222.csv",
        "d/part-0123456789abcdef.jsonl", "d/x-00000-33333333.jsonl", "e/part-00000-44444444.jsonl",
        g.rel)]
    rel = [f.rel for f in there]
    assert [f.rel for f in shards.stale(there, g.rel, False)] == rel[:1]
    assert [f.rel for f in shards.stale(there, g.rel, True)] == rel[:2]  # the last: past it too
    assert shards.stale(there, "d/part-0123456789abcdef.jsonl", True) == []  # --replace's


def test_outputs_whose_files_are_deleted_are_named_for_those_files() -> None:
    """compact --replace: a later run, of other files, never takes an earlier output's name."""
    found = files(("d/a.jsonl", 5), ("d/b.jsonl", 5), ("e/c.csv", 1))
    [d, e] = compact_groups(found, MiB, "part", unique=True)
    assert re.fullmatch(r"d/part-[0-9a-f]{16}\.jsonl", d.rel) and e.rel.startswith("e/part-")
    assert compact_groups(found, MiB, "part", unique=True)[0].rel == d.rel  # and again
    for changed in (replace(found[1], size=6), replace(found[1], mtime=1001.0),
                    replace(found[1], version="w"), replace(found[1], rel="d/b2.jsonl")):
        assert compact_groups([found[0], changed], MiB, "part", unique=True)[0].rel != d.rel


def parquet(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    return sink.getvalue().to_pybytes()


def test_parquet_files_are_joined_row_for_row_and_must_match() -> None:
    a, b = pa.table({"x": [1, 2], "y": ["a", None]}), pa.table({"x": [3], "y": [None]})
    metas = files(("a.parquet", 1), ("b.parquet", 1))
    out = join([parquet(a), parquet(b)], metas, compression="zstd")
    assert pq.read_table(pa.BufferReader(out)).to_pylist() == [*a.to_pylist(), *b.to_pylist()]
    with pytest.raises(ValueError, match=r"b\.parquet has other columns than a\.parquet"):
        join([parquet(a), parquet(pa.table({"x": [3], "z": [1]}))], metas)
    with pytest.raises(ValueError, match="columns of other types"):
        join([parquet(a), parquet(pa.table({"x": ["3"], "y": ["b"]}))], metas)
    swapped = join([parquet(a), parquet(pa.table({"y": ["c"], "x": [4]}))], metas)
    assert pq.read_table(pa.BufferReader(swapped)).column("x").to_pylist() == [1, 2, 4]


def test_line_files_are_joined_a_line_each_and_a_csv_header_once() -> None:
    metas = files(("a.jsonl.gz", 1), ("b.jsonl.gz", 1))
    out = join([gzip.compress(b'{"a": 1}\n{"a": 2}'), gzip.compress(b'{"a": 3}\n')], metas)
    assert gzip.decompress(out) == b'{"a": 1}\n{"a": 2}\n{"a": 3}\n'
    csvs = files(("a.csv", 1), ("b.csv", 1), ("c.csv", 1))
    assert join([b"id,n\n1,a\n", b"id,n\r\n2,b\r\n", b"id,n\n"], csvs) == (
        b"id,n\n1,a\n2,b\r\n")
    with pytest.raises(ValueError, match=r"b\.csv has other columns than a\.csv"):
        join([b"id,n\n1,a\n", b"id,m\n2,b\n"], csvs[:2])


def row_groups(data: bytes) -> list[int]:
    f = pq.ParquetFile(pa.BufferReader(data))
    return [f.metadata.row_group(i).num_rows for i in range(f.metadata.num_row_groups)]


def test_parquet_joined_a_file_at_a_time_is_as_joined_whole(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The same rows, columns and row groups: each of ROW_GROUP rows, whatever the files'.
    A later file's column of nulls alone takes the first's type, and one whose metadata
    differs is joined; where the first file's column is of nulls alone, or a later file lets
    a column hold nulls that the first doesn't, they're joined whole."""
    monkeypatch.setattr(shards, "ROW_GROUP", 5)
    a = pa.table({"x": list(range(7)), "y": [str(i) for i in range(7)]})
    b = pa.table({"y": ["b"] * 4, "x": list(range(4))}).replace_schema_metadata({"k": "v"})
    c = pa.table({"x": [9, 9], "y": pa.nulls(2)})
    metas = files(("a.parquet", 1), ("b.parquet", 1), ("c.parquet", 1))
    for tables in ([a, b, c], [a, a, a]):
        datas = [parquet(t) for t in tables]
        out, whole = join(datas, metas), shards._tables(datas, metas, "", "")
        assert pq.read_table(pa.BufferReader(out)).equals(pq.read_table(pa.BufferReader(whole)))
        want = [5, 5, 3] if tables[1] is b else [5, 5, 5, 5, 1]
        assert row_groups(out) == row_groups(whole) == want
    empty = [parquet(a.slice(0, 0)), parquet(a.slice(0, 0))]
    assert row_groups(join(empty, metas[:2])) == row_groups(shards._tables(empty, metas[:2], "",
                                                                         "")) == [0]
    nulls = pa.table({"x": [1], "y": pa.nulls(1)})
    held = pa.table({"x": pa.array([1], pa.int64()), "y": ["s"]}).cast(
        pa.schema([pa.field("x", pa.int64(), nullable=False), pa.field("y", pa.string())]))
    for first, then in ((nulls, a), (held, a)):
        with pytest.raises(shards.Whole):
            joining = shards.Joining(metas[0])
            for t, m in zip((first, then), metas, strict=False):
                joining.add(parquet(t), m)
        got = pq.read_table(pa.BufferReader(join([parquet(first), parquet(then)], metas[:2])))
        assert got.num_rows == 1 + a.num_rows and got.schema.field("y").type == pa.string()


@pytest.mark.parametrize("codec", ["", ".gz", ".bz2", ".xz", ".zst", ".lz4"])
def test_line_files_joined_a_file_at_a_time_decompress_to_their_lines(codec: str) -> None:
    """Each compression joined a file at a time, or kept and packed at the end, reads back as
    the files' lines one after another."""
    from rayferry.formats import _pack, _unpack

    name = shards.CODEC_OF.get(codec, "none")
    texts = [b'{"a": 1}\n{"a": 2}', b'{"a": 3}\n', b"", b'{"a": 4}\n']
    metas = files(*((f"{i}.jsonl{codec}", 1) for i in range(len(texts))))
    out = join([_pack(t, name, None) for t in texts], metas)
    assert _unpack(out, codec) == b'{"a": 1}\n{"a": 2}\n{"a": 3}\n{"a": 4}\n'
    joining = shards.Joining(metas[0])
    made = [joining.add(_pack(t, name, None), m) for t, m in zip(texts, metas, strict=True)]
    assert _unpack(b"".join([*made, joining.end()]), codec) == _unpack(out, codec)
    if codec in (".gz", ".zst"):  # at a level asked for
        leveled = join([_pack(t, name, None) for t in texts], metas, level="3")
        assert _unpack(leveled, codec) == _unpack(out, codec)


def big(i: int, n: int = MiB) -> bytes:
    """A line file of about n bytes that compresses little."""
    rows = [f'{{"i": {i}, "r": "{random.Random(i * 7919 + k).getrandbits(400):x}"}}'
            for k in range(n // 120)]
    return ("\n".join(rows) + "\n").encode()


@pytest.mark.parametrize("verify", [False, True])
def test_a_compact_output_is_sent_in_parts_as_its_files_are_read(verify: bool) -> None:
    """Bytes as joined whole, in parts of MIN_PART but the last, begun long before the last
    file is read: READERS ahead of those joined, as for a shard."""
    from rayferry.packer import MIN_PART

    found = files(*((f"d/{i:03d}.jsonl", 0) for i in range(40)))
    src = Store({m.rel: big(i) for i, m in enumerate(found)})
    found = [replace(m, size=len(src.data[m.rel])) for m in found]
    dst = Store({})
    dst.src = src
    [g] = compact_groups(found, GiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in found), mtime=1000.0),
            members=g.members)
    [r] = run(COMPACT, [op], src, dst, verify=verify)
    want = join([src.data[m.rel] for m in g.members], g.members)
    assert r.outcome is Outcome.DONE and dst.data == {g.rel: want} and src.reads == len(found)
    assert r.crc32c == (google_crc32c.value(want) if verify else None)
    assert len(want) > 3 * MIN_PART and not getattr(dst, "uploads", {})
    assert dst.began is not None and dst.began <= 2 * MIN_PART // MiB + READERS < len(found)


def test_a_compact_output_that_fails_part_way_is_given_up() -> None:
    """A later file of other columns fails the group as joined whole, and the parts sent go."""
    found = files(*((f"d/{i:03d}.csv", 0) for i in range(30)))
    datas = {m.rel: b"id,r\n" + big(i) for i, m in enumerate(found)}
    datas[found[-1].rel] = b"id,s\n1,2\n"
    src, dst = Store(datas), Store({})
    found = [replace(m, size=len(datas[m.rel])) for m in found]
    [g] = compact_groups(found, GiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in found), mtime=1000.0),
            members=g.members)
    [r] = run(COMPACT, [op], src, dst)
    assert r.outcome is Outcome.FAILED and "has other columns than" in r.detail
    assert dst.data == {} and len(dst.aborted) == 1 and dst.aborted[0]


def test_a_group_joined_whole_after_parts_went_is_sent_in_parts_again(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A later Parquet file that lets a column hold nulls, after parts of the output went: the
    upload is given up, and the output joined whole goes in parts too, as on Azure a blob with
    blocks of ours takes only blocks named as ours are. A level kept for the end, zstd's, gives
    one write of many parts, cut from it in one pass."""
    monkeypatch.setattr(shards, "ROW_GROUP", 1000)
    held = pa.schema([pa.field("x", pa.int64(), nullable=False), pa.field("t", pa.string())])
    tables = [pa.table({"x": range(i * 1000, (i + 1) * 1000),
                        "t": [big(i * 1000 + k, 1200)[:1000].decode() for k in range(1000)]},
                       schema=held) for i in range(12)]
    tables.append(tables[0].cast(pa.schema([pa.field("x", pa.int64()), held.field("t")])))
    found = files(*((f"d/{i:03d}.parquet", 0) for i in range(len(tables))))
    datas = {m.rel: parquet(t) for m, t in zip(found, tables, strict=True)}
    found = [replace(m, size=len(datas[m.rel])) for m in found]
    src, dst = Store(datas), Store({})
    [g] = compact_groups(found, GiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in found), mtime=1000.0),
            members=g.members)
    [r] = run(COMPACT, [op], src, dst, verify=True)
    want = join([datas[m.rel] for m in g.members], g.members)
    assert r.outcome is Outcome.DONE and dst.data == {g.rel: want} and len(want) > 8 * MiB
    assert len(dst.aborted) == 1 and dst.aborted[0] and src.reads == 2 * len(found)
    assert r.crc32c == google_crc32c.value(want) and not dst.uploads
    lines = files(*((f"e/{i:03d}.jsonl.zst", 0) for i in range(40)))
    zst = {m.rel: pa.Codec("zstd").compress(big(i), asbytes=True) for i, m in enumerate(lines)}
    lines = [replace(m, size=len(zst[m.rel])) for m in lines]
    src, dst = Store(zst), Store({})
    dst.src = src
    [g] = compact_groups(lines, GiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in lines), mtime=1000.0),
            members=g.members)
    leveled = replace(COMPACT, args=(("level", "3"),))
    [r] = run(leveled, [op], src, dst)
    want = join([zst[m.rel] for m in g.members], g.members, level="3")
    assert r.outcome is Outcome.DONE and dst.data == {g.rel: want} and len(want) > 2 * MiB * 8
    assert dst.began == len(lines)  # all read before any part: kept, then packed at the end


def test_parquet_a_group_cant_join_a_file_at_a_time_is_read_again_and_joined_whole() -> None:
    first, then = pa.table({"x": [1], "y": pa.nulls(1)}), pa.table({"x": [2], "y": ["b"]})
    found = files(("d/a.parquet", 0), ("d/b.parquet", 0))
    datas = {found[0].rel: parquet(first), found[1].rel: parquet(then)}
    found = [replace(m, size=len(datas[m.rel])) for m in found]
    src, dst = Store(datas), Store({})
    [g] = compact_groups(found, GiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in found), mtime=1000.0),
            members=g.members)
    [r] = run(COMPACT, [op], src, dst)
    assert r.outcome is Outcome.DONE and src.reads == 2 * len(found)
    got = pq.read_table(pa.BufferReader(dst.data[g.rel]))
    assert got.column("y").to_pylist() == [None, "b"] and got.schema.field("y").type == pa.string()


def archive(kind: str, members: dict[str, bytes]) -> bytes:
    if kind == "tar.zst":
        return pa.Codec("zstd").compress(archive("tar", members), asbytes=True)
    out = io.BytesIO()
    if kind == "zip":
        with zipfile.ZipFile(out, "w") as z:
            z.writestr("dir/", b"")
            for name, data in members.items():
                z.writestr(name, data)
        return out.getvalue()
    with tarfile.open(fileobj=out, mode="w:gz" if kind in ("tgz", "tar.gz") else "w") as t:
        folder = tarfile.TarInfo("dir")
        folder.type = tarfile.DIRTYPE
        t.addfile(folder)
        link = tarfile.TarInfo("link")
        link.type, link.linkname = tarfile.SYMTYPE, "/etc/passwd"
        t.addfile(link)
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            t.addfile(info, io.BytesIO(data))
    return out.getvalue()


@pytest.mark.parametrize("kind", ["tar", "tar.gz", "tgz", "tar.zst", "zip"])
def test_an_archive_unpacks_to_its_files_alone(kind: str) -> None:
    members = {"a/1.jpg": b"one", "./b.txt": b"two", "c": b""}
    got = unpack(archive(kind, members), FileMeta(f"x/s.{kind}", 0))
    assert got == [("a/1.jpg", b"one"), ("b.txt", b"two"), ("c", b"")]


def test_a_name_twice_is_the_last_and_a_name_outside_fails_the_archive() -> None:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as t:
        for data in (b"old", b"new"):
            info = tarfile.TarInfo("a")
            info.size = 3
            t.addfile(info, io.BytesIO(data))
    assert unpack(out.getvalue(), FileMeta("s.tar", 0)) == [("a", b"new")]
    for bad in ("../x", "/etc/x", "a/../../x"):
        with pytest.raises(ValueError, match="would land outside its folder"):
            unpack(archive("tar", {bad: b"x"}), FileMeta("d/s.tar", 0))


class Store(SimpleNamespace):
    """A store in memory, for a unit's reads and writes."""

    def __init__(self, data: dict[str, bytes], times: dict[str, float] | None = None,
                 dirs: bool = False, piped: bool = False) -> None:
        super().__init__(endpoint="s3://x", data=data, times=times or {}, lock=threading.Lock(),
                         reads=0, caps=replace(S3_CAPS, dirs=dirs, pipe_to=piped), made=[],
                         src=None, began=None)

    def mkdir(self, rel_dir: str) -> None:
        self.made.append(rel_dir)

    def classify(self, exc: BaseException) -> Any:
        return worker.maps.Function.classify(exc)

    def read(self, rel: str, start: int, end: int | None, version: str | None) -> Any:
        with self.lock:
            self.reads += 1
        return self.data[rel][start:end], {}

    def head(self, rel: str) -> FileMeta | None:
        return None if rel not in self.data else FileMeta(
            rel, len(self.data[rel]), mtime=self.times.get(rel, 0.0))

    def write(self, rel: str, data: bytes, *_: Any) -> None:
        with self.lock:
            self.data[rel] = data

    def mpu_start(self, rel: str, *_: Any) -> str:
        self.uploads = {**getattr(self, "uploads", {}), "u1": []}
        self.began = self.src.reads if self.src is not None else None
        return "u1"

    def mpu_part(self, rel: str, upload: str, number: int, offset: int, data: bytes,
                 crc: int | None) -> str:
        """Parts come side by side, in any order, as a store takes them."""
        assert crc is None or crc == google_crc32c.value(data)
        with self.lock:
            self.uploads[upload].append((number, offset, data))
        return f"e{number}"

    def mpu_complete(self, rel: str, upload: str, parts: Any, attrs: Any, meta: FileMeta,
                     crc: int | None, no_clobber: bool) -> None:
        got = sorted(self.uploads.pop(upload))
        assert [(n, f"e{n}", len(d)) for n, _, d in got] == [p[:3] for p in parts]
        assert [n for n, _, _ in got] == list(range(1, len(got) + 1))
        assert [at for _, at, _ in got] == [sum(len(d) for _, _, d in got[:i])
                                           for i in range(len(got))]
        body = b"".join(d for _, _, d in got)
        assert meta.size == len(body) and crc in (None, google_crc32c.value(body))
        self.write(rel, body)

    def mpu_abort(self, rel: str, upload: str) -> None:
        self.aborted = [*getattr(self, "aborted", []), self.uploads.pop(upload)]

    def write_from(self, rel: str, body: Any, *_: Any) -> None:
        """Nothing lands unless every byte came, as from a store. began: the reads of `src`
        done by when the first bytes came."""
        first = body.read(1000)
        self.began = self.src.reads if self.src is not None else None
        self.write(rel, first + b"".join(iter(lambda: body.read(1000), b"")))

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        keys = sorted(k for k in self.data if k > lo and (hi is None or k <= hi))
        return [FileMeta(k, len(self.data[k]), version="v") for k in keys[:limit]], len(
            keys) > limit

    def delete(self, old: dict[str, str | None]) -> dict[str, str]:
        with self.lock:
            for rel in old:
                del self.data[rel]
        return {}


def run(job: MapJob, ops: list[Op], src: Store, dst: Store, verify: bool = False,
        meter: Meter | None = None) -> list[OpResult]:
    unit = SimpleNamespace(verify=verify, no_clobber=False, threads=2, map=job)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), meter or Meter(), Pace(math.inf))
    return worker._results(ops, x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 2), threading.Event()))


@pytest.mark.parametrize("piped", [False, True])
def test_a_shard_is_written_as_it_is_read_where_a_store_can_take_it(piped: bool) -> None:
    """Its files in order, read READERS at a time, as the shard tar makes of them: the same
    bytes, and the same CRC32C, whether written whole or as they come. Either way the tar's
    work is timed as the function's, over every byte: written as they came, it was not timed,
    and the planner costed a shard's CPU at its prior for a function, 40 times tar's."""
    found = files(*((f"{i:03d}.jpg", 1000 + 37 * i) for i in range(4 * READERS)))
    src, dst = Store({m.rel: body(m) for m in found}), Store({}, piped=piped)
    dst.src = src
    [g] = pack_groups(found, GiB, "s")
    out = FileMeta(g.rel, sum(m.size for m in g.members), mtime=1000.0)
    op = Op(OpKind.MAP, out, members=g.members)
    meter = Meter()
    [r] = run(PACK, [op], src, dst, verify=True, meter=meter)
    timed = meter.stats[(PACK.endpoint, "f", out.type_key)]
    assert timed.s == sum(m.size for m in found) and timed.n == (len(found) if piped else 1)
    want = tar([body(m) for m in g.members], g.members)
    assert r.outcome is Outcome.DONE and dst.data == {g.rel: want}
    assert r.crc32c == google_crc32c.value(want) and src.reads == len(found)
    if piped:  # begun with the first files: READERS read ahead, and the pipe's few pieces
        assert dst.began is not None and dst.began <= 2 * READERS
    else:
        assert dst.began is None


@pytest.mark.parametrize("piped", [False, True])
@pytest.mark.parametrize(("change", "outcome", "why"), [
    ("grew", Outcome.CHANGED, "got 1001 bytes, not 1000"),  # its version, read, says so
    ("grew, no version", Outcome.FAILED,
     "is 1,001 bytes now, not the 1,000 it was listed at: run again"),
    ("gone", Outcome.FAILED, "KeyError"),
])
def test_a_shard_with_a_file_that_changed_or_went_is_not_written(
        piped: bool, change: str, outcome: Outcome, why: str) -> None:
    """A file that has grown since it was listed, or is gone, fails its shard as it did read
    whole: none of it lands, whatever was read and sent before it."""
    found = files(*((f"{i:03d}.jpg", 1000) for i in range(2 * READERS)))
    src, dst = Store({m.rel: body(m) for m in found}), Store({}, piped=piped)
    at = READERS + 1
    if change == "gone":
        del src.data[found[at].rel]
    else:
        src.data[found[at].rel] += b"x"
    if change == "grew, no version":
        found[at] = replace(found[at], version=None)
    [g] = pack_groups(found, GiB, "s")
    [r] = run(PACK, [Op(OpKind.MAP, FileMeta(g.rel, 2000 * READERS, mtime=1000.0),
                        members=g.members)], src, dst)
    assert r.outcome is outcome and why in r.detail and dst.data == {}


@pytest.mark.parametrize("piped", [False, True])
def test_a_shard_is_written_unless_one_as_new_and_as_big_is_there(piped: bool) -> None:
    found = files(*((f"{i:03d}.jpg", 100 + i) for i in range(40)))
    src = Store({m.rel: body(m) for m in found})
    [g] = pack_groups(found, GiB, "s")
    op = Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in g.members), mtime=1000.0),
            members=g.members)
    dst = Store({}, piped=piped)
    assert [r.outcome for r in run(PACK, [op], src, dst)] == [Outcome.DONE]
    assert len(dst.data[g.rel]) == g.size and src.reads == 40
    dst.times[g.rel] = 2000.0  # newer than its files, and as big as it should be
    assert run(PACK, [op], src, dst)[0].outcome is Outcome.SKIPPED and src.reads == 40
    dst.data[g.rel] = dst.data[g.rel][:-1]  # cut short
    assert run(PACK, [op], src, dst)[0].outcome is Outcome.DONE and src.reads == 80
    dst.times[g.rel] = 1000.0 - 1e-7  # its newest file's time, as a disk gave it back
    assert run(PACK, [op], src, dst)[0].outcome is Outcome.SKIPPED
    dst.times[g.rel] = 500.0  # older than one of its files
    assert run(PACK, [op], src, dst)[0].outcome is Outcome.DONE
    dst.times[g.rel] = 2000.0
    assert run(replace(PACK, overwrite="always"), [op], src, dst)[0].outcome is Outcome.DONE
    dst.times[g.rel] = 1.0
    assert run(replace(PACK, overwrite="never"), [op], src, dst)[0].outcome is Outcome.SKIPPED


def test_a_compact_output_replaces_the_one_of_its_number_once_it_is_written() -> None:
    """Found by its name, an output holds its files, whatever its time: nothing is read. The
    last of a folder also deletes those numbered past it; never another kind's, another
    name's or --replace's. --overwrite never leaves an output of its number alone."""
    found = files(("d/a.jsonl", 6), ("d/b.jsonl", 6))
    src = Store({m.rel: body(m) for m in found})
    [g] = compact_groups(found, MiB, "part")
    op = Op(OpKind.MAP, FileMeta(g.rel, 12, mtime=1000.0), members=g.members,
            attrs=(("last", "1"),))
    others = {"d/part-00000-22222222.csv": b"c", "d/part-0123456789abcdef.jsonl": b"r",
              "d/x-00000-33333333.jsonl": b"x"}
    dst = Store({"d/part-00000-00000000.jsonl": b"o", "d/part-00002-11111111.jsonl": b"p",
                 **others})
    assert run(COMPACT, [replace(op, attrs=())], src, dst)[0].outcome is Outcome.DONE
    assert set(dst.data) == {g.rel, "d/part-00002-11111111.jsonl", *others}  # not the last
    assert run(COMPACT, [op], src, dst)[0].outcome is Outcome.SKIPPED and src.reads == 2
    assert set(dst.data) == {g.rel, *others}
    dst.data["d/part-00000-00000000.jsonl"] = b"o"
    assert run(replace(COMPACT, overwrite="never"), [op], src, dst)[0].outcome is (
        Outcome.SKIPPED)
    del dst.data[g.rel]
    assert run(replace(COMPACT, overwrite="never"), [op], src, dst)[0].outcome is (
        Outcome.SKIPPED) and src.reads == 2 and "d/part-00000-00000000.jsonl" in dst.data
    assert run(replace(COMPACT, overwrite="always"), [op], src, dst)[0].outcome is Outcome.DONE
    assert set(dst.data) == {g.rel, *others} and src.reads == 4


@pytest.mark.parametrize("dirs", [False, True])
def test_an_archive_is_unpacked_beside_itself(dirs: bool) -> None:
    """Into folders it names, made first where a store has folders: a disk writes a file only
    into one that is there."""
    src = Store({"d/s.tar": archive("tar", {"a/1.jpg": b"one", "b": b"two"})})
    dst = Store({}, dirs=dirs)
    [r] = run(UNPACK, [Op(OpKind.MAP, FileMeta("d/s.tar", len(src.data["d/s.tar"])))], src, dst)
    assert r.outcome is Outcome.DONE and dict(r.attrs)["outputs"] == "2"
    assert dst.data == {"d/a/1.jpg": b"one", "d/b": b"two"}
    assert sorted(dst.made) == (["d", "d/a"] if dirs else [])  # each as its first file comes


def unpacked(src: Store, dst: Store, rel: str, put: dict[str, str] | None = None,
             op: Op | None = None) -> tuple[OpResult, Meter]:
    unit = SimpleNamespace(verify=False, no_clobber=False, threads=2, map=UNPACK)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf),
            put=put or {})
    whole = op or Op(OpKind.MAP, FileMeta(rel, len(src.data[rel])))
    [r] = worker._results([whole], x, lambda i, op: (
        worker._run_op(i, op, x, TokenBucket(math.inf, 2), threading.Event())))
    return r, x.meter


@pytest.mark.parametrize("kind", ["tar", "tar.gz", "tar.zst", "zip"])
def test_an_archive_streams_through_a_window_at_a_time(kind: str,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    """Read whole, an archive over 1 GiB failed: it is read a window at a time, and its files
    written as they come. Its unpacking is timed apart from its reads."""
    monkeypatch.setattr(worker, "STREAM_CHUNK", 1024)
    found = {f"f{i:02d}": random.Random(i).randbytes(300) for i in range(40)}
    rel = f"d/s.{kind}"
    src, dst, sizes = Store({rel: archive(kind, found)}), Store({}), list[int]()
    read = src.read

    def counted(rel: str, start: int, end: int | None, version: str | None) -> Any:
        sizes.append((len(src.data[rel]) if end is None else end) - start)
        return read(rel, start, end, version)

    src.read = counted
    r, meter = unpacked(src, dst, rel)
    assert r.outcome is Outcome.DONE and dict(r.attrs)["outputs"] == "40"
    assert dict(r.attrs)["output"] == "d/f39"  # the last it wrote, for a later run to look for
    assert dst.data == {f"d/{name}": data for name, data in found.items()}
    assert len(sizes) > 1 and max(sizes) <= 1024
    assert meter.stats[UNPACK.endpoint, "f", FileMeta(rel, 0).type_key].s == len(src.data[rel])


@pytest.mark.parametrize("kind", ["tar.gz", "tar.zst"])
def test_a_store_error_inside_an_archive_is_the_stores_and_tried_again(
        kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Raised through a decompressor, it is still the store's: the archive is read again, and
    not failed as one that cannot be read."""
    monkeypatch.setattr(worker, "STREAM_CHUNK", 1024)
    found = {f"f{i:02d}": random.Random(i).randbytes(300) for i in range(10)}
    rel = f"s.{kind}"
    src, dst, calls = Store({rel: archive(kind, found)}), Store({}), [0]
    read = src.read

    def once(rel: str, start: int, end: int | None, version: str | None) -> Any:
        calls[0] += 1
        if calls[0] == 2:
            raise worker.maps.TryAgain("slow down")
        return read(rel, start, end, version)

    src.read = once
    r, _ = unpacked(src, dst, rel)
    assert r.outcome is Outcome.DONE and dst.data == found and calls[0] > 2


def test_headers_set_on_write_reach_every_file_of_an_archive() -> None:
    src, dst = Store({"s.tar": archive("tar", {"a": b"1", "b/c.json": b"2"})}), Store({})
    seen: dict[str, dict[str, str]] = {}

    def write(rel: str, data: bytes, attrs: dict[str, str], *_: Any) -> None:
        seen[rel] = attrs

    dst.write = write
    r, _ = unpacked(src, dst, "s.tar", {"cache_control": "no-cache", "meta:k": "v"})
    assert r.outcome is Outcome.DONE and set(seen) == {"a", "b/c.json"}
    assert all(a["cache_control"] == "no-cache" and a["meta:k"] == "v" for a in seen.values())
    assert seen["b/c.json"]["content_type"] == "application/json"


def test_a_name_twice_in_an_archive_is_written_in_turn() -> None:
    """Written side by side, the first of the two could land last."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as t:
        for data in (b"old", b"new"):
            info = tarfile.TarInfo("a")
            info.size = 3
            t.addfile(info, io.BytesIO(data))
    src, dst = Store({"s.tar": out.getvalue()}), Store({})
    write = dst.write

    def slow(rel: str, data: bytes, *rest: Any) -> None:
        if data == b"old":
            time.sleep(0.3)
        write(rel, data, *rest)

    dst.write = slow
    r, _ = unpacked(src, dst, "s.tar")
    assert r.outcome is Outcome.DONE and dict(r.attrs)["outputs"] == "1"
    assert dst.data["a"] == b"new"


def test_an_archive_holds_so_much_of_its_files_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker, "IN_FLIGHT", 10)
    src, dst = Store({"s.tar": archive("tar", {f"f{i:02d}": b"four" for i in range(20)})}), Store(
        {})
    now, most, lock, write = [0], [0], threading.Lock(), dst.write

    def held(rel: str, data: bytes, *rest: Any) -> None:
        with lock:
            now[0] += len(data)
            most[0] = max(most[0], now[0])
        time.sleep(0.01)
        write(rel, data, *rest)
        with lock:
            now[0] -= len(data)

    dst.write = held
    r, _ = unpacked(src, dst, "s.tar")
    assert r.outcome is Outcome.DONE and len(dst.data) == 20 and 0 < most[0] <= 10


def test_an_archive_fails_at_a_name_outside_its_folder_or_a_file_too_big_to_hold(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Streamed, what came before is written, and nothing after."""
    src = Store({"d/s.tar": archive("tar", {"a": b"one", "../x": b"two", "b": b"three"})})
    dst = Store({})
    r, _ = unpacked(src, dst, "d/s.tar")
    assert r.outcome is Outcome.FAILED and "would land outside its folder" in r.detail
    assert dst.data == {"d/a": b"one"}
    monkeypatch.setattr(worker, "MAP_MOST", 4)
    src, dst = Store({"s.tar": archive("tar", {"a": b"one", "big": b"fivee", "b": b"c"})}), Store(
        {})
    r, _ = unpacked(src, dst, "s.tar")
    assert r.outcome is Outcome.FAILED and "held whole" in r.detail and dst.data == {"a": b"one"}


def test_an_archive_of_any_size_is_planned_and_held_to_a_window_and_its_files(
        tmp_path: Path) -> None:
    plan = plan_of(UNPACK, "map", tmp_path)
    plan.add([FileMeta("big.tar", 50 * GiB)])
    assert not plan.ledger.failures.first
    [op] = plan.queues.take(plan.queues.count.index(1), 1)
    assert op_cost(op, plan.route, Model())[3] <= STREAM_CHUNK + MAP_MOST


def queued(plan: Any) -> list[Op]:
    return [op for i, n in enumerate(plan.queues.count) if n for op in plan.queues.take(i, n)]


@pytest.mark.parametrize(("job", "kind", "left"), [
    (MapJob(WRITES.fn, WRITES.endpoint), "apply", True),
    (MapJob(ARN, "lambda://tag-it"), "lambda", True), (HANDLER, "lambda", True),
    (WRITES, "map", False)])
def test_a_resumed_run_leaves_what_an_earlier_attempt_finished(
        job: MapJob, kind: str, left: bool, tmp_path: Path) -> None:
    """What they did leaves nothing a listing would find: a function's results, a Lambda
    function's work. A file changed since is done again. A map that writes is left to its
    listing, which finds its outputs."""
    a, b, c = FileMeta("a", 10, mtime=1.0, version="v1"), FileMeta("b", 10, mtime=2.0), FileMeta(
        "c", 10)
    first = plan_of(job, kind, tmp_path)
    first.add([a, b, c])
    for op in queued(first):
        if op.file and op.file.rel != "c":  # c was under way when the run stopped
            first.outcome(op, OpResult(0, Outcome.DONE, attrs=(("result", "1 files"),)))
    first.state.write_parquet("results.parquet", first.results.parquet())
    again = plan_of(job, kind, tmp_path)
    assert again.state.resumed
    again.add([a, replace(b, size=11), c])
    assert sorted(op.file.rel for op in queued(again) if op.file) == (
        ["b", "c"] if left else ["a", "b", "c"])
    assert again.ledger.counts["same"] == left
    assert [r["rel"] for r in again.results.first] == (["a"] if left else [])
    again.state.write_parquet("results.parquet", again.results.parquet())
    again.state.finish({}, complete=True)
    later = plan_of(job, kind, tmp_path)  # a new run, once that one finished: all of it again
    assert not later.state.resumed
    later.add([a])
    assert [op.file.rel for op in queued(later) if op.file] == ["a"]


def test_unpack_looks_for_what_an_earlier_run_unpacked_and_leaves_it_if_there(
        tmp_path: Path) -> None:
    """Once a run has finished, the next leaves an archive it unpacked, unchanged since, if the
    last file it wrote is there: one look, costed as one. Gone, the archive is unpacked again,
    as one changed since is, one not done, or one that wrote nothing."""
    a, b, c, d, e = (FileMeta("a.tar", 10, mtime=1.0, version="v1"), FileMeta("b.tar", 10),
                     FileMeta("c.tar", 10), FileMeta("d.tar", 10), FileMeta("e.tar", 10))
    first = plan_of(UNPACK, "map", tmp_path)
    first.add([a, b, c, d, e])
    for op in queued(first):
        rel = cast(FileMeta, op.file).rel
        if rel != "c.tar":  # which failed
            wrote = () if rel == "e.tar" else (("output", f"{rel[0]}/z"),)
            first.outcome(op, OpResult(0, Outcome.DONE, attrs=(("result", "1 files"), *wrote)))
    first.state.write_parquet("results.parquet", first.report(False))
    first.state.finish({}, complete=True)
    later = plan_of(UNPACK, "map", tmp_path)
    assert later.state.again and not later.state.resumed
    later.add([a, replace(b, size=11), c, d, e])
    ops = {cast(FileMeta, op.file).rel: op for op in queued(later)}
    assert sorted(ops) == ["a.tar", "b.tar", "c.tar", "d.tar", "e.tar"]
    assert [rel for rel, op in ops.items() if op.check] == ["a.tar", "d.tar"]
    assert dict(ops["a.tar"].attrs) == {"there": "a/z"}
    assert op_cost(ops["a.tar"], later.route, Model())[2:] == (0, 0, (("s3://o|r", 1),))
    later.outcome(ops["a.tar"], OpResult(0, Outcome.SKIPPED))
    later.outcome(ops["d.tar"], OpResult(0, Outcome.CHANGED, "d/z is gone"))
    [again] = queued(later)
    assert again.file == d and not again.check  # unpacked again, as an archive is
    assert later.ledger.counts["same"] == 1
    assert [r["rel"] for r in later.results.first] == ["a.tar"]


def test_a_stopped_run_keeps_what_was_done_before_that_it_had_not_come_to(
        tmp_path: Path) -> None:
    """Stopped while listing, a run's results.parquet still holds what earlier attempts or
    runs did that it had yet to list or look for: its next attempt leaves those too."""
    a, b = FileMeta("a.tar", 10), FileMeta("b.tar", 10)
    first = plan_of(UNPACK, "map", tmp_path)
    first.add([a, b])
    for op in queued(first):
        rel = cast(FileMeta, op.file).rel
        first.outcome(op, OpResult(0, Outcome.DONE, attrs=(("output", f"{rel}.z"),)))
    first.state.write_parquet("results.parquet", first.report(False))
    first.state.finish({}, complete=True)
    stopped = plan_of(UNPACK, "map", tmp_path)
    stopped.add([a])  # looked for, and not yet found, when the run stopped; b not yet listed
    stopped.state.write_parquet("results.parquet", stopped.report(True))
    after = plan_of(UNPACK, "map", tmp_path)
    assert after.state.resumed
    after.add([a, b])
    assert [(cast(FileMeta, op.file).rel, op.check) for op in queued(after)] == [
        ("a.tar", True), ("b.tar", True)]


def test_an_archive_looked_for_is_left_if_its_last_file_is_there() -> None:
    src = Store({"s.tar": archive("tar", {"x": b"1"})})
    look = Op(OpKind.MAP, FileMeta("s.tar", len(src.data["s.tar"])), attrs=(("there", "x"),),
              check=True)
    r, _ = unpacked(src, Store({"x": b"1"}), "s.tar", op=look)
    assert r.outcome is Outcome.SKIPPED
    dst = Store({})
    r, _ = unpacked(src, dst, "s.tar", op=look)
    assert (r.outcome, r.detail, dst.data) == (Outcome.CHANGED, "x is gone", {})


def test_the_plan_groups_once_all_is_listed_and_settles_a_group_together(
        tmp_path: Path) -> None:
    plan = plan_of(PACK, "map", tmp_path)
    found = files(("b.jpg", 10), ("a.jpg", 10), ("big", 2 * GiB))
    plan.add(found)
    assert plan.queues.empty() and plan.ledger.failures.first == [
        {"rel": "big", "outcome": "failed", "detail": TOO_BIG}]
    assert not plan.empty()  # its files wait to be grouped: the run is not over
    plan.all_listed()
    [op] = plan.queues.take(plan.queues.count.index(1), 1)
    assert (cast(FileMeta, op.file).rel, [m.rel for m in op.members]) == (
        "shard-000000.tar", ["a.jpg", "b.jpg"])
    plan.outcome(op, OpResult(0, Outcome.DONE, attrs=(("output", "shard-000000.tar"),)))
    assert (plan.ledger.counts["mapped"], plan.ledger.counts["outputs"]) == (2, 1)
    index = pq.read_table(io.BytesIO(plan.index.parquet())).to_pylist()
    assert [(r["rel"], r["shard"], r["size"]) for r in index] == [
        ("a.jpg", "shard-000000.tar", 10), ("b.jpg", "shard-000000.tar", 10)]
    assert index[1]["offset"] - index[0]["offset"] == 1024  # 10 bytes padded, and a header


def test_a_group_that_fails_fails_each_of_its_files_and_one_done_is_moved(
        tmp_path: Path) -> None:
    plan = plan_of(COMPACT, "map", tmp_path)
    plan.add(files(("d/a.jsonl", 10), ("d/b.jsonl", 10)))
    plan.all_listed()
    [op] = plan.queues.take(0, 1)
    plan.outcome(op, OpResult(0, Outcome.FAILED, "b.jsonl has other columns"))
    assert [f["rel"] for f in plan.ledger.failures.first] == ["d/a.jsonl", "d/b.jsonl"]
    moving = plan_of(COMPACT, "map", tmp_path / "m")
    moving.move = True
    moving.add(files(("d/a.jsonl", 10), ("d/b.jsonl", 10)))
    moving.all_listed()
    [op] = moving.queues.take(0, 1)
    moving.outcome(op, OpResult(0, Outcome.SKIPPED))  # written by an earlier run
    assert moving.ledger.counts["same"] == 2 and [f.rel for f in moving.deletes] == [
        "d/a.jsonl", "d/b.jsonl"]


def test_a_file_an_earlier_attempt_joined_is_deleted_not_joined_again(
        tmp_path: Path) -> None:
    """That attempt wrote its output, then stopped before deleting all of its files: those left
    go, unless they changed since. Joined again, their rows would be in two outputs."""
    plan = plan_of(COMPACT, "map", tmp_path)
    plan.move, plan.owed = True, {"d/a.jsonl": ["v", 10], "d/b.jsonl": ["old", 10]}
    plan.add(files(("d/a.jsonl", 10), ("d/b.jsonl", 10)))
    assert [f.rel for f in plan.deletes] == ["d/a.jsonl"] and plan.ledger.counts["same"] == 1
    plan.all_listed()
    [op] = plan.queues.take(0, 1)
    assert [m.rel for m in op.members] == ["d/b.jsonl"] and plan.owed == {}


def test_a_group_costs_a_read_a_file_some_at_a_time() -> None:
    """64 files of 1,000 bytes, read 16 at a time: four reads long, and 64 requests."""
    route = Route("s3://a", "s3://o", True, True, False, False, False, S3_CAPS, job="map",
                  map=PACK)
    model, out = Model(), FileMeta("s", 64_000)
    t, cpu, moved, _, reqs = op_cost(Op(OpKind.MAP, out, members=tuple(
        files(*((f"{i}", 1000) for i in range(64))))), route, model)
    tr, cr = model.predict("s3://a", "r", out.type_key, 1000)
    tf, cf = model.predict(PACK.endpoint, "f", out.type_key, 64_000)
    tw, cw = model.predict("s3://o", "w", out.type_key, 64_000)
    assert (t, cpu) == (pytest.approx(64 / READERS * tr + tf + tw),
                        pytest.approx(64 * cr + cf + cw))
    assert (moved, dict(reqs)) == (64_000, {"s3://a|r": 64, "s3://o|w": 1})


def test_the_listing_leaves_the_destination_alone(tmp_path: Path) -> None:
    (tmp_path / "a.jpg").write_bytes(b"x")  # a name the source has too: not the same file
    page = SimpleNamespace(files=files(("a.jpg", 1)), at="", part=False)
    assert _beside(Posix(Spec(str(tmp_path))), cast(Any, page),
                   cast(Any, SimpleNamespace(ranged=False, lo="")),
                   ScanConfig("if-different", 0, alone=True)) == []


def test_the_api_keeps_its_names_once_every_module_is_loaded() -> None:
    """A module named as a function of the API replaces it once imported: rayferry.pack was
    the packer's module after any copy, and rayferry.convert would have been."""
    for m in pkgutil.iter_modules(rayferry.__path__):
        importlib.import_module(f"rayferry.{m.name}")
    assert [n for n in rayferry.__all__ if isinstance(getattr(rayferry, n), ModuleType)] == []


@pytest.mark.parametrize(("call", "match"), [
    (lambda: rayferry.pack("s3://a/x", "s3://a/y", target_size=2 * GiB), "1 MiB to 1 GiB"),
    (lambda: rayferry.compact("s3://a/x", "s3://a/y", name="a/b"), "a file name's start"),
    (lambda: rayferry.pack("s3://a/x", "s3://a/y", overwrite="sometimes"), "if-different"),
    (lambda: rayferry.compact("s3://a/x", "s3://a/y", compression="zstdd"),
     "parquet compresses with one of"),
])
def test_refused_before_anything_is_listed(call: Any, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        call()


def test_the_commands(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    def fake(name: str) -> Any:
        def run(*places: str, **kw: Any) -> dict[str, Any]:
            got.update(command=name, places=places, **kw)
            return {"status": "complete", "mapped": 3, "outputs": 1, "bytes": 2e9,
                    "seconds": 4.0, "state_dir": "/st", "same": 0, "failed": 0}
        return run

    for name in ("pack", "compact", "unpack"):
        monkeypatch.setattr(cli, name, fake(name))
    assert cli._main(["pack", "s3://b/in", "s3://b/out", "--target-size", "256M", "--name",
                      "train", "-q"], io.StringIO()) == 0
    assert (got["command"], got["target_size"], got["name"]) == ("pack", 256 * MiB, "train")
    assert cli._main(["compact", "s3://b/in", "s3://b/out", "--replace", "--max-size", "64M",
                      "--compression", "zstd", "-q"], io.StringIO()) == 0
    assert (got["replace"], got["max_size"], got["compression"]) == (True, 64 * MiB, "zstd")
    assert cli._main(["unpack", "s3://b/in", "/mnt/x", "-q"], io.StringIO()) == 0
    assert got["places"] == ("s3://b/in", "/mnt/x")
    s = {"mapped": 3, "outputs": 2, "bytes": 2e9, "seconds": 4.0, "state_dir": "/st"}
    assert cli.describe(cast(Any, {**s, "same": 5}), "pack") == (
        "rayferry: packed 3 files (2.0 GB) into 2 shards in 4 s; 5 were in shards already")
    assert cli.describe(cast(Any, s), "unpack") == (
        "rayferry: unpacked 3 archives (2.0 GB) into 2 files in 4 s")
    assert cli.describe(cast(Any, {**s, "same": 5}), "unpack") == (
        "rayferry: unpacked 3 archives (2.0 GB) into 2 files in 4 s; 5 were unpacked already")
