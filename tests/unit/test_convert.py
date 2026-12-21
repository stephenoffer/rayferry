"""rayferry convert: tables, compressions and images, the names of outputs, and line files in
parts that come back together whole."""

import bz2
import gzip
import io
import json
import lzma
import math
import random
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from PIL import Image

import rayferry
from rayferry import cli, formats, maps, worker
from rayferry.backends.base import MiB
from rayferry.backends.posixfs import Posix
from rayferry.formats import naming, read_table, reads
from rayferry.meta import FileMeta, MapJob, Op, OpKind, OpResult, Outcome, Spec
from rayferry.scan import ScanConfig, _beside
from rayferry.worker import Ctx, Meter, Pace, TokenBucket
from tests.unit.test_map import plan_of

TABLE = pa.table({"id": [1, 2, 3, 4], "name": ["a", "b é", None, "d,e"],
                  "score": [0.5, 1.25, None, -3.0]})


def written(to: str) -> bytes:
    """TABLE in a format, as another tool would have written it."""
    sink = pa.BufferOutputStream()
    if to == "parquet":
        pq.write_table(TABLE, sink)
    elif to == "orc":
        from pyarrow import orc

        orc.write_table(TABLE, sink)
    elif to == "arrow":
        from pyarrow import feather

        feather.write_feather(TABLE, sink)
    elif to in ("csv", "tsv"):
        from pyarrow import csv

        csv.write_csv(TABLE, sink, csv.WriteOptions(delimiter="\t" if to == "tsv" else ","))
    elif to == "jsonl":
        return b"".join(json.dumps(r).encode() + b"\n" for r in TABLE.to_pylist())
    elif to == "avro":
        out = io.BytesIO()
        fastavro.writer(out, {"type": "record", "name": "r", "fields": [
            {"name": "id", "type": "long"}, {"name": "name", "type": ["null", "string"]},
            {"name": "score", "type": ["null", "double"]}]}, TABLE.to_pylist())
        return out.getvalue()
    return sink.getvalue().to_pybytes()


@pytest.mark.parametrize("src", ["csv", "tsv", "jsonl", "parquet", "orc", "arrow", "avro"])
@pytest.mark.parametrize("to", ["parquet", "orc", "arrow", "csv", "tsv", "jsonl"])
def test_every_table_format_to_every_other(src: str, to: str) -> None:
    out = formats.convert(written(src), FileMeta(f"t.{src}", 0), to)
    ext = {"jsonl": ".jsonl", "arrow": ".arrow"}.get(to, f".{to}")
    assert read_table(out, ext).to_pylist() == TABLE.to_pylist()


def test_an_empty_csv_field_is_null_and_a_quoted_one_empty() -> None:
    out = formats.convert(b'a,b\n"x",1\n,2\n"",3\n', FileMeta("t.csv", 0), "jsonl")
    assert out == (b'{"a": "x", "b": 1}\n{"a": null, "b": 2}\n{"a": "", "b": 3}\n')
    out = formats.convert(b"", FileMeta("t.part00003.jsonl", 0), "parquet")  # a part, empty
    assert read_table(out, ".parquet").num_rows == 0


def test_a_compressed_table_is_read_and_a_text_one_written_compressed() -> None:
    out = formats.convert(gzip.compress(written("csv")), FileMeta("t.csv.gz", 0), "parquet")
    assert read_table(out, ".parquet").to_pylist() == TABLE.to_pylist()
    out = formats.convert(written("parquet"), FileMeta("t.parquet", 0), "jsonl",
                          compression="zstd")
    plain = pa.CompressedInputStream(pa.BufferReader(out), "zstd").read()
    assert read_table(plain, ".jsonl").to_pylist() == TABLE.to_pylist()


def test_parquet_is_written_as_asked() -> None:
    big = pa.table({"x": list(range(1000))})
    sink = pa.BufferOutputStream()
    pq.write_table(big, sink)
    out = formats.convert(sink.getvalue().to_pybytes(), FileMeta("t.parquet", 0), "parquet",
                          compression="zstd", level="9", row_group_size="300")
    meta = pq.ParquetFile(pa.BufferReader(out)).metadata
    assert meta.num_row_groups == 4 and meta.row_group(0).column(0).compression == "ZSTD"


DATA = b"".join(f"line {i} {'x' * (i % 97)}\n".encode() for i in range(5000))
CODEC_EXT = {"gzip": ".gz", "bz2": ".bz2", "xz": ".xz", "zstd": ".zst", "lz4": ".lz4",
             "brotli": ".br"}
OPEN = {"gzip": gzip.decompress, "bz2": bz2.decompress, "xz": lzma.decompress}


@pytest.mark.parametrize("codec", list(CODEC_EXT))
@pytest.mark.parametrize("level", ["", "1"])
def test_a_file_in_every_compression_and_back(codec: str, level: str) -> None:
    packed = formats.convert(DATA, FileMeta("a.log", 0), codec, level=level)
    assert len(packed) < len(DATA) / 3
    if codec in OPEN:  # as the codec's own tool would open it
        assert OPEN[codec](packed) == DATA
    else:
        assert pa.CompressedInputStream(pa.BufferReader(packed), codec).read() == DATA
    back = formats.convert(packed, FileMeta(f"a.log{CODEC_EXT[codec]}", 0), "uncompressed")
    assert back == DATA


def image(mode: str = "RGBA", size: tuple[int, int] = (400, 200), fmt: str = "PNG") -> bytes:
    out = io.BytesIO()
    Image.new(mode, size, (200, 30, 60, 128) if mode == "RGBA" else (200, 30, 60)).save(out, fmt)
    return out.getvalue()


def test_images_are_shrunk_in_proportion_and_saved_as_asked() -> None:
    out = formats.convert(image(), FileMeta("a.png", 0), "webp", max_side="100", level="70")
    with Image.open(io.BytesIO(out)) as im:
        assert (im.format, im.size) == ("WEBP", (100, 50))
    out = formats.convert(image(), FileMeta("a.png", 0), "jpeg")  # no alpha in a JPEG
    with Image.open(io.BytesIO(out)) as im:
        assert (im.format, im.mode, im.size) == ("JPEG", "RGB", (400, 200))
    out = formats.convert(image("RGB", fmt="JPEG"), FileMeta("a.JPG", 0), "png", max_side="1000")
    with Image.open(io.BytesIO(out)) as im:
        assert (im.format, im.size) == ("PNG", (400, 200))  # never made larger


@pytest.mark.parametrize(("to", "compression", "named"), [
    ("parquet", "", (".parquet", "ext")), ("parquet", "zstd", (".parquet", "ext")),
    ("csv", "gzip", (".csv.gz", "ext")), ("arrow", "", (".arrow", "ext")),
    ("zstd", "", (".zst", "codec")), ("uncompressed", "", ("", "codec")),
    ("webp", "", (".webp", "ext")),
])
def test_outputs_are_named_for_what_they_are(to: str, compression: str,
                                             named: tuple[str, str]) -> None:
    assert naming(to, compression) == named


def test_what_each_conversion_reads() -> None:
    tables = reads("parquet")
    assert tables is not None and {".csv", ".jsonl", ".json", ".avro", ".orc"} <= set(tables)
    assert reads("gzip") is None and ".jpeg" in (reads("webp") or ())


@pytest.mark.parametrize(("kw", "match"), [
    ({"to": "xlsx"}, "cannot convert to"), ({"to": "webp", "compression": "zstd"}, "for tables"),
    ({"to": "csv", "compression": "rar"}, "compresses with"),
    ({"to": "jpeg", "level": 0}, "1 to 100"), ({"to": "parquet", "split_size": 100}, "1 MiB"),
])
def test_convert_refuses_what_makes_no_sense(kw: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        rayferry.convert("s3://b/in", "s3://b/out", **kw)


@pytest.mark.parametrize(("rel", "size", "n"), [
    ("a.jsonl", 10 * MiB, 3), ("a.CSV", 8 * MiB + 1, 3), ("a.csv", 4 * MiB, 0),
    ("a.jsonl.gz", 10 * MiB, 0), ("a.parquet", 10 * MiB, 0),
])
def test_only_uncompressed_line_files_over_the_size_are_split(rel: str, size: int,
                                                              n: int) -> None:
    assert maps.parts(rel, size, 4 * MiB) == n


def run_parts(data: bytes, rel: str, split: int) -> tuple[dict[str, bytes], list[OpResult]]:
    """Every part of a line file, through the worker, given to a function that keeps its
    bytes: the outputs, by name, and each part's result."""
    out: dict[str, bytes] = {}
    src = SimpleNamespace(endpoint="s3://s", classify=maps.Function.classify,
                          read=lambda r, start, end, v: (data[start:end], {}))
    dst = SimpleNamespace(endpoint="s3://d", classify=maps.Function.classify,
                          write=lambda r, body, *_: out.__setitem__(r, body))
    job = MapJob("tests.unit.test_convert:same", "fn://same", (), ".out", "ext", writes=True,
                 split=split)
    unit = SimpleNamespace(verify=False, no_clobber=False, threads=4, map=job)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    f = FileMeta(rel, len(data), version="v")
    ops = [Op(OpKind.MAP, f, i * split, min((i + 1) * split, len(data)), part=i)
           for i in range(maps.parts(rel, len(data), split))]
    results = worker._results(ops, x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 4), threading.Event()))
    return out, results


def same(data: bytes, meta: FileMeta) -> bytes:
    return data


@pytest.mark.parametrize("seed", range(12))
def test_parts_of_a_line_file_hold_each_line_once(seed: int) -> None:
    """Whatever the lines' lengths and wherever the parts' edges fall, the parts in order are
    the file, and each begins and ends where a line does. A part in which no line begins, as
    the end of a file can be, is empty, and done."""
    rng = random.Random(seed)
    longest = rng.choice([1, 5, 300, 5000])
    lines = [b"x" * rng.randrange(longest + 1) + b"\n" for _ in range(rng.randrange(2, 300))]
    data = b"".join(lines)[:-1] if seed % 2 else b"".join(lines)
    split = max(rng.choice([1, 2, 7, 100, 4096]), longest + 1, len(data) // 500)
    if len(data) <= split:
        data += b"y\n" * split
    out, results = run_parts(data, "a.jsonl", split)
    assert all(r.outcome is Outcome.DONE for r in results), [r.detail for r in results]
    assert len(out) == math.ceil(len(data) / split)
    assert all(k.startswith("a.part") and k.endswith(".out") for k in out)
    assert b"".join(out[k] for k in sorted(out)) == data
    at = 0
    for k in sorted(out):  # an empty part after the last line begins where the file ends
        assert at in (0, len(data)) or data[at - 1:at] == b"\n"
        at += len(out[k])
        assert at == len(data) or data[at - 1:at] == b"\n"


def test_a_line_longer_than_a_part_fails_its_file_with_what_to_do() -> None:
    data = b"short\n" + b"x" * 5000 + b"\nend\n"
    _, results = run_parts(data, "a.jsonl", 1000)
    assert [r.outcome for r in results][:2] == [Outcome.FAILED, Outcome.DONE]
    assert "raise --split-size above 1,000 bytes" in results[0].detail


def test_each_part_of_a_csv_starts_with_its_column_names() -> None:
    data = b"id,name\n" + b"".join(f"{i},n{i}\n".encode() for i in range(1000))
    out, _ = run_parts(data, "t.csv", 2000)
    assert len(out) == math.ceil(len(data) / 2000)
    rows = []
    for k in sorted(out):
        assert out[k].startswith(b"id,name\n")
        rows += read_table(out[k], ".csv").to_pylist()
    assert rows == [{"id": i, "name": f"n{i}"} for i in range(1000)]


def test_a_file_in_parts_is_done_once_all_of_them_are(tmp_path: Path) -> None:
    job = MapJob("rayferry.formats:convert", "fn://c", (("to", "parquet"),), ".parquet", "ext",
                 writes=True, split=4)
    plan = plan_of(job, "map", tmp_path)
    plan.add([FileMeta("a.jsonl", 10), FileMeta("b.jsonl", 9)])
    ops = plan.queues.take(0, 6)
    assert [(op.file.rel, op.start, op.end, op.part) for op in ops if op.file] == [
        ("a.jsonl", 0, 4, 0), ("a.jsonl", 4, 8, 1), ("a.jsonl", 8, 10, 2),
        ("b.jsonl", 0, 4, 0), ("b.jsonl", 4, 8, 1), ("b.jsonl", 8, 9, 2)]
    for op in ops[:3]:
        plan.outcome(op, OpResult(0, Outcome.DONE, attrs=(("output", f"a.part{op.part}"),)))
    plan.outcome(ops[3], OpResult(0, Outcome.DONE))
    plan.outcome(ops[4], OpResult(0, Outcome.FAILED, "not JSON"))
    plan.outcome(ops[5], OpResult(0, Outcome.DONE))  # of a file failed already
    assert plan.ledger.counts["mapped"] == 1 and plan.ledger.counts["failed"] == 1
    rows = pq.read_table(io.BytesIO(plan.results.parquet())).to_pylist()
    assert [r["output"] for r in rows] == ["a.part0", "a.part1", "a.part2"]


def test_a_file_in_parts_is_done_once_all_its_outputs_are_there(tmp_path: Path) -> None:
    cfg = ScanConfig("if-different", 0, outputs=(".parquet", "ext", MiB))
    page = SimpleNamespace(files=[FileMeta("a.jsonl", 3 * MiB), FileMeta("b.jsonl", 2 * MiB)],
                           at="", part=False)
    for name in ("a.part00000", "a.part00001", "a.part00002", "b.part00000"):
        (tmp_path / f"{name}.parquet").write_bytes(b"x")
    found = _beside(Posix(Spec(str(tmp_path))), cast(Any, page),
                    cast(Any, SimpleNamespace(ranged=False, lo="")), cfg)
    assert [(f.rel, f.size) for f in found] == [("a.jsonl", 3)]  # b lacks a part


def test_the_convert_command(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    def fake(*places: str, **kw: Any) -> dict[str, Any]:
        got.update(places=places, **kw)
        return {"status": "complete", "mapped": 3, "bytes": 2e9, "seconds": 4.0,
                "state_dir": "/st", "same": 0, "failed": 0, "special": 0}

    monkeypatch.setattr(cli, "convert", fake)
    assert cli._main(["convert", "s3://b/in", "s3://b/out", "--to", "parquet", "--compression",
                      "zstd", "--split-size", "64M", "--include", "*.jsonl", "-q"],
                     io.StringIO()) == 0
    assert (got["places"], got["to"], got["compression"], got["split_size"], got["include"]) == (
        ("s3://b/in", "s3://b/out"), "parquet", "zstd", 64 * MiB, ["*.jsonl"])
    with pytest.raises(SystemExit):
        cli._parser().parse_args(["convert", "s3://b/in", "s3://b/out", "--to", "xlsx"])
    s = cast(dict[str, Any], {"mapped": 3, "bytes": 2e9, "seconds": 4.0, "state_dir": "/st"})
    assert cli.describe(s, "convert") == ("rayferry: converted 3 files (2.0 GB read) in 4 s; "
                                          "see /st/results.parquet")
    dry = cast(dict[str, Any], {"dry_run": True, "files_planned": 3, "bytes_planned": 2e9})
    assert cli.describe(dry, "convert") == "rayferry: would convert 3 files (2.0 GB)"
