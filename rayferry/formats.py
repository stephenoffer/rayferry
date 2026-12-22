"""The formats rayferry convert reads and writes, and the function rayferry map gives each file,
or part of a file, to.

convert() turns the bytes of one file into the bytes of its output: a table into Parquet, ORC,
Arrow, CSV, TSV or JSON Lines; a file into another compression; an image into JPEG, PNG or WebP.
Options come as strings, as rayferry map's --arg gives them.
"""

from __future__ import annotations

import bz2
import gzip
import io
import json
import lzma
from typing import IO, Any, cast

import pyarrow as pa

from rayferry.maps import kind_of
from rayferry.meta import FileMeta

READS = {  # table formats, by the extensions read as each
    "csv": (".csv",), "tsv": (".tsv",), "jsonl": (".jsonl", ".ndjson", ".json"),
    "parquet": (".parquet",), "orc": (".orc",), "arrow": (".arrow", ".feather", ".ipc"),
    "avro": (".avro",),
}
TABLES = ("parquet", "orc", "arrow", "csv", "tsv", "jsonl")  # what a table is written as
TEXT = ("csv", "tsv", "jsonl")  # whose --compression is the whole file's
CODECS = {"gzip": ".gz", "bz2": ".bz2", "xz": ".xz", "zstd": ".zst", "lz4": ".lz4",
          "brotli": ".br", "none": ""}  # a file's compression, and its extension
INSIDE = {"parquet": ("snappy", "gzip", "brotli", "lz4", "zstd", "none"),
          "orc": ("snappy", "zlib", "lz4", "zstd", "uncompressed"),
          "arrow": ("lz4", "zstd", "uncompressed")}  # what each columnar format compresses with
IMAGES = {"jpeg": ".jpg", "png": ".png", "webp": ".webp"}
IMAGE_READS = (".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tif", ".tiff")
TARGETS = (*TABLES, *[c for c in CODECS if c != "none"], "uncompressed", *IMAGES)
BLOCK = 16 << 20  # a CSV row or JSON line may be this long


def reads(to: str) -> tuple[str, ...] | None:
    """The extensions a conversion to `to` reads; None for every file (a recompression)."""
    if to in TABLES:
        return tuple(ext for exts in READS.values() for ext in exts)
    if to in IMAGES:
        return IMAGE_READS
    return None


def naming(to: str, compression: str = "") -> tuple[str, str]:
    """(suffix, swap) for rayferry map's outputs: a.csv.gz to parquet is a.parquet; to zstd,
    a.csv.zst; a text table compressed takes its codec's extension too (a.csv.gz)."""
    if to in TABLES:
        ext = ".arrow" if to == "arrow" else f".{to}"
        return ext + (CODECS[compression] if to in TEXT and compression else ""), "ext"
    if to in IMAGES:
        return IMAGES[to], "ext"
    return CODECS["none" if to == "uncompressed" else to], "codec"


def check(to: str, compression: str = "", level: int | None = None) -> None:
    """Refuse options that make no sense, before any file is read."""
    if to not in TARGETS:
        raise ValueError(f"cannot convert to {to!r}: use one of {', '.join(TARGETS)}")
    if compression and to not in TABLES:
        raise ValueError(f"compression is for tables; {to} is a compression of its own")
    known = CODECS if to in TEXT else INSIDE.get(to, ())
    if compression and compression not in known:
        raise ValueError(f"{to} compresses with one of {', '.join(known)}, not {compression!r}")
    if level is not None and to in IMAGES and not 1 <= level <= 100:
        raise ValueError("an image's quality is from 1 to 100")


def convert(data: bytes, meta: FileMeta, to: str, compression: str = "", level: str = "",
            row_group_size: str = "", max_side: str = "") -> bytes:
    """The bytes of meta's file, or of whole lines of it, as `to`."""
    ext, codec = kind_of(meta.rel)
    lvl = int(level) if level else None
    if to in IMAGES:
        return _image(_unpack(data, codec), to, int(max_side) if max_side else 0, lvl)
    if to not in TABLES:  # a recompression, byte for byte
        return _pack(_unpack(data, codec), "none" if to == "uncompressed" else to, lvl)
    table = read_table(_unpack(data, codec), ext)
    if to in TEXT:
        return _pack(_text(table, to), compression or "none", lvl)
    return _columnar(table, to, compression, lvl, int(row_group_size) if row_group_size else None)


def read_table(data: bytes, ext: str) -> pa.Table:
    """A table from a file's bytes, by its extension. A CSV's first line names its columns."""
    src = pa.BufferReader(data)
    if ext in (".csv", ".tsv"):
        from pyarrow import csv

        sep = "\t" if ext == ".tsv" else ","
        return csv.read_csv(  # an empty field is null; one written "" is an empty string
            src, read_options=csv.ReadOptions(block_size=BLOCK),
            parse_options=csv.ParseOptions(delimiter=sep),
            convert_options=csv.ConvertOptions(strings_can_be_null=True,
                                               quoted_strings_can_be_null=False))
    if ext in READS["jsonl"]:
        from pyarrow import json as pj

        if not data.strip():  # a part of a file whose one long line began in another
            return pa.table({})
        return pj.read_json(src, read_options=pj.ReadOptions(block_size=BLOCK))
    if ext == ".parquet":
        import pyarrow.parquet as pq

        return pq.read_table(src)
    if ext == ".orc":
        from pyarrow import orc

        return orc.ORCFile(src).read()
    if ext in READS["arrow"]:
        try:
            return pa.ipc.open_file(src).read_all()
        except pa.ArrowInvalid:  # the stream format, as Arrow writes to a pipe
            return pa.ipc.open_stream(pa.BufferReader(data)).read_all()
    if ext == ".avro":
        try:
            import fastavro
        except ImportError as exc:
            raise ImportError("Avro needs fastavro: pip install 'rayferry[avro]'") from exc
        return pa.Table.from_pylist(list(fastavro.reader(io.BytesIO(data))))
    raise ValueError(f"not a table rayferry reads: {ext or 'no extension'}")


def _columnar(table: pa.Table, to: str, compression: str, level: int | None,
              row_group_size: int | None) -> bytes:
    sink = pa.BufferOutputStream()
    if to == "parquet":
        import pyarrow.parquet as pq

        pq.write_table(table, sink, compression=compression or "snappy",
                       compression_level=level, row_group_size=row_group_size)
    elif to == "orc":
        from pyarrow import orc

        orc.write_table(table, sink, compression=compression or "uncompressed")
    else:
        from pyarrow import feather

        feather.write_feather(table, sink, compression=compression or None,
                              compression_level=level)
    return sink.getvalue().to_pybytes()


def _text(table: pa.Table, to: str) -> bytes:
    if to == "jsonl":
        out = io.BytesIO()
        for batch in table.to_batches():
            for row in batch.to_pylist():
                out.write(json.dumps(row, ensure_ascii=False, default=str).encode())
                out.write(b"\n")
        return out.getvalue()
    from pyarrow import csv

    sink = pa.BufferOutputStream()
    csv.write_csv(table, sink, csv.WriteOptions(delimiter="\t" if to == "tsv" else ","))
    return sink.getvalue().to_pybytes()


_STDLIB = {".gz": gzip, ".bz2": bz2, ".xz": lzma}
_ARROW = {".zst": "zstd", ".lz4": "lz4", ".br": "brotli"}


def _unpack(data: bytes, ext: str) -> bytes:
    """A file's bytes without the compression its extension names."""
    if not ext:
        return data
    if ext in _STDLIB:
        return _STDLIB[ext].decompress(data)
    if ext in _ARROW:
        return pa.CompressedInputStream(pa.BufferReader(data), _ARROW[ext]).read()
    raise ValueError(f"cannot read {ext} compression")  # .snappy: Hadoop's framing


def _unpacking(raw: IO[bytes], ext: str) -> IO[bytes]:
    """A file's bytes without the compression its extension names, as they are read."""
    if not ext:
        return raw
    if ext == ".gz":
        return cast(IO[bytes], gzip.GzipFile(fileobj=raw))
    if ext == ".bz2":
        return cast(IO[bytes], bz2.BZ2File(raw))
    if ext == ".xz":
        return cast(IO[bytes], lzma.LZMAFile(raw))
    if ext in _ARROW:
        return cast(IO[bytes], pa.CompressedInputStream(pa.PythonFile(raw, mode="r"), _ARROW[ext]))
    raise ValueError(f"cannot read {ext} compression")  # .snappy: Hadoop's framing


def _pack(data: bytes, codec: str, level: int | None) -> bytes:
    """data in a file of that compression, at that level or the codec's tool's own."""
    if codec == "none":
        return data
    if codec == "gzip":
        return gzip.compress(data, 6 if level is None else level, mtime=0)
    if codec == "bz2":
        return bz2.compress(data, 9 if level is None else level)
    if codec == "xz":
        return lzma.compress(data, preset=6 if level is None else level)
    return pa.Codec(codec, compression_level=level).compress(data, asbytes=True)


def _image(data: bytes, to: str, max_side: int, quality: int | None) -> bytes:
    try:
        from PIL import Image, ImageOps
    except ImportError as exc:
        raise ImportError("images need Pillow: pip install 'rayferry[images]'") from exc
    with Image.open(io.BytesIO(data)) as opened:
        im: Any = ImageOps.exif_transpose(opened) or opened  # the way up the camera says
        if max_side:
            im.thumbnail((max_side, max_side))
        if to == "jpeg" and im.mode not in ("RGB", "L"):
            im = im.convert("RGB")
        out = io.BytesIO()
        kw = {} if to == "png" else {"quality": quality or (80 if to == "webp" else 85)}
        im.save(out, format=to.upper(), **kw)
        return out.getvalue()
