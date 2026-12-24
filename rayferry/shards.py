"""rayferry pack, compact and unpack: many files into one output, or one archive into many.

pack and compact group files once the listing is done, from all of them in sorted order, so a
rerun of an unchanged source makes the same outputs of the same files. pack makes tar shards of
the whole tree, as WebDataset reads them: the files of a sample (the path up to the first dot of
the name) stay in one shard. compact joins the files of a folder that are of one kind: Parquet,
or one kind of line file in one compression.
"""

from __future__ import annotations

import bz2
import hashlib
import io
import lzma
import re
import tarfile
import zipfile
import zlib
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from typing import IO, Any

import pyarrow as pa

from rayferry.backends.base import unsafe
from rayferry.formats import CODECS, _pack, _unpack, _unpacking
from rayferry.maps import HEADED, LINED, kind_of
from rayferry.meta import FileMeta

GROUP_FILES = 10_000  # most files in one output: its op reads them all
END = 2 * tarfile.BLOCKSIZE  # a tar ends with two empty blocks
JOINS = (".parquet", *LINED, ".txt", ".log")  # what compact joins
ROW_GROUP = 1024 * 1024  # rows in a joined Parquet file's row groups: pyarrow's own default
ARCHIVES = (".tar", ".tgz", ".zip")  # what unpack reads; .tar also gzipped, zstd'd and so on
CODEC_OF = {ext: name for name, ext in CODECS.items() if ext}  # .gz -> gzip
# compact's outputs without --replace: folder/name-NNNNN-<8 hex digits of its files><kind>
NUMBERED = re.compile(r"(?P<stem>.*)-(?P<n>\d{5})-[0-9a-f]{8}(?P<kind>\.[^/]*)?")


@dataclass(frozen=True, slots=True)
class Group:
    rel: str  # the output's name
    members: tuple[FileMeta, ...]
    offsets: tuple[int, ...] = ()  # pack: where each member's bytes begin in the shard
    size: int = 0  # pack: the shard's size
    last: bool = False  # compact: the last output of its folder and kind


def sample(rel: str) -> str:
    """A WebDataset sample's key: the path, up to the first dot of the file's name."""
    head, slash, name = rel.rpartition("/")
    return head + slash + name.split(".", 1)[0]


def header(m: FileMeta) -> bytes:
    """A member's tar header: the same for the same name, size and time, wherever made."""
    info = tarfile.TarInfo(m.rel)
    info.size, info.mtime, info.mode = m.size, int(m.mtime), 0o644
    return info.tobuf(tarfile.PAX_FORMAT, "utf-8", "surrogateescape")


def pad(n: int) -> int:
    return -n % tarfile.BLOCKSIZE


def pack_groups(files: Iterable[FileMeta], target: int, name: str) -> list[Group]:
    """Tar shards of all the files in sorted order. A shard ends at the end of a sample once it
    holds target bytes or GROUP_FILES files."""
    groups: list[Group] = []
    members: list[FileMeta] = []
    offsets: list[int] = []
    at, last = 0, ""
    for f in sorted(files, key=lambda f: f.rel):
        key = sample(f.rel)
        if members and key != last and (at >= target or len(members) >= GROUP_FILES):
            groups.append(Group(f"{name}-{len(groups):06d}.tar", tuple(members), tuple(offsets),
                                at + END))
            members, offsets, at = [], [], 0
        at += len(header(f))
        members.append(f)
        offsets.append(at)
        at += f.size + pad(f.size)
        last = key
    if members:
        groups.append(Group(f"{name}-{len(groups):06d}.tar", tuple(members), tuple(offsets),
                            at + END))
    return groups


def compact_groups(files: Iterable[FileMeta], target: int, name: str,
                   unique: bool = False) -> list[Group]:
    """For each folder and kind of file, in sorted order: an output ends once it holds target
    bytes or GROUP_FILES files, as folder/name-NNNNN-<8 hex digits of its files> with the
    kind's extensions. An output found under its name holds these very files, whatever their
    times; a file added in the middle renames each output after it, which then replaces the
    one it was (stale). With unique, as rayferry compact --replace names them,
    name-<16 hex digits of its files>: no later run, of other files, writes over or deletes an
    output whose files are gone."""
    kinds: dict[tuple[str, str, str], list[FileMeta]] = {}
    for f in files:
        ext, codec = kind_of(f.rel)
        kinds.setdefault((f.rel.rpartition("/")[0], ext, codec), []).append(f)
    groups: list[Group] = []
    for (folder, ext, codec), found in sorted(kinds.items()):
        n, members, at = 0, [], 0
        for f in sorted(found, key=lambda f: f.rel):
            if members and (at >= target or len(members) >= GROUP_FILES):
                groups.append(_joined(folder, name, n, ext, codec, members, unique))
                n, members, at = n + 1, [], 0
            members.append(f)
            at += f.size
        groups.append(_joined(folder, name, n, ext, codec, members, unique, last=True))
    return groups


def _joined(folder: str, name: str, n: int, ext: str, codec: str, members: list[FileMeta],
            unique: bool, last: bool = False) -> Group:
    h = hashlib.sha256()
    for m in members:
        h.update(f"{m.rel}\0{m.size}\0{m.mtime!r}\0{m.version or ''}\n".encode(
            "utf-8", "surrogateescape"))
    tag = h.hexdigest()[:16] if unique else f"{n:05d}-{h.hexdigest()[:8]}"
    return Group(f"{folder}{'/' if folder else ''}{name}-{tag}{ext}{codec}", tuple(members),
                 last=last)


def stale(found: Iterable[FileMeta], rel: str, last: bool) -> list[FileMeta]:
    """What compact's output rel replaces, among found: outputs of its folder, name and kind
    with its number, made of other files; and from the last of them, those numbered past it."""
    me = NUMBERED.fullmatch(rel)
    if me is None:
        return []
    out: list[FileMeta] = []
    for f in found:
        m = NUMBERED.fullmatch(f.rel)
        if m and f.rel != rel and (m["stem"], m["kind"]) == (me["stem"], me["kind"]) and (
                int(m["n"]) == int(me["n"]) or (last and int(m["n"]) > int(me["n"]))):
            out.append(f)
    return out


def tar(datas: Sequence[bytes], metas: Sequence[FileMeta]) -> bytes:
    """A shard of these files, laid out as pack_groups laid it out."""
    out = io.BytesIO()
    for data, m in zip(datas, metas, strict=True):
        for piece in entry(data, m):
            out.write(piece)
    out.write(bytes(END))
    return out.getvalue()


def entry(data: bytes, m: FileMeta) -> tuple[bytes, bytes, bytes]:
    """A file's place in its shard: its header, its bytes and their padding. A file read at
    another size than it was listed at would put every file after it out of place: that fails
    the shard."""
    if len(data) != m.size:
        raise ValueError(f"{m.rel} is {len(data):,} bytes now, not the {m.size:,} it was "
                         "listed at: run again")
    return header(m), data, bytes(pad(len(data)))


def tar_size(metas: Sequence[FileMeta]) -> int:
    return sum(len(header(m)) + m.size + pad(m.size) for m in metas) + END


def join(datas: Sequence[bytes], metas: Sequence[FileMeta], compression: str = "",
         level: str = "") -> bytes:
    """Files of one kind as one: Parquet tables one after another, with columns that must
    match; or the lines of line files, a CSV's first line once, compressed as they were."""
    joining = Joining(metas[0], compression, level)
    try:
        made = [joining.add(d, m) for d, m in zip(datas, metas, strict=True)]
        return b"".join([*made, joining.end()])
    except Whole:
        return _tables(datas, metas, compression, level)


class Whole(Exception):
    """Parquet files that can't be joined a file at a time: the first has a column of nulls
    alone, whose type a later file decides, or a later file changes a column's type or whether
    it may hold nulls. join() then joins them whole."""


class Joining:
    """join(), a file at a time, so that rayferry compact writes its output as its files are
    read: add() takes each file in order and returns the output's bytes made so far, and end()
    the rest. Parquet row groups are of ROW_GROUP rows, as when joined whole."""

    def __init__(self, first: FileMeta, compression: str = "", level: str = "") -> None:
        self.first = first
        self.ext, self.codec = kind_of(first.rel)
        self.compression = compression or "snappy"
        self.level = int(level) if level else None
        self.out = _Taken()
        self.writer: Any = None  # a Parquet file's, once its first file is read
        self.schema: pa.Schema | None = None
        self.held: list[pa.Table] = []  # rows not yet written: fewer than a row group
        self.rows = 0
        self.written = False  # a row group
        self.head = b""  # a CSV's or TSV's first line
        self.squeeze = _squeezer(CODEC_OF.get(self.codec, "none"), self.level)

    def add(self, data: bytes, meta: FileMeta) -> bytes:
        return self.put(self.parse(data, meta), meta)

    def parse(self, data: bytes, meta: FileMeta) -> Any:
        """A file's table, or its text without its compression: on any thread, as it is read."""
        if self.ext == ".parquet":
            import pyarrow.parquet as pq

            return pq.read_table(pa.BufferReader(data))
        return _unpack(data, self.codec)

    def put(self, parsed: Any, meta: FileMeta) -> bytes:
        """What parse() made of a file, joined after those before it."""
        if self.ext == ".parquet":
            return self._table(parsed, meta)
        text, parts = parsed, []
        if self.ext in HEADED:  # each starts with its column names: keep the first file's
            head, _, text = text.partition(b"\n")
            if not self.head:
                self.head = head
                parts.append(head + b"\n")
            elif head.rstrip(b"\r") != self.head.rstrip(b"\r"):
                raise ValueError(f"{meta.rel} has other columns than {self.first.rel}")
        parts.append(text)
        if text and not text.endswith(b"\n"):
            parts.append(b"\n")
        return self.squeeze.compress(b"".join(parts))

    def end(self) -> bytes:
        if self.ext != ".parquet":
            return self.squeeze.flush()
        made = self._groups(1)  # the last rows' row group, then the footer
        if self.writer is not None:
            if not self.written:  # files of no rows: one empty row group, as joined whole
                assert self.schema is not None
                self.writer.write_table(self.schema.empty_table(), row_group_size=ROW_GROUP)
            self.writer.close()
        return made + self.out.take()

    def _table(self, t: pa.Table, meta: FileMeta) -> bytes:
        import pyarrow.parquet as pq

        if self.schema is None:
            if any(pa.types.is_null(f.type) for f in t.schema):
                raise Whole(f"{meta.rel} has a column of nulls alone")
            self.schema = t.schema
            self.writer = pq.ParquetWriter(self.out, t.schema, compression=self.compression,
                                           compression_level=self.level)
        else:
            if sorted(t.column_names) != sorted(self.schema.names):
                raise ValueError(f"{meta.rel} has other columns than {self.first.rel}")
            t = t.select(self.schema.names)
            if not t.schema.equals(self.schema, check_metadata=True):
                if not t.schema.equals(self.schema):  # more than its metadata
                    try:  # a column of nulls alone takes the others' type, as when joined whole
                        joined = pa.unify_schemas([self.schema, t.schema],
                                                  promote_options="default")
                    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
                        raise ValueError(f"{self.first.rel} and the files after it have "
                                         f"columns of other types: {exc}") from exc
                    if not joined.equals(self.schema):
                        raise Whole(f"{meta.rel} changes the columns of {self.first.rel}")
                t = t.cast(self.schema)
        self.held.append(t)
        self.rows += t.num_rows
        return self._groups(ROW_GROUP)

    def _groups(self, least: int) -> bytes:
        """Each row group held, of ROW_GROUP rows, written; and at the end, from least=1, the
        rest."""
        while self.rows >= least and self.held:
            table = pa.concat_tables(self.held)
            n = min(ROW_GROUP, self.rows)
            self.writer.write_table(table.slice(0, n), row_group_size=ROW_GROUP)
            self.written = True
            rest = table.slice(n)
            self.held, self.rows = ([rest] if rest.num_rows else []), rest.num_rows
        return self.out.take()


def _tables(datas: Sequence[bytes], metas: Sequence[FileMeta], compression: str,
            level: str) -> bytes:
    """Parquet files joined whole: what Joining can't join a file at a time."""
    import pyarrow.parquet as pq

    tables = [pq.read_table(pa.BufferReader(d)) for d in datas]
    for t, m in zip(tables[1:], metas[1:], strict=True):
        if sorted(t.column_names) != sorted(tables[0].column_names):
            raise ValueError(f"{m.rel} has other columns than {metas[0].rel}")
    try:  # in any order, and a column of nulls alone takes the others' type
        table = pa.concat_tables(tables, promote_options="default")
    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
        raise ValueError(f"{metas[0].rel} and the files after it have columns of other "
                         f"types: {exc}") from exc
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression=compression or "snappy",
                   compression_level=int(level) if level else None, row_group_size=ROW_GROUP)
    return sink.getvalue().to_pybytes()


class _Taken(io.RawIOBase):
    """Where a Parquet writer writes: what it wrote since take() was last called."""

    def __init__(self) -> None:
        super().__init__()
        self.parts: list[bytes] = []
        self.n = 0

    def writable(self) -> bool:
        return True

    def write(self, b: Any) -> int:
        data = bytes(b)
        self.parts.append(data)
        self.n += len(data)
        return len(data)

    def tell(self) -> int:
        return self.n

    def take(self) -> bytes:
        out = b"".join(self.parts)
        self.parts.clear()
        return out


class _Streamed:
    """One of Arrow's codecs (zstd, lz4, brotli) at its own level, a piece at a time."""

    def __init__(self, codec: str) -> None:
        self.out = _Taken()
        self.stream = pa.CompressedOutputStream(self.out, codec)

    def compress(self, data: bytes) -> bytes:
        self.stream.write(data)
        return self.out.take()

    def flush(self) -> bytes:
        self.stream.close()
        return self.out.take()


class _Kept:
    """No compression, as it comes; or one of Arrow's codecs at a level asked for, which its
    stream doesn't take, all of it at the end."""

    def __init__(self, codec: str, level: int | None) -> None:
        self.codec, self.level, self.parts = codec, level, list[bytes]()

    def compress(self, data: bytes) -> bytes:
        if self.codec == "none":
            return data
        self.parts.append(data)
        return b""

    def flush(self) -> bytes:
        return b"" if self.codec == "none" else _pack(b"".join(self.parts), self.codec,
                                                      self.level)


def _squeezer(codec: str, level: int | None) -> Any:
    """A compressor of codec that takes its data a piece at a time: compress() and flush(), at
    _pack's levels."""
    if codec == "gzip":
        return zlib.compressobj(6 if level is None else level, zlib.DEFLATED, 31)
    if codec == "bz2":
        return bz2.BZ2Compressor(9 if level is None else level)
    if codec == "xz":
        return lzma.LZMACompressor(preset=6 if level is None else level)
    if codec != "none" and level is None:
        return _Streamed(codec)
    return _Kept(codec, level)


def unpack(data: bytes, meta: FileMeta) -> list[tuple[str, bytes]]:
    """Every file in a tar or zip archive, by its name there: the last, of a name there twice,
    as tar -x leaves it."""
    return list({name: got.read() for name, _, got in members(io.BytesIO(data), meta)}.items())


def members(raw: IO[bytes], meta: FileMeta) -> Iterator[tuple[str, int, IO[bytes]]]:
    """Each file of a tar or zip archive as it is read: its name there, its size, and its bytes,
    to be read before the next. A tar is read once, front to back, and a zip where its directory
    says. Folders, links and devices are left out. A name that would land outside the archive's
    folder fails the archive there."""
    ext, codec = kind_of(meta.rel)
    if ext == ".zip":
        with zipfile.ZipFile(raw) as z:
            for info in z.infolist():
                if not info.is_dir():
                    name = _safe(info.filename, meta)
                    with z.open(info) as got:
                        yield name, info.file_size, got
        return
    with tarfile.open(fileobj=_unpacking(raw, ".gz" if ext == ".tgz" else codec), mode="r|") as t:
        for member in t:
            if member.isfile():
                name = _safe(member.name, meta)
                got = t.extractfile(member)
                assert got is not None
                yield name, member.size, got


def _safe(name: str, meta: FileMeta) -> str:
    name = name.removeprefix("./")
    if not name or unsafe(name) or name.startswith("/"):
        raise ValueError(f"{meta.rel} holds {name!r}, which would land outside its folder")
    return name
