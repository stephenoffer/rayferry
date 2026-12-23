"""rayferry pack, compact and unpack: many files into one output, or one archive into many.

pack and compact group files once the listing is done, from all of them in sorted order, so a
rerun of an unchanged source makes the same outputs of the same files. pack makes tar shards of
the whole tree, as WebDataset reads them: the files of a sample (the path up to the first dot of
the name) stay in one shard. compact joins the files of a folder that are of one kind: Parquet,
or one kind of line file in one compression.
"""

from __future__ import annotations

import hashlib
import io
import re
import tarfile
import zipfile
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from typing import IO

import pyarrow as pa

from rayferry.backends.base import unsafe
from rayferry.formats import CODECS, _pack, _unpack, _unpacking
from rayferry.maps import HEADED, LINED, kind_of
from rayferry.meta import FileMeta

GROUP_FILES = 10_000  # most files in one output: its op reads them all
END = 2 * tarfile.BLOCKSIZE  # a tar ends with two empty blocks
JOINS = (".parquet", *LINED, ".txt", ".log")  # what compact joins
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
    ext, codec = kind_of(metas[0].rel)
    lvl = int(level) if level else None
    if ext == ".parquet":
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
        pq.write_table(table, sink, compression=compression or "snappy", compression_level=lvl)
        return sink.getvalue().to_pybytes()
    out, first = io.BytesIO(), b""
    for data, m in zip(datas, metas, strict=True):
        text = _unpack(data, codec)
        if ext in HEADED:  # each starts with its column names: keep the first file's
            head, _, text = text.partition(b"\n")
            if not first:
                first = head
                out.write(head + b"\n")
            elif head.rstrip(b"\r") != first.rstrip(b"\r"):
                raise ValueError(f"{m.rel} has other columns than {metas[0].rel}")
        out.write(text)
        if text and not text.endswith(b"\n"):
            out.write(b"\n")
    return _pack(out.getvalue(), CODEC_OF.get(codec, "none"), lvl)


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
