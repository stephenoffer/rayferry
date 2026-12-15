"""Paired scan: list the same relative range on source and destination; keep what needs work.

Each task merge-joins its own slice of both listings, so the driver never joins anything.
Seekable stores (S3, GCS) are split into key ranges by bisection; the rest are walked by
directory. Small files go back as Arrow tables (owned by the driver, rebuilt by Ray from
lineage if a node is lost); large files come back as a short list.
"""

from __future__ import annotations

import fnmatch
import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import pyarrow as pa
import ray

from rayferry.backends import open_backend
from rayferry.backends.base import Backend, unsafe
from rayferry.meta import FileMeta, Spec
from rayferry.pack import LIMITS, queue_of
from rayferry.roots import confirm

WALK_CHUNK = 16  # directories handed to one follow-up task
LOW, BASE, WIDTH = 0x20, 0x7E - 0x20 + 3, 6  # printable ASCII digits for range boundaries


@dataclass(frozen=True, slots=True)
class Work:
    dirs: tuple[str, ...] = ()
    lo: str = ""  # range mode: keys k with lo < k <= hi
    hi: str | None = None
    ranged: bool = False
    budget: int = 100_000  # keys to list before handing the rest back


@dataclass(frozen=True, slots=True)
class ScanConfig:
    overwrite: str  # never | if-different | always
    run_start: float
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    skip: tuple[str, ...] = ()  # what the source holds that is not data: the destination, if
    # it lies inside the source, and this run's state
    reserved: tuple[str, ...] = ()  # where nothing may be written: the source, if it lies inside
    # the destination, and this run's state
    single: str = ""  # copy only this relative path (the source root was a file)
    dry_run: bool = False
    case_insensitive: bool = False
    dst_posix: bool = False
    dst_dirs: bool = False  # the destination's names are paths through directories
    max_key: int = 1024
    dst_prefix_bytes: int = 0
    max_object: int = 1 << 62
    min_size: int = 0
    max_size: int | None = None
    modified_after: float = 0.0  # epoch seconds (--max-age)
    modified_before: float | None = None  # (--min-age)
    files: frozenset[str] | None = None  # --files-from: only these paths


@dataclass
class ScanInfo:
    work: list[Work] = field(default_factory=list)
    large: list[FileMeta] = field(default_factory=list)
    hist: list[tuple[int, int]] = field(default_factory=lambda: [(0, 0)] * len(LIMITS))
    special: list[tuple[str, str]] = field(default_factory=list)
    listed: int = 0
    same: int = 0


def _digits(s: str, start: int) -> int:
    """Characters after `start` as a fixed-width number; 0 marks the end of the string."""
    v = 0
    for i in range(start, start + WIDTH):
        d = 0 if i >= len(s) else min(max(ord(s[i]) - LOW + 1, 1), BASE - 1)
        v = v * BASE + d
    return v


def _string(prefix: str, v: int) -> str:
    digits = []
    for _ in range(WIDTH):
        v, d = divmod(v, BASE)
        digits.append(d)
    out = []
    for d in reversed(digits):
        if d == 0:
            break
        out.append(chr(LOW + d - 1) if d < BASE - 1 else "\x7f")
    return prefix + "".join(out)


def pieces(first: str, last: str, hi: str | None, n: int = 16) -> list[tuple[str, str | None]]:
    """Split (last, hi] into up to n ranges, each about as wide as [first, last] was.

    A listing page shows how densely keys are packed, so ranges of the same width hold about a
    page each; the last range takes whatever is left and splits again when it is listed.
    """
    start = next((i for i, (x, y) in enumerate(zip(first, last, strict=False)) if x != y),
                 min(len(first), len(last)))
    prefix = first[:start]
    a, b = _digits(first, start), _digits(last, start)
    top = _digits(hi, start) if hi is not None and hi.startswith(prefix) else BASE ** WIDTH
    edges: list[str] = [last]
    for j in range(1, n):
        v = b + j * (b - a)
        if b <= a or v >= top:
            break
        s = _string(prefix, v)
        if s > edges[-1] and (hi is None or s < hi):
            edges.append(s)
    bounds: list[str | None] = [*edges[1:], hi]
    return list(zip(edges, bounds, strict=True))


def to_table(files: list[FileMeta]) -> pa.Table:
    return pa.table({
        "rel": [f.rel for f in files],
        "size": pa.array([f.size for f in files], pa.int64()),
        "mtime": [f.mtime for f in files],
        "changed": [f.changed for f in files],
        "version": [f.version for f in files],
        "type_key": [f.type_key for f in files],
        "crc32c": pa.array([f.crc32c for f in files], pa.int64()),
        "sparse": [f.sparse for f in files],
        "mode": pa.array([f.mode for f in files], pa.int32()),
        "attrs": [json.dumps(f.attrs) if f.attrs else "" for f in files],
    })


def from_table(table: pa.Table) -> list[FileMeta]:
    return [
        FileMeta(rel=r["rel"], size=r["size"], mtime=r["mtime"], changed=r["changed"],
                 version=r["version"], type_key=r["type_key"], crc32c=r["crc32c"],
                 sparse=r["sparse"], mode=r["mode"],
                 attrs=tuple(tuple(a) for a in json.loads(r["attrs"])) if r["attrs"] else ())
        for r in table.to_pylist()
    ]


def needs_copy(src: FileMeta, dst: FileMeta | None, cfg: ScanConfig) -> bool:
    """Whether the overwrite policy wants this file sent."""
    if dst is None or dst.special:
        return True
    if cfg.overwrite == "never":
        return False
    if dst.changed >= cfg.run_start and dst.size == src.size:
        return False  # written by an earlier attempt of this run
    if cfg.overwrite == "always":
        return True
    if dst.size != src.size:
        return True
    if src.crc32c is not None and dst.crc32c is not None:
        return src.crc32c != dst.crc32c
    return src.mtime > dst.mtime + 1.0  # the source changed after the destination was written


def _ours(rel: str) -> bool:
    """rayferry's own marker and temporary files, which are never copied."""
    base = rel.rpartition("/")[2]
    return base.startswith(".") and ".rayferry-" in base


def _under(rel: str, tops: tuple[str, ...], cfg: ScanConfig) -> bool:
    """Whether rel is one of these paths or below one."""
    if cfg.case_insensitive:
        rel, tops = rel.lower(), tuple(top.lower() for top in tops)
    return any(rel == top or rel.startswith(f"{top}/") for top in tops)


def _wanted(rel: str, cfg: ScanConfig) -> bool:
    if _ours(rel) or _under(rel, cfg.skip, cfg):
        return False
    if cfg.single and rel != cfg.single:
        return False
    if cfg.files is not None and rel not in cfg.files:
        return False
    if cfg.include and not any(fnmatch.fnmatchcase(rel, p) for p in cfg.include):
        return False
    return not any(fnmatch.fnmatchcase(rel, p) for p in cfg.exclude)


def _fits(f: FileMeta, cfg: ScanConfig) -> bool:
    """The size and age filters."""
    return (cfg.min_size <= f.size and (cfg.max_size is None or f.size <= cfg.max_size)
            and f.mtime >= cfg.modified_after
            and (cfg.modified_before is None or f.mtime <= cfg.modified_before))


def _problem(f: FileMeta, cfg: ScanConfig, dirs: set[str]) -> str:
    if f.special:
        return f.special
    if cfg.dst_dirs and unsafe(f.rel):
        return "unsafe-name"
    if _under(f.rel, cfg.reserved, cfg):
        return "reserved"
    if f.size > cfg.max_object:
        return "too-large"
    if cfg.dst_prefix_bytes + len(f.rel.encode()) > cfg.max_key or (
            cfg.dst_posix and any(len(part.encode()) > 255 for part in f.rel.split("/"))):
        return "name-too-long"
    if cfg.dst_posix and f.rel in dirs:
        return "file-dir-conflict"  # a key that is also a prefix ("a" and "a/b")
    return ""


def _parent(rel: str) -> str:
    return rel.rpartition("/")[0]


class _Collector:
    def __init__(self) -> None:
        self.small: list[FileMeta] = []
        self.info = ScanInfo()
        self.hist = [[0, 0] for _ in LIMITS]
        self.parents: set[str] = set()

    def decide(self, src: list[FileMeta], dst: list[FileMeta], cfg: ScanConfig,
               subdirs: tuple[str, ...] = ()) -> None:
        existing = {f.rel: f for f in dst}
        dirs = set(subdirs)
        if cfg.dst_posix:
            for f in src:
                parts = f.rel.split("/")
                dirs.update("/".join(parts[:i]) for i in range(1, len(parts)))
        lowered: set[str] = set()
        self.info.listed += len(src)
        for f in sorted(src, key=lambda m: m.rel):
            if not _wanted(f.rel, cfg):
                continue
            if cfg.dst_posix and f.rel.endswith("/") and not unsafe(f.rel):  # a directory marker
                self.parents.add(f.rel.rstrip("/"))
                continue
            if not _fits(f, cfg):
                continue
            problem = _problem(f, cfg, dirs)
            if not problem and cfg.case_insensitive:
                key = f.rel.lower()
                problem = "case-conflict" if key in lowered else ""
                lowered.add(key)
            if problem:
                self.info.special.append((f.rel, problem))
            elif not needs_copy(f, existing.get(f.rel), cfg):
                self.info.same += 1
            else:
                self.parents.add(_parent(f.rel))
                if f.size >= LIMITS[-1]:
                    self.info.large.append(f)
                else:
                    self.small.append(f)
                    q = queue_of(f.size)
                    self.hist[q][0] += 1
                    self.hist[q][1] += f.size

    def result(self, dst: Backend, cfg: ScanConfig) -> tuple[pa.Table, ScanInfo]:
        if cfg.dst_posix and not cfg.dry_run:
            for rel_dir in sorted(self.parents):
                dst.mkdir(rel_dir)
        self.info.hist = [(c, b) for c, b in self.hist]
        return to_table(self.small), self.info


def _walk(src: Backend, dst: Backend, work: Work, cfg: ScanConfig, out: _Collector) -> None:
    deadline = time.monotonic() + 10.0
    stack = list(work.dirs)
    while stack and out.info.listed < work.budget and time.monotonic() < deadline:
        rel_dir = stack.pop()
        files, dirs = src.list_dir(rel_dir)
        if cfg.single:
            files, dirs = [f for f in files if f.rel == cfg.single], []
        dirs = [d for d in dirs if not _under(d, cfg.skip, cfg)]
        dst_files = dst.list_dir(rel_dir)[0] if files else []
        out.decide(files, dst_files, cfg, tuple(dirs))
        stack.extend(dirs)
    out.info.work = [Work(dirs=tuple(stack[i:i + WALK_CHUNK]), budget=work.budget)
                     for i in range(0, len(stack), WALK_CHUNK)]


def _dst_entries(dst: Backend, files: list[FileMeta], lo: str, hi: str | None,
                 cfg: ScanConfig) -> list[FileMeta]:
    """The destination's side of a source range, by the cheapest means the store offers."""
    if dst.caps.seekable:
        return dst.list_range(lo, hi, 1 << 62)[0]
    if cfg.dst_posix:
        out: list[FileMeta] = []
        for rel_dir in sorted({_parent(f.rel) for f in files}):
            out.extend(dst.list_dir(rel_dir)[0])
        return out
    with ThreadPoolExecutor(16) as pool:
        return [m for m in pool.map(dst.head, [f.rel for f in files]) if m is not None]


def _range(src: Backend, dst: Backend, work: Work, cfg: ScanConfig, out: _Collector) -> None:
    files, more = src.list_range(work.lo, work.hi, work.budget)
    upper = files[-1].rel if more and files else work.hi
    out.decide(files, _dst_entries(dst, files, work.lo, upper, cfg), cfg)
    if more and files:
        out.info.work = [Work(lo=lo, hi=hi, ranged=True, budget=work.budget)
                         for lo, hi in pieces(files[0].rel, files[-1].rel, work.hi)]


@ray.remote(num_returns=2)
def scan_task(src: Spec, dst: Spec, work: Work, cfg: ScanConfig) -> tuple[pa.Table, ScanInfo]:
    confirm(src, dst)
    out = _Collector()
    s, d = open_backend(src), open_backend(dst)
    (_range if work.ranged else _walk)(s, d, work, cfg, out)
    confirm(src, dst)
    return out.result(d, cfg)
