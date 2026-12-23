"""Paired scan: list the same relative range on source and destination; keep what needs work.

Each task merge-joins its own slice of both listings, so the driver never joins anything.
Seekable stores (S3, GCS) are split into key ranges by bisection; the rest are walked by
directory. Small files go back as Arrow tables, large ones as a short list.
"""

from __future__ import annotations

import fnmatch
import json
import re
import time
from bisect import bisect_right
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from itertools import groupby
from typing import NamedTuple

import pyarrow as pa
import ray

from rayferry.backends import open_backend
from rayferry.backends.base import Backend, kept_ns, ours, shown, unsafe
from rayferry.maps import kind_of, outputs
from rayferry.meta import FileMeta, Spec, past
from rayferry.packer import LIMITS, queue_of
from rayferry.roots import confirm, leads_inside, local_root
from rayferry.worker import patiently

BUDGET = 20_000  # keys one task lists before handing the rest back
FIRST = 1_000  # what the first task lists: one page, so that copying begins at once
GROW = 4  # what is handed back is listed with this many times the budget, up to BUDGET
FOLDERS = 64  # most folder names one split of a range uses, spread over those found
LEAP = 999  # keys listed at a time beside a source page: one request, on S3 and on GCS
CLOCK_SLACK = 5.0  # seconds that the clocks of two stores, and of the driver, may differ
WALK_CHUNK = 16  # directories handed to one follow-up task
SPLIT = 100_000  # entries of one directory from which several tasks list it
FEW = 8  # files looked up singly in a folder, rather than by listing it
NAMES = 1_000  # names one task looks for, of a list of files to copy
FILTERED = "it changed during the run, and the filters leave it out now"
LOW, BASE, WIDTH = 0x20, 0x7E - 0x20 + 3, 6  # printable ASCII digits for range boundaries


@dataclass(frozen=True, slots=True)
class Work:
    dirs: tuple[str, ...] = ()
    lo: str = ""  # range mode: keys k with lo < k <= hi
    hi: str | None = None
    ranged: bool = False
    budget: int = BUDGET
    names: tuple[str, ...] = ()  # range mode: only these, sorted
    rest: tuple[str, ...] = ()  # walking: of the one directory in dirs, only this part


@dataclass(frozen=True, slots=True)
class ScanConfig:
    overwrite: str  # never | if-different | always
    run_start: float  # when this run's first attempt began
    resumed: bool = False  # and this attempt is not that one
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    skip: tuple[str, ...] = ()  # what the source holds that is not data: the destination, if
    # it lies inside the source, and this run's state
    reserved: tuple[str, ...] = ()  # where nothing may be written: the source, if it lies inside
    # the destination, and this run's state
    single: str = ""  # copy only this relative path (the source root was a file)
    dry_run: bool = False
    move: bool = False
    mirror: bool = False
    purge: bool = False  # rayferry delete: what is listed is deleted, not copied
    check: bool = False  # rayferry check: pairs are compared, nothing is copied
    checksum: bool = False  # and those alike by size and listing are read at both ends
    keep_class: str = ""  # rayferry rewrite: objects in this storage class are as asked
    restore: bool = False  # rayferry restore: archived objects are planned, the rest readable
    outputs: tuple[str, str, int] | None = None  # rayferry map: suffix, swap, split, as outputs
    formats: tuple[str, ...] | None = None  # rayferry convert: the extensions it reads
    alone: bool = False  # rayferry pack, compact and unpack: what dst has has no bearing
    case_insensitive: bool = False
    dst_dirs: bool = False  # the destination's names are paths through directories
    kept_times: bool = False  # keep_mtime on a disk: its files have the times objects keep
    max_key: int = 1024
    dst_prefix_bytes: int = 0
    max_object: int = 1 << 62
    min_size: int = 0
    max_size: int | None = None
    modified_after: float = 0.0  # epoch seconds (--max-age)
    modified_before: float | None = None  # (--min-age)
    files: frozenset[str] | None = None  # --files-from: only these paths
    folders: frozenset[str] | None = None  # and the directories on the way to them


@dataclass
class ScanInfo:
    work: list[Work] = field(default_factory=list)
    large: list[FileMeta] = field(default_factory=list)
    hist: list[tuple[int, int]] = field(default_factory=lambda: [(0, 0)] * len(LIMITS))
    special: list[tuple[str, str]] = field(default_factory=list)
    listed: int = 0
    same: int = 0
    found: list[str] = field(default_factory=list)  # of --files-from, copied or not
    differ: list[tuple[str, str, str]] = field(default_factory=list)  # check: name, how, why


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


def beyond(b: Backend, last: str) -> set[str]:
    """The folders past last under each folder that holds it, one request a level, where the
    store can name them. folders_after(rel_dir, after): the folders directly under rel_dir whose
    names, ending in "/", sort after `after`, as many as one request returns. S3 and GCS have it."""
    found, rel_dir, ask = set[str](), parent(last), getattr(b, "folders_after", None)
    while ask is not None:
        found.update(patiently(b, ask, rel_dir, last))
        if not rel_dir:
            break
        rel_dir = parent(rel_dir)
    return found


def by_folder(first: str, last: str, hi: str | None,
              found: set[str]) -> list[tuple[str, str | None]]:
    """(last, hi] split as pieces() splits it, and also at the folders found past last. With keys
    numbered within folders, as in tiny/0012/0012345.bin, a page shows no density past its own
    folder, so the last piece held the rest, and one task listed it page by page while the
    others found nothing. The names only divide the range, so whatever they are, every key is
    still listed once."""
    edges = sorted({lo for lo, _ in pieces(first, last, hi)}
                   | set(few(sorted(f for f in found if f > last and (hi is None or f < hi)))))
    return list(zip(edges, [*edges[1:], hi], strict=True))


def cut_off(b: Backend, files: list[FileMeta], end: str | None,
            found: set[str] | None) -> list[str]:
    """Files of a page with a folder of the same name past where the page ends: "a", where "a/b"
    is listed by another page. A file and its folder on one page are told apart there, and these
    must be too. Only a name the end begins with can be one, and few pages hold one. found: the
    folders past the end, if they were asked for; if not, they are asked for under each name."""
    ask = getattr(b, "folders_after", None)
    if end is None or ask is None:
        return []
    near = sorted({f.rel for f in files if end.startswith(f.rel) and not f.rel.endswith("/")
                   and end[len(f.rel):len(f.rel) + 1] <= "/"})
    return [rel for rel in near
            if f"{rel}/" in (found if found is not None else patiently(b, ask, parent(rel), rel))]


def few(folders: list[str]) -> list[str]:
    """At most FOLDERS of these, evenly spread: ten thousand small folders made as many tasks,
    where a range across a hundred of them lists in a few requests."""
    return folders[::-(-len(folders) // FOLDERS)] if folders else []


def folder_first(b: Backend, work: Work, hi: str | None) -> list[str]:
    """The folders of a range that begins at a folder (or at the root), at most FOLDERS of them,
    to hand out before listing a key: a range across a whole folder tree, such as tiny/ with its
    45 folders, listed 4,000 keys before it split. Empty if the store cannot say."""
    ask = getattr(b, "folders_after", None)
    if ask is None or not (work.lo == "" or work.lo.endswith("/")):
        return []
    return few([f for f in patiently(b, ask, work.lo[:-1], work.lo) if hi is None or f < hi])


def to_table(files: list[FileMeta]) -> pa.Table:
    return pa.table({
        "rel": [f.rel for f in files],
        "size": pa.array([f.size for f in files], pa.int64()),
        "mtime": [f.mtime for f in files],
        "mtime_ns": pa.array([f.mtime_ns for f in files], pa.int64()),
        "changed": [f.changed for f in files],
        "version": [f.version for f in files],
        "type_key": [f.type_key for f in files],
        "crc32c": pa.array([f.crc32c for f in files], pa.int64()),
        "sparse": [f.sparse for f in files],
        "mode": pa.array([f.mode for f in files], pa.int32()),
        "link": pa.array([f.link for f in files], pa.bool_()),
        "attrs": [json.dumps(f.attrs) if f.attrs else "" for f in files],
    })


def from_table(table: pa.Table) -> list[FileMeta]:
    return [
        FileMeta(rel=r["rel"], size=r["size"], mtime=r["mtime"], mtime_ns=r["mtime_ns"],
                 changed=r["changed"], version=r["version"], type_key=r["type_key"],
                 crc32c=r["crc32c"], sparse=r["sparse"], mode=r["mode"], link=r["link"],
                 attrs=tuple(tuple(a) for a in json.loads(r["attrs"])) if r["attrs"] else ())
        for r in table.to_pylist()
    ]


def needs_copy(src: FileMeta, dst: FileMeta | None, cfg: ScanConfig) -> bool:
    """Whether the overwrite policy wants this file sent."""
    if dst is None or dst.special not in ("", "archived"):  # that one is there, in its own class
        return True
    if cfg.keep_class and dst.type_key.split("|")[1] == cfg.keep_class:
        return False
    if cfg.outputs is not None:  # a map's output: done, unless its source changed since
        return cfg.overwrite == "always" or (
            cfg.overwrite != "never" and src.mtime > dst.mtime + 1.0)
    if cfg.overwrite == "never":
        return False
    if cfg.overwrite == "if-size-differs":  # as aws and rclone --size-only: alike if one size
        return dst.size != src.size
    crcs = src.crc32c is not None and dst.crc32c is not None
    if dst.size != src.size or (crcs and src.crc32c != dst.crc32c):
        return True
    if cfg.resumed and dst.changed >= cfg.run_start and (
            max(src.mtime, src.changed) + CLOCK_SLACK <= dst.changed):
        return False  # written by an earlier attempt, and the source is no newer
    if cfg.overwrite == "always":
        return True
    if crcs:
        return False
    return src.mtime > dst.mtime + 1.0  # the source changed after the destination was written


def differs(src: FileMeta, dst: FileMeta | None) -> tuple[str, str]:
    """rayferry check: ("missing" or "different", why), or ("", "") for a pair alike by what the
    listings say: size, and CRC32C where both stores list one."""
    if dst is None or dst.special not in ("", "archived"):
        return "missing", "not at the destination"
    if dst.size != src.size:
        return "different", f"{src.size:,} bytes at the source, {dst.size:,} at the destination"
    if src.crc32c is not None and dst.crc32c is not None and src.crc32c != dst.crc32c:
        return "different", (f"CRC32C {src.crc32c:08x} at the source, {dst.crc32c:08x} at the "
                             "destination")
    return "", ""


def _ours(rel: str) -> bool:
    """rayferry's own marker and temporary files, which are never copied."""
    return ours(rel.rpartition("/")[2])


def _key(rel: str, cfg: ScanConfig) -> str:
    """A name as the destination tells it from others."""
    return rel.lower() if cfg.case_insensitive else rel


def _under(rel: str, tops: tuple[str, ...], cfg: ScanConfig) -> bool:
    """Whether rel is one of these paths or below one."""
    if cfg.case_insensitive:
        rel, tops = rel.lower(), tuple(top.lower() for top in tops)
    return any(rel == top or rel.startswith(f"{top}/") for top in tops)


def wanted(rel: str, cfg: ScanConfig) -> bool:
    if _ours(rel) or _under(rel, cfg.skip, cfg):
        return False
    if cfg.single and rel != cfg.single:
        return False
    if cfg.files is not None and rel not in cfg.files:
        return False
    if cfg.include and not any(fnmatch.fnmatchcase(rel, p) for p in cfg.include):
        return False
    if cfg.formats is not None and kind_of(rel)[0] not in cfg.formats:
        return False  # rayferry convert leaves what it does not read alone, as a filter does
    return not any(fnmatch.fnmatchcase(rel, p) for p in cfg.exclude)


def fits(f: FileMeta, cfg: ScanConfig) -> bool:
    """The size and age filters."""
    return (cfg.min_size <= f.size and (cfg.max_size is None or f.size <= cfg.max_size)
            and f.mtime >= cfg.modified_after
            and (cfg.modified_before is None or f.mtime <= cfg.modified_before))


def reaches(rel_dir: str, cfg: ScanConfig) -> bool:
    """Whether the filters could select a file below a folder that cannot be listed to see."""
    if rel_dir == ".":  # the root
        return True
    if _under(rel_dir, cfg.skip, cfg) or (cfg.folders is not None and rel_dir not in cfg.folders):
        return False
    if any(fnmatch.fnmatchcase(f"{rel_dir}/\0", p) for p in cfg.exclude):  # all that is in it
        return False
    begin = [re.split(r"[*?[]", p, maxsplit=1)[0] for p in cfg.include]
    return not begin or any(b.startswith(f"{rel_dir}/") or f"{rel_dir}/".startswith(b)
                            for b in begin)


def purged(files: list[FileMeta], cfg: ScanConfig) -> tuple[list[FileMeta], list[tuple[str, str]]]:
    """rayferry delete: of a page, the files to delete, which the filters select, and those it
    leaves, with why. An archived object is deleted as any other; a link (never what it leads
    to), a FIFO and the like stay, and a folder that cannot be read is all left."""
    doomed, left = list[FileMeta](), list[tuple[str, str]]()
    for f in files:
        if f.special and f.rel.endswith("/"):  # a folder whose files are not listed
            if reaches(f.rel.rstrip("/"), cfg):
                left.append((f.rel, f.special))
        elif wanted(f.rel, cfg) and fits(f, cfg):
            if f.special and f.special != "archived":
                left.append((f.rel, f.special))
            else:
                doomed.append(f)
    return doomed, left


def refused(f: FileMeta, cfg: ScanConfig) -> str:
    """Why a file that has changed since it was listed is not to be copied any more, or ""."""
    return _problem(f, cfg, set()) or ("" if fits(f, cfg) else FILTERED)


def covers(rel: str, size: int, cfg: ScanConfig) -> bool:
    """Whether the filters take in a file known only by name and size. Not if they ask its age."""
    return (wanted(rel, cfg) and cfg.min_size <= size
            and (cfg.max_size is None or size <= cfg.max_size)
            and not cfg.modified_after and cfg.modified_before is None)


def _problem(f: FileMeta, cfg: ScanConfig, dirs: set[str]) -> str:
    if f.special:
        return f.special
    if shown(f.rel) != f.rel:
        return "not-utf8"  # Arrow tables cannot hold it, nor can object stores
    if cfg.dst_dirs and unsafe(f.rel):
        return "unsafe-name"
    if _under(f.rel, cfg.reserved, cfg):
        return "reserved"
    if f.size > cfg.max_object:
        return "too-large"
    if cfg.dst_prefix_bytes + len(f.rel.encode()) > cfg.max_key or (
            cfg.dst_dirs and any(len(part.encode()) > 255 for part in f.rel.split("/"))):
        return "name-too-long"
    if cfg.dst_dirs and (f.rel.endswith("/") or _key(f.rel, cfg) in dirs):
        return "file-dir-conflict"  # a key that is also a prefix ("a" and "a/b"), or is named
        # like one and holds data
    return ""


def parent(rel: str) -> str:
    return rel.rpartition("/")[0]


class _Collector:
    def __init__(self) -> None:
        self.small: list[FileMeta] = []
        self.info = ScanInfo()
        self.parents: set[str] = set()

    def decide(self, src: list[FileMeta], dst: list[FileMeta], cfg: ScanConfig,
               subdirs: tuple[str, ...] = ()) -> None:
        existing = {f.rel: f for f in dst}
        dirs = {_key(d, cfg) for d in subdirs}
        if cfg.dst_dirs:
            for f in src:
                parts = _key(f.rel, cfg).split("/")
                dirs.update("/".join(parts[:i]) for i in range(1, len(parts)))
        lowered: set[str] = set()
        outs: set[str] = set()  # a map's outputs' names
        self.info.listed += sum(not _ours(f.rel) for f in src)
        if cfg.files is not None:
            self.info.found += [f.rel for f in src if f.rel in cfg.files]
        if cfg.purge:
            doomed, left = purged(src, cfg)
            self.info.special += left
            for f in doomed:
                (self.info.large if f.size >= LIMITS[-1] else self.small).append(f)
            return
        for f in sorted(src, key=lambda m: m.rel):
            if f.special and f.rel.endswith("/"):  # a folder whose files are not listed
                if reaches(f.rel.rstrip("/"), cfg):
                    self.info.special.append((f.rel, f.special))
                continue
            if not wanted(f.rel, cfg):
                continue
            if cfg.dst_dirs and f.rel.endswith("/") and not f.size and not unsafe(f.rel):
                self.parents.add(f.rel.rstrip("/"))  # a folder's marker
                continue
            if not fits(f, cfg):
                continue
            if cfg.restore:
                if f.special == "archived":
                    self.small.append(f)
                else:  # readable already, or nothing a restore makes readable (a FIFO)
                    self.info.same += 1
                continue
            problem = _problem(f, cfg, dirs)
            if not problem and cfg.case_insensitive:
                key = f.rel.lower()
                problem = "case-conflict" if key in lowered else ""
                lowered.add(key)
            if not problem and cfg.outputs is not None:  # a.csv and a.json, both to a.parquet
                made = outputs(f.rel, f.size, *cfg.outputs)
                problem = "output-name-conflict" if outs.intersection(made) else ""
                outs.update(made)
            if problem:
                self.info.special.append((f.rel, problem))
            elif cfg.check and not self._to_read(f, existing.get(f.rel), cfg):
                continue
            elif not cfg.check and not needs_copy(f, existing.get(f.rel), cfg):
                self.info.same += 1
            else:
                self.parents.add(parent(f.rel))
                if f.size >= LIMITS[-1]:
                    self.info.large.append(f)
                else:
                    self.small.append(f)

    def _to_read(self, f: FileMeta, dst: FileMeta | None, cfg: ScanConfig) -> bool:
        """rayferry check: whether to read this pair at both ends. Otherwise the listings
        settled it, alike or not."""
        how, why = differs(f, dst)
        if how:
            self.info.differ.append((f.rel, how, why))
            return False
        if cfg.checksum and (f.crc32c is None or dst is None or dst.crc32c is None):
            return True
        self.info.same += 1
        return False

    def result(self, dst: Backend, cfg: ScanConfig) -> tuple[pa.Table, ScanInfo]:
        info, blocked = self.info, dict[str, str]()
        # Not for pack, compact and unpack, whose outputs are not in their files' folders: each
        # makes the folders it writes into.
        if cfg.dst_dirs and not cfg.dry_run and not cfg.check and not cfg.alone:
            for rel_dir in sorted(self.parents):
                try:
                    dst.mkdir(rel_dir)
                except (FileExistsError, NotADirectoryError):  # a file has its name, or one above:
                    blocked[rel_dir] = "file-dir-conflict"  # listed elsewhere, or there before
                except PermissionError:
                    blocked[rel_dir] = "cannot-make-folder"
        if blocked:
            info.special += [(f.rel, blocked[parent(f.rel)]) for f in (*self.small, *info.large)
                             if parent(f.rel) in blocked]
            self.small = [f for f in self.small if parent(f.rel) not in blocked]
            info.large = [f for f in info.large if parent(f.rel) not in blocked]
        hist = [[0, 0] for _ in LIMITS]
        for f in self.small:
            q = queue_of(f.size)
            hist[q][0] += 1
            hist[q][1] += f.size
        info.hist = [(c, b) for c, b in hist]
        return to_table(self.small), info


class Page(NamedTuple):
    files: list[FileMeta]
    dirs: list[str]  # walking: the subdirectories; by range: files named as folders past it
    at: str = ""  # walking: the directory
    part: bool = False  # walking: only some of its files, perhaps of very many


def starts(b: Backend, cfg: ScanConfig) -> list[Work]:
    """Where to begin listing a store, for what the filters can select in it."""
    # A folder at a time, too, where case does not count: two names that differ only in case, or
    # folders above them that do, are then found side by side.
    if not b.caps.seekable or cfg.case_insensitive:
        return [Work(dirs=("",), budget=FIRST)]
    if cfg.single:  # just the keys around that name
        return [Work(lo=cfg.single[:-1], hi=cfg.single, ranged=True)]
    if cfg.files is None:
        return [Work(lo=lo, hi=hi, ranged=True, budget=FIRST) for lo, hi in _spans(cfg)]
    names = sorted(n for n in cfg.files if shown(n) == n  # others no key can be
                   and len(f"{b.prefix}/{n}".encode()) <= b.caps.key_limit)
    return [Work(names=tuple(names[i:i + NAMES]), ranged=True)
            for i in range(0, len(names), NAMES)]


def _spans(cfg: ScanConfig) -> list[tuple[str, str | None]]:
    """The ranges of keys that hold every name the include patterns can match: those that begin
    with each pattern's fixed beginning, or all keys where a pattern begins with a wildcard.
    --include 'test_0000*' in a folder of 100,000 listed all of them to find 10,000: 10 s."""
    begins = sorted({re.split(r"[*?[]", p, maxsplit=1)[0] for p in cfg.include})
    if not begins or not begins[0]:
        return [("", None)]
    kept = [b for i, b in enumerate(begins) if not any(b.startswith(a) for a in begins[:i])]
    spans: list[tuple[str, str | None]] = []
    lo = ""
    for b in kept:
        hi = past(b)
        spans.append((max(_before(b), lo), hi))
        if hi is None:
            break
        lo = hi  # where the last one ended: no key is listed twice
    return spans


def pages(b: Backend, work: Work, cfg: ScanConfig, left: list[Work],
          split: bool = True) -> Iterator[Page]:
    """List a piece of work up to its budget, one directory or one range of keys at a time,
    and add what remains of it to left. split: a huge directory need not come as one page.

    The first piece lists one page (or, walking, folders up to that many names, each whole), and
    what it hands back lists with ever larger budgets: while it listed 20,000 keys, 4 to 5
    seconds of S3 pages, no copying could begin."""
    more_budget = min(BUDGET, work.budget * GROW)
    if work.names:
        yield Page(_among(b, "", list(work.names)), [])
        return
    if cfg.single and not work.ranged:  # its directory may hold millions of others
        found = patiently(b, b.head, cfg.single)
        yield Page([found] if found else [], [], part=True)
        return
    if work.ranged:
        if folders := ([] if cfg.single else folder_first(b, work, work.hi)):
            # Handed back, so with more budget: a folder of exactly one budget of keys filled it,
            # could not tell it had ended, and split what was left into tasks that found nothing.
            left += [Work(lo=lo, hi=hi, ranged=True, budget=more_budget)
                     for lo, hi in zip(folders, [*folders[1:], work.hi], strict=True)]
            work = replace(work, hi=folders[0])  # what lies before the first of them
        files, more = patiently(b, b.list_range, work.lo, work.hi, work.budget)
        found = beyond(b, files[-1].rel) if more else None
        if found is not None:
            left += [Work(lo=lo, hi=hi, ranged=True, budget=more_budget)
                     for lo, hi in by_folder(files[0].rel, files[-1].rel, work.hi, found)]
        named = cfg.dst_dirs and not cfg.single  # only where a folder and a file share a name
        yield Page(files, cut_off(b, files, files[-1].rel if more else work.hi, found) if named
                   else [])
        return
    stack, listed, deadline = list(work.dirs), 0, time.monotonic() + 10.0
    rest = work.rest
    while stack and listed < work.budget and time.monotonic() < deadline:
        at = stack.pop()
        files, dirs, more = patiently(b, b.list_some, at, rest, SPLIT if split else 1 << 62)
        left += [Work(dirs=(at,), budget=more_budget, rest=part) for part in more]
        dirs = [d for d in dirs if not _under(d, cfg.skip, cfg)
                and (cfg.folders is None or d in cfg.folders)]
        if cfg.case_insensitive:
            first: dict[str, str] = {}
            twins = {d for d in sorted(dirs) if first.setdefault(d.lower(), d) != d}
            files = files + [FileMeta(f"{d}/", 0, special="case-conflict") for d in sorted(twins)]
            dirs = [d for d in dirs if d not in twins]
        yield Page(files, dirs, at, part=bool(rest or more))
        rest = ()
        listed += len(files)
        stack.extend(dirs)
    left += [Work(dirs=tuple(stack[i:i + WALK_CHUNK]), budget=more_budget)
             for i in range(0, len(stack), WALK_CHUNK)]


def _beside(dst: Backend, page: Page, work: Work, cfg: ScanConfig) -> list[FileMeta]:
    """The destination's side of a source page, by the cheapest means the store offers. Files
    that cannot be written there are only reported: looking for some of their names fails."""
    if cfg.purge:  # a delete writes nothing
        return []
    if cfg.alone:  # each output is of many files, or many of one: its run looks for it
        return []
    files = {f.rel: f for f in page.files if wanted(f.rel, cfg) and not _problem(f, cfg, set())}
    rels = sorted(files)
    if not rels:
        return []
    if cfg.outputs is None:
        return _found(dst, page, work.ranged, work.lo, rels)
    # A map's outputs, under their sources' names: a file is done once all of its outputs are
    # there, as old as the oldest. They need not sort as their sources do.
    made = {rel: outputs(rel, files[rel].size, *cfg.outputs) for rel in rels}
    named = {out: rel for rel, outs in made.items() for out in outs}
    there: dict[str, list[FileMeta]] = {}
    for f in _found(dst, page, work.ranged, "", sorted(named)):
        if f.rel in named:
            there.setdefault(named[f.rel], []).append(f)
    return [replace(got[0], rel=rel, size=sum(f.size for f in got),
                    mtime=min(f.mtime for f in got))
            for rel, got in there.items() if len(got) == len(made[rel])]


def _found(dst: Backend, page: Page, ranged: bool, lo: str, rels: list[str]) -> list[FileMeta]:
    """Which of these names, sorted, the destination has."""
    if not ranged and not page.part:
        return patiently(dst, dst.list_dir, page.at)[0]
    if dst.caps.seekable:
        return _among(dst, lo, rels)
    n = len(rels) // 16 + 1
    with ThreadPoolExecutor(16) as pool:
        found = pool.map(lambda i: _look(dst, rels[i:i + n]), range(0, len(rels), n))
        return [f for part in found for f in part]


def _before(name: str) -> str:
    """Something that sorts before this name, with little or nothing between the two. Never
    longer than a key can be."""
    head, last = name[:-1], name[-1:]
    return f"{head}{chr(ord(last) - 1)}~" if " " < last <= "~" and len(name) < 200 else head


def _among(dst: Backend, lo: str, rels: list[str]) -> list[FileMeta]:
    """Which of these names, sorted and all after lo, a store listed by key range has. What
    lies between two of them is leapt over once it fills a request."""
    out: list[FileMeta] = []
    asked, i, more = set(rels), 0, True
    while more and i < len(rels):
        files, more = patiently(dst, dst.list_range, max(lo, _before(rels[i])), rels[-1], LEAP)
        out += [f for f in files if f.rel in asked]
        if files:
            lo = files[-1].rel
            i = bisect_right(rels, lo)
    return out


def _look(dst: Backend, rels: list[str]) -> list[FileMeta]:
    """Which of these files, sorted, are there, each looked up by name: its folder may hold
    millions of others. A folder that is not there is looked for once."""
    out: list[FileMeta] = []
    for at, group in groupby(rels, parent):
        names, there = list(group), False
        asked = set(names)
        if not dst.caps.dirs and len(names) > FEW:  # a folder is no more than what is in it
            files, _, more = patiently(dst, dst.list_some, at, (), LEAP)
            if not more:
                out += [f for f in files if f.rel in asked]
                continue
        for rel in names:
            try:
                found = patiently(dst, dst.head, rel)
            except PermissionError:
                found = FileMeta(rel, 0, special="permission-denied")
            if found is not None:
                out.append(found)
            elif dst.caps.dirs and not there and patiently(dst, dst.head, at) is None:
                break
            there = True
    return out


def _kept_times(src: Backend, files: list[FileMeta], there: list[FileMeta]) -> list[FileMeta]:
    """keep_mtime: a file on the disk has the time its object kept, older than the object's own,
    so the object looks newer. Those that look newer at the same size are asked for the time they
    keep, one request each, and compared by it."""
    at = {f.rel: f for f in there}
    ask = [f for f in files if (d := at.get(f.rel)) is not None and d.size == f.size
           and f.mtime > d.mtime + 1.0]
    if not ask:
        return files
    with ThreadPoolExecutor(16) as pool:
        heads = dict(zip((f.rel for f in ask), pool.map(
            lambda f: patiently(src, src.head, f.rel), ask), strict=True))
    out = []
    for f in files:
        head = heads.get(f.rel)
        ns = kept_ns(head.attrs) if head is not None else None
        out.append(f if ns is None else replace(f, mtime=ns / 1e9, mtime_ns=ns))
    return out


def scan(src: Spec, dst: Spec, work: Work, cfg: ScanConfig) -> tuple[pa.Table, ScanInfo]:
    """List a piece of work and decide what to do with each file: what scan_task runs on a
    node, and a node's probe for the first page."""
    confirm(src, dst)
    out = _Collector()
    s, d = open_backend(src), open_backend(dst)
    root = local_root(src)
    # Where only pages in turn can be asked for at both ends, as between two Azure containers,
    # to look each file up would take longer than to list all of the directory at each.
    split = (s.caps.dirs or d.caps.dirs or d.caps.seekable) and not cfg.case_insensitive
    for page in pages(s, work, cfg, out.info.work, split):
        files = page.files
        if cfg.move and root is not None:  # moving its target away would break the link
            files = [replace(f, special="link-into-source") if (
                f.link and leads_inside(root, f.rel)) else f for f in files]
        there = _beside(d, page, work, cfg)
        if cfg.kept_times:
            files = _kept_times(s, files, there)
        out.decide(files, there, cfg, tuple(page.dirs))
    confirm(src, dst)
    return out.result(d, cfg)


scan_task = ray.remote(num_returns=2)(scan)
