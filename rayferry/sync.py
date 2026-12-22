"""Deleting by listing: what the destination has and the source lacks, once a copy has finished
(sync), or everything under a URI that the filters select (rayferry delete).

The source lacks a name only when looking for that name finds nothing. A FIFO, an archived
object or a link is there, though it was not copied; a name behind a directory that cannot be
read is unknown. Both stay. Each name is looked up again just before it is deleted, by the
dispatcher's units (worker._found), which hold deletes to what the store takes as they do copies.
"""

from __future__ import annotations

import errno
import logging
import math
import os
import stat
import unicodedata
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from typing import Any

import pyarrow as pa
import ray
from ray.exceptions import RayError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry.backends import open_backend
from rayferry.backends.base import UNVERSIONED, Backend, join, redact, shown, unsafe
from rayferry.listing import RELIST, WIDE
from rayferry.meta import FileMeta, Op, OpKind, Spec
from rayferry.roots import RootLost, confirm, local_root, sample
from rayferry.scan import (
    BUDGET,
    ScanConfig,
    Work,
    fits,
    from_table,
    pages,
    parent,
    purged,
    to_table,
    wanted,
)
from rayferry.worker import patiently

log = logging.getLogger("rayferry")
LOOKUPS = 16  # names looked up at a time
HELD = 100_000  # files to delete the driver holds at once
UNREADABLE = "a directory that cannot be read"
Unsure = dict[str, str]  # a path at the source -> why what is under it is not known


def mirror(disp: Any, max_delete: int | None, check: bool = False) -> None:
    """Delete what the source lacks, among what the filters select, and count it as removed
    (or what would be, in a dry run). A refusal is recorded as a failure, so the run says why.
    check (rayferry check): only record each as extra, whatever else happened."""
    cfg = disp.cfg if disp.cfg.files is None else ray.put(disp.cfg)  # once for all tasks
    ledger, args = disp.ledger, (disp.src.spec, disp.dst.spec, cfg)
    if not check and (ledger.counts["failed"] or not disp.plan.empty()):
        log.warning("not deleting what the source lacks: the copy did not finish cleanly")
        return
    if not check and not ledger.selected:  # an unmounted disk, a mistyped prefix or filter
        ledger.record("(mirror)", "failed",
                      "the source has no files that the filters select: nothing deleted")
        return
    count = 0
    tables: list[Any] = []
    unsure: Unsure = {}
    todo: list[Any] = [Work(dirs=("",), ranged=disp.dst.caps.seekable, budget=BUDGET)]
    try:
        for (table, _), found in _everywhere(disp, _compare, todo, args):
            if found.nested:
                ledger.record("(mirror)", "failed", "the source is inside the destination, under "
                              "another name: nothing deleted")
                return
            todo += found.work
            count += found.count
            unsure |= found.unsure
            if found.count:
                tables.append(table)  # the names stay in Ray; only their number comes here
        for rel, why in unsure.items():
            ledger.record(rel, "special", f"{why}: " + (
                "not compared, nor anything under it" if check else
                "kept at the destination, with anything under it"))
        if check:
            for ref in tables:
                found: Any = ray.get(ref)
                for rel in found["rel"].to_pylist():
                    ledger.record(rel, "extra", "only at the destination")
            return
        if max_delete is not None and count > max_delete:
            ledger.record("(mirror)", "failed", f"would delete {count:,} files, more than "
                          f"--max-delete {max_delete:,}: nothing deleted")
        elif disp.cfg.dry_run:
            ledger.counts["removed"] = count
        else:
            _delete(disp, tables)
            return
        for ref in tables:  # not deleted, but said
            table: Any = ray.get(ref)
            ledger.removed.add(*table.select(["rel"]).to_pylist())
            disp.listing.unseen.difference_update(table["rel"].to_pylist())
    except (RayError, RootLost) as exc:
        ledger.record("(mirror)", "failed",
                      f"stopped after deleting {ledger.counts['removed']:,} files: {exc}")


def purge(disp: Any, max_delete: int | None) -> None:
    """rayferry delete with --max-delete, or a dry run: list everything under the source that
    the filters select, then delete it, each file only as it was listed; or count it. Nothing
    goes until the whole listing is in, so that more than max_delete files means none at all.
    Without either, the dispatcher deletes each file as it is listed."""
    cfg = disp.cfg if disp.cfg.files is None else ray.put(disp.cfg)
    ledger, args = disp.ledger, (disp.src.spec, cfg)
    count = 0
    tables: list[Any] = []
    todo: list[Any] = [Work(dirs=("",), ranged=disp.src.caps.seekable, budget=BUDGET)]
    try:
        for (table, _), found in _everywhere(disp, _listed, todo, args):
            todo += found.work
            count += found.count
            for rel, why in found.unsure.items():
                ledger.leave(rel, why)
            if found.count:
                tables.append(table)
        if max_delete is not None and count > max_delete:
            ledger.record("(delete)", "failed", f"would delete {count:,} files, more than "
                          f"--max-delete {max_delete:,}: nothing deleted")
        elif not disp.cfg.dry_run:
            _delete(disp, tables, mirror=False)
            return
        else:
            ledger.counts["deleted"] = count
        for ref in tables:  # not deleted, but said
            table: Any = ray.get(ref)
            ledger.removed.add(*table.select(["rel"]).to_pylist())
            disp.listing.unseen.difference_update(table["rel"].to_pylist())
    except (RayError, RootLost) as exc:
        ledger.record("(delete)", "failed",
                      f"stopped after deleting {ledger.counts['deleted']:,} files: {exc}")


@ray.remote(num_returns=2)
def _listed(src: Spec, cfg: ScanConfig, work: Work) -> tuple[pa.Table, Found]:
    """List one piece of what is to be deleted (scan.purged), never the driver's marker. A local
    folder is listed only where it is the driver's: a node's own disk at that path holds other
    files."""
    confirm(src)
    s = open_backend(src)
    found, files = Found(), list[FileMeta]()
    mark = src.seen.mark if src.seen else ""
    for page in pages(s, work, cfg, found.work, s.caps.seekable or local_root(src) is not None):
        doomed, left = purged([f for f in page.files if f.rel != mark], cfg)
        files += doomed
        found.unsure.update(left)
    confirm(src)  # an unmounted folder lists as empty: what it found then is not evidence
    found.count = len(files)
    return to_table(files), found


def _everywhere(disp: Any, task: Any, todo: list[Any], args: tuple[Any, ...],
                ) -> Iterator[tuple[Any, Any]]:
    """Run a task on each item of todo, which may grow meanwhile, on the nodes that passed
    preflight, and again elsewhere if that fails. Yields its refs and its last result. WIDE at
    once on each node, as the run's own listing has while nothing waits to be copied: nothing
    else runs meanwhile. Two a node listed 100,000 keys to delete in 16 to 18 seconds, and
    sixteen in 5 to 6."""
    running: dict[Any, tuple[Any, Any, Any]] = {}
    tries: dict[Any, int] = {}
    turn = 0
    try:
        while todo or running:
            nodes = [n for n in disp.nodes.values() if n.alive]
            if not nodes:
                raise RootLost("no usable nodes are left")
            while todo and len(running) + 1 <= min(WIDE * len(nodes), disp.max_cpus or math.inf):
                item, node, turn = todo.pop(), nodes[turn % len(nodes)], turn + 1
                refs = task.options(max_retries=0, scheduling_strategy=(
                    NodeAffinitySchedulingStrategy(node.id, soft=False))).remote(*args, item)
                refs = refs if isinstance(refs, list) else [refs]
                running[refs[-1]] = refs, item, node
            ready, _ = ray.wait(list(running), num_returns=1, timeout=1.0)
            disp.tell()
            if not ready:
                continue
            ref = ready[0]
            refs, item, node = running.pop(ref)
            try:
                result = ray.get(ref)
            except RayError as exc:
                disp.lost(node, exc)
                tries[item] = tries.get(item, 0) + 1
                if tries[item] > RELIST:
                    raise
                todo.append(item)
            else:
                yield refs, result
    finally:
        for ref in running:
            ray.cancel(ref)


@dataclass
class Found:
    count: int = 0
    work: list[Work] = field(default_factory=list)
    unsure: Unsure = field(default_factory=dict)
    nested: bool = False  # the source's own marker is in here


@ray.remote(num_returns=2)
def _compare(src: Spec, dst: Spec, cfg: ScanConfig, work: Work) -> tuple[pa.Table, Found]:
    """List one piece of the destination: what there the source lacks, and what is left."""
    confirm(src, dst)
    s, d = open_backend(src), open_backend(dst)
    found, extra = Found(), list[FileMeta]()
    # Seen from the destination, what to leave out is what lies inside it. All the rest is
    # listed, whatever the filters select: the source's marker may be anywhere.
    here = replace(cfg, skip=cfg.reserved, folders=None)
    # The driver's marker at a local source, and at a local destination under the same name.
    mark, own = src.seen.mark if src.seen else "", dst.seen.mark if dst.seen else ""
    # Names are looked up one by one, or by range, or else by listing their whole directory.
    split = s.caps.seekable or local_root(src) is not None
    for page in pages(d, work, here, found.work, split):
        if mark and any(f.rel.rpartition("/")[2] == mark and f.rel != own for f in page.files):
            return to_table([]), Found(nested=True)
        have = {f.rel: f for f in page.files if not f.special and not f.rel.endswith("/")
                and wanted(f.rel, here) and fits(f, cfg)}  # folder markers stay
        odd = {rel: "not-utf8" for rel in have if shown(rel) != rel}
        gone, unsure = lacking(s, sorted(have.keys() - odd.keys()), cfg.case_insensitive)
        extra += [have[rel] for rel in gone]
        found.unsure |= unsure | odd
    still_there(s, d)
    found.count = len(extra)
    return to_table(extra), found


def undelete(disp: Any) -> None:
    """rayferry undelete: list what the source can bring back that the filters select, by
    when it was deleted for the age filters; then bring it back, or count it, in a dry run."""
    cfg = disp.cfg if disp.cfg.files is None else ray.put(disp.cfg)
    try:
        for (table, _), count in _everywhere(disp, _gone, [""], (disp.src.spec, cfg)):
            if disp.cfg.dry_run:
                disp.ledger.counts["undeleted"] = count
            else:
                _delete(disp, [table] if count else [], mirror=False, kind=OpKind.UNDELETE)
    except (RayError, RootLost) as exc:
        disp.ledger.record("(undelete)", "failed", f"stopped after bringing back "
                           f"{disp.ledger.counts['undeleted']:,} files: {exc}")


@ray.remote(num_returns=2)
def _gone(src: Spec, cfg: ScanConfig, rel_dir: str) -> tuple[pa.Table, int]:
    """What the source can bring back under rel_dir, that the filters select."""
    s = open_backend(src)
    files = [f for page in patiently(s, lambda: list(s.deleted(rel_dir))) for f in page
             if wanted(f.rel, cfg) and fits(f, cfg)]
    return to_table(files), len(files)


def _delete(disp: Any, tables: list[Any], mirror: bool = True,
            kind: OpKind = OpKind.DELETE) -> None:
    """Delete what the listing found, unless it has changed since, as ops of the dispatcher's:
    the plan counts what went (Plan._unmirrored, or Plan._deleted). Before December 2026 two
    tasks a node deleted batch after batch, with no estimate of what the store takes and deaf
    to its throttles. Or bring back what an undelete listed (Plan._undeleted)."""
    if not tables:
        return
    store, where = (disp.dst, "at the destination: ") if mirror else (disp.src, "")
    held, ledger = list[FileMeta](), disp.ledger
    for i, ref in enumerate(tables):
        files = from_table(ray.get(ref))
        disp.listing.unseen.difference_update(f.rel for f in files)  # in --files-from
        for f in files:
            if f.version is None:
                ledger.record(f.rel, "failed", f"{where}{UNVERSIONED}")
            else:
                held.append(f)
                if not mirror and kind is OpKind.DELETE:  # rayferry delete: counted done once gone
                    ledger.planned(f)
        if len(held) >= HELD or i == len(tables) - 1:
            batch = store.caps.delete_batch
            for n in range(0, len(held), batch):
                disp.plan.queues.meta.append(
                    Op(kind, spent=tuple(held[n:n + batch]), mirror=mirror))
            held = []
            disp.run([])
            if disp.stopping:
                undo = kind is OpKind.UNDELETE
                done = ledger.counts["undeleted" if undo else "removed" if mirror else "deleted"]
                ledger.record("(undelete)" if undo else "(mirror)" if mirror else "(delete)",
                              "failed", f"stopped after {'bringing back' if undo else 'deleting'}"
                              f" {done:,} files: {disp.stopping}")
                return


def still_there(src: Backend, dst: Backend) -> None:
    """Raise RootLost unless both roots are still what they were: from a source that has gone,
    everything would be missing."""
    confirm(src.spec, dst.spec)
    root = local_root(src.spec)
    if root is not None:
        there = bool(sample(root))
    elif src.caps.seekable:
        there = bool(patiently(src, src.list_range, "", None, 1)[0])
    else:
        there = patiently(src, src.stat_root) == "dir"
    if not there:
        raise RootLost(f"finds nothing at {redact(src.spec.uri)} any more")


def lacking(src: Backend, rels: list[str], fold: bool) -> tuple[list[str], Unsure]:
    """Which of these names, sorted, the source certainly has no file at; with fold, under any
    case either."""
    unsure: Unsure = {}
    root = local_root(src.spec)
    if not rels:
        gone = []
    elif root is not None:
        gone = _unlinked(root, rels, unsure)
    elif src.caps.seekable:
        gone = _unlisted(src, rels)
    else:
        there: set[str] = set()
        for rel_dir in {parent(rel) for rel in rels}:
            there.update(f.rel for f in patiently(src, src.list_dir, rel_dir)[0])
        gone = [rel for rel in rels if rel not in there]
    if gone and fold:
        folded = _Folded(src)
        gone = [rel for rel in gone if not folded.has(rel)]
    return gone, unsure


def _unlinked(root: str, rels: list[str], unsure: Unsure) -> list[str]:
    """Names with no file in a POSIX source, by looking at each one and the directories above
    it. A listing would go through links, and show an unreadable directory as an entry."""
    kinds: dict[str, str] = {}

    def look(rel: str) -> str:
        try:
            mode = os.lstat(os.path.join(root, rel)).st_mode
        except PermissionError:
            return "unreadable"
        except OSError as exc:
            if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ENAMETOOLONG):
                return "missing"
            raise
        return "dir" if stat.S_ISDIR(mode) else "link" if stat.S_ISLNK(mode) else "file"

    gone, ask = [], []
    for rel in rels:
        above = "dir"
        for top in (rel[:i] for i, c in enumerate(rel) if c == "/"):
            if top not in kinds:
                kinds[top] = look(top)
            above = kinds[top]
            if above == "link":
                unsure[top] = "a link, which is not followed"
            elif above == "unreadable":
                unsure[parent(top) or "."] = UNREADABLE
            if above != "dir":
                break
        if unsafe(rel) or above in ("missing", "file"):
            gone.append(rel)
        elif above == "dir":
            ask.append(rel)
    with ThreadPoolExecutor(LOOKUPS) as pool:
        for rel, kind in zip(ask, pool.map(look, ask), strict=True):
            if kind in ("missing", "dir"):
                gone.append(rel)
            elif kind == "unreadable":
                unsure[parent(rel) or "."] = UNREADABLE
    return gone


def _unlisted(src: Backend, rels: list[str]) -> list[str]:
    """Names not among a seekable store's keys: those between the first and the last are
    listed, up to a few times as many as are asked about, and the rest looked up singly."""
    files, more = patiently(src, src.list_range, rels[0], rels[-1], 4 * len(rels) + 1000)
    there = {f.rel for f in files}
    ask = [rels[0], *(rel for rel in rels if more and rel > files[-1].rel)]
    with ThreadPoolExecutor(LOOKUPS) as pool:
        heads = pool.map(lambda rel: patiently(src, src.head, rel), ask)
        there.update(rel for rel, meta in zip(ask, heads, strict=True) if meta is not None)
    return [rel for rel in rels if rel not in there]


def _fold(rel: str) -> str:
    return unicodedata.normalize("NFC", rel).casefold()


class _Folded:
    """The source's names as a case-insensitive destination sees them: its "README" may be the
    copy of "Readme", and deleting it would delete the only one."""

    def __init__(self, src: Backend) -> None:
        self.src = src
        self.listed: dict[str, tuple[dict[str, bool], dict[str, list[str]]]] = {}

    def _entries(self, key: str, dirs: list[str]) -> tuple[dict[str, bool], dict[str, list[str]]]:
        """What is in dirs, which all fold to key, by folded name: the files, each with whether
        it may hide a directory (a link, or one that cannot be read), and the subdirectories."""
        if key not in self.listed:
            names: dict[str, bool] = {}
            below: dict[str, list[str]] = {}
            for rel_dir in dirs:
                files, subdirs = patiently(self.src, self.src.list_dir, rel_dir)
                for f in files:
                    name = _fold(f.rel.rstrip("/") if f.special else f.rel)
                    names[name] = names.get(name, False) or bool(f.special)
                for sub in subdirs:
                    below.setdefault(_fold(sub), []).append(sub)
            self.listed[key] = names, below
        return self.listed[key]

    def has(self, rel: str) -> bool:
        *above, name = _fold(rel).split("/")
        key, dirs = "", [""]
        for part in above:
            names, below = self._entries(key, dirs)
            key = join(key, part)
            if names.get(key):  # a link, or a directory's own entry: it cannot be read
                return True
            dirs = below.get(key, [])
            if not dirs:
                return False
        names, _ = self._entries(key, dirs)
        return join(key, name) in names or key in names
