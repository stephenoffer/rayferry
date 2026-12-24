"""The work left: queued files, open multipart uploads, retries and deletes after a move."""

from __future__ import annotations

import heapq
import logging
import math
import os
import time
from collections import deque
from collections.abc import Callable
from dataclasses import replace
from typing import Any, cast

import pyarrow as pa

from rayferry.backends.base import CHANGED, MISREAD, UNVERSIONED, Backend, GiB, put_on_write
from rayferry.crc import crc32c_combine
from rayferry.ledger import Ledger, Rows
from rayferry.maps import parts
from rayferry.meta import (
    AGAIN,
    BATCHED,
    NO_COPY,
    RESTORING,
    STILL_THERE,
    FileMeta,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Scope,
)
from rayferry.packer import (
    CHECK_PIECE,
    LIMITS,
    MAP_MOST,
    MAPS,
    OP_BYTES,
    Large,
    Queues,
    Route,
    footprint,
    part_size,
    weight,
)
from rayferry.roots import local_root
from rayferry.shards import Group, compact_groups, pack_groups
from rayferry.state import State
from rayferry.worker import retry_delay

log = logging.getLogger("rayferry")
MAX_TRIES = 3
TOO_BIG = ("over 1 GiB: map reads each file whole, and more than a unit's memory holds "
           "would take a node to itself")
MAX_LOSSES = 10  # the same for tries that ended with their node, or without valid credentials,
# which say little of the file
COPY_WHOLE = GiB  # server-side copies above this use ranged part copies when the store can
_WHOLE = (OpKind.FILE, OpKind.COPY, OpKind.RENAME, OpKind.STREAM)
_AGAIN = (Outcome.RETRY, Outcome.LOST, Outcome.DENIED)


class Plan:
    def __init__(self, route: Route, src: Backend, state: State, ledger: Ledger, move: bool,
                 verify: bool, covers: Callable[[str, int], bool] = lambda rel, size: True,
                 refused: Callable[[FileMeta], str] = lambda f: "", listed: bool = False,
                 ) -> None:
        self.covers = covers  # whether this run's filters take in a file of this name and size
        self.refused = refused  # why one that has changed is not to be copied any more, or ""
        self.listed = listed  # what is deleted goes in removed.parquet: rayferry delete
        # rayferry check and hash: of each file being read, its pieces left, and those done
        self.pieces: dict[str, tuple[list[int], list[tuple[int, int, OpResult]]]] = {}
        self.hashes = Rows("rel", "size", "mtime", "version", *dict.fromkeys(
            ("crc32c", *route.algos)), types={"size": pa.int64(), "mtime": pa.float64()})
        # rayferry map: a row a file done, with its output's name or what the function returned
        self.results = Rows("rel", "size", "mtime", "version", "output", "result",
                            types={"size": pa.int64(), "mtime": pa.float64()})
        # Of the files of a map that writes nothing, those an earlier attempt of this run
        # finished; of unpack's archives, those any earlier run of this job unpacked, each
        # looked for again by its last file: no listing would find what they left.
        self.done = {row["rel"]: row for row in state.read_table("results.parquet")} if (
            (state.resumed or state.again) and (job := route.map) is not None and not job.gather
            and (job.unpacks or (state.resumed and not job.writes))) else {}
        self.looking: dict[str, dict[str, Any]] = {}  # those rows, while their file is looked for
        # rayferry pack and compact: the files, until all are listed and can be grouped; then
        # each shard's files and where they begin, for index.parquet
        self.gathered: list[FileMeta] = []
        self.layout: dict[str, Group] = {}
        self.index = Rows("rel", "shard", "offset", "size",
                          types={"offset": pa.int64(), "size": pa.int64()})
        self.route, self.src, self.state, self.ledger = route, src, state, ledger
        self.move, self.verify = move, verify
        self.queues = Queues()
        self.waiting: list[tuple[int, str, FileMeta]] = []  # large files not yet started
        self.waiting_bytes = 0
        self.streams: deque[Op] = deque()
        self.deletes: list[FileMeta] = []  # sources whose copies are done
        self.owed = dict(state.deletes) if move else {}  # and those from an earlier attempt
        self.tries: dict[tuple[str, int, Outcome], int] = {}  # by path, part and how it ended
        self.worked = 0  # ops done
        self.ordered = True  # the queues' files are largest first, as listed so far
        self.denied: dict[tuple[str, int, Outcome], int] = {}  # that, when last refused
        # Source look-ups to try again: when, which attempt, when the first began, the file.
        self.lookups: list[tuple[float, int, float, FileMeta]] = []

    def waits(self) -> bool:
        """Whether files wait to be copied. Deletes do not count: they wait for a full batch."""
        return bool(not self.queues.empty() or self.waiting or self.streams or self.lookups)

    def empty(self) -> bool:
        return not self.waits() and not self.deletes and not self.gathered

    def to_delete(self) -> int:
        """Files waiting to be deleted, batched or not."""
        return len(self.deletes) + sum(len(op.spent) for op in self.queues.meta
                                       if op.kind is OpKind.DELETE)

    # -- adding work -------------------------------------------------------------------------

    def whole_kind(self) -> OpKind:
        r = self.route
        return OpKind.RENAME if r.rename else (OpKind.COPY if r.copy else OpKind.FILE)

    def add(self, files: list[FileMeta], count: bool = True) -> None:
        r, self.ordered = self.route, False
        for f in files:
            if count:
                self.ledger.planned(f)
            if r.job == "restore":
                self.queues.push(Op(OpKind.RESTORE, f))
                continue
            if r.job == "delete":  # as it is listed, in batches as a move's sources are
                if f.version is None:
                    self.ledger.settled(f, "failed", UNVERSIONED)
                else:
                    self.deletes.append(f)
                continue
            if r.job in MAPS:
                self._add_map(f)
                continue
            if r.job != "copy":
                self._add_read(f)
                continue
            if self.owed.pop(f.rel, None) is not None:  # its copy is not good, then
                self.state.settled(f.rel)
            whole = r.rename or (r.copy and (f.size <= COPY_WHOLE or not r.caps.copy_part))
            if f.size < LIMITS[-1] or whole:  # big files that cannot be split start first
                # A rename would move the link itself: copy what it names, then delete the link.
                kind = OpKind.COPY if r.rename and f.link else self.whole_kind()
                self.queues.push(Op(kind, f), front=f.size >= LIMITS[-1])
            elif not r.copy and not r.caps.multipart:
                self.streams.append(Op(OpKind.STREAM, f))
            else:
                self._add_large(f)

    def _add_read(self, f: FileMeta) -> None:
        """A file to check or hash: read whole, or in pieces that run side by side. A hash is
        read whole for digests made only in order, and not at all for a CRC32C listed, or for
        no digests: an inventory."""
        algos = self.route.algos
        if self.route.job == "hash" and (algos in ((), ("crc32c",)) and (
                not algos or f.crc32c is not None)):
            self._hashed(f, [])
            return
        step = CHECK_PIECE if self.route.job == "check" or algos == ("crc32c",) else f.size
        starts = range(0, f.size, step) if f.size else range(1)
        self.pieces[f.rel] = ([len(starts)], [])
        kind = OpKind.CHECK if self.route.job == "check" else OpKind.HASH
        for start in starts:
            self.queues.push(Op(kind, f, start, min(start + step, f.size), algos=algos))

    def _add_map(self, f: FileMeta) -> None:
        """A file to give to a map's function: whole, or a line file in parts that run side by
        side. A Lambda function is given an object of any size, and so is unpack an archive,
        which it streams."""
        job = self.route.map
        assert job is not None
        row = self.done.pop(f.rel, None)
        if row and (row["size"], row["mtime"], row["version"]) == (f.size, f.mtime, f.version):
            if job.unpacks:  # left only while the last file it wrote is there
                if row["output"]:  # else an empty archive, or a row of an older Rayferry
                    self.looking[f.rel] = row
                    self.queues.push(Op(OpKind.MAP, f, attrs=(("there", row["output"]),),
                                        check=True))
                    return
            else:
                self._same(f, row)
                return
        if job.gather:  # its group is made in memory, as a map's file is read
            owed = self.owed.pop(f.rel, None)
            if owed is not None and list(owed) == [f.version, f.size]:
                # In an output an earlier attempt wrote, which stopped before deleting it.
                self.ledger.planned(f, -1)
                self.ledger.counts["same"] += 1
                self._spend(f)
            elif f.size > MAP_MOST:
                self.ledger.settled(f, "failed", TOO_BIG)
            else:
                self.gathered.append(f)
            return
        n = parts(f.rel, f.size, job.split)
        if n:
            self.pieces[f.rel] = ([n], [])
            for i in range(n):
                self.queues.push(Op(OpKind.MAP, f, i * job.split, min((i + 1) * job.split, f.size),
                                    part=i))
        elif self.route.job != "lambda" and not job.unpacks and f.size > MAP_MOST:
            self.ledger.settled(f, "failed", TOO_BIG)
        else:
            self.queues.push(Op(OpKind.MAP, f))

    def report(self, stopped: bool) -> bytes:
        """results.parquet. A run that stopped keeps the rows it had yet to come to, or to look
        for: done before, they stay done for its next attempt."""
        if stopped:
            self.results.add(*self.done.values(), *self.looking.values())
        return self.results.parquet()

    def _same(self, f: FileMeta, row: dict[str, Any]) -> None:
        """Done by an earlier attempt or run: its row stays in results.parquet."""
        self.results.add(row)
        self.ledger.planned(f, -1)
        self.ledger.counts["same"] += 1

    def all_listed(self, cpus: float = 0.0) -> None:
        """Every file is listed: rayferry pack and compact group them, an op a group. Once less
        waits than runs, the largest go first: sooner, the big files of a size class went
        together, then its small ones, and what limits each, a card then a store, was busy in
        turn. A copy of small files took half as long again. So do they once the largest would
        take half the time left, or more, at the most one op goes: a core, or a connection, of
        which fewer than the `cpus` there are fill a card. A function on files of 16-256 MiB at
        20 MB/s a core sent its largest from halfway, and they ran 15-20 s past the rest. Ops
        side by side instead of CPUs sorted a copy of 1-16 MB files on 8 nodes halfway through,
        and took it from 96% of what the hardware allows to 91%."""
        job, q = self.route.map, self.queues
        if job is not None and job.gather and self.gathered:
            for g in (pack_groups(self.gathered, job.target, job.name) if job.gather == "pack"
                      else compact_groups(self.gathered, job.target, job.name, unique=self.move)):
                out = FileMeta(g.rel, sum(m.size for m in g.members),
                               mtime=max(m.mtime for m in g.members))  # what it reads, and when
                if g.offsets:
                    self.layout[g.rel] = g
                q.push(Op(OpKind.MAP, out, members=g.members,
                          attrs=(("last", "1"),) if g.last else ()))
            self.gathered = []
        left = self.ledger.remaining()
        if not self.ordered and (self.unsent() < 0.5 * left or
                                 (q.most + OP_BYTES) * cpus > 0.5 * left):
            q.longest_first()
            self.ordered = True

    def unsent(self) -> float:
        """The work not yet sent, weighed as the ledger weighs what is not done: a file's bytes,
        and OP_BYTES more; a large file open, its share of that left to carve; a group as
        packer.weight says."""
        q = self.queues
        return (q.weight + self.waiting_bytes + OP_BYTES * len(self.waiting)
                + sum(lg.remaining * (1 + OP_BYTES / lg.meta.size) for lg in q.open.values())
                + sum(map(weight, self.streams)) + sum(f.size + OP_BYTES for *_, f in self.lookups))

    def _add_large(self, f: FileMeta) -> None:
        old = self.state.uploads.get(f.rel)
        if old and self._usable(old, f):
            large = Large(f, upload_id=old["upload_id"],
                          attrs=tuple((k, v) for k, v in old.get("attrs", [])))
            large.parts = {int(n): (s, e) for n, (s, e) in old["parts"].items()}
            large.done = {int(n): (etag, crc) for n, (etag, crc) in old["done"].items()}
            large.redo = sorted((n for n in large.parts if n not in large.done), reverse=True)
            large.offset = max((e for _, e in large.parts.values()), default=0)
            large.resumed = sum(e - s for n, (s, e) in large.parts.items() if n in large.done)
            self.ledger.resumed_bytes += large.resumed
            self.queues.open[f.rel] = large
            self.queues.reheap(f.rel)
            self._after_part(large)
            return
        if old:
            self._abort(f, old["upload_id"])
        heapq.heappush(self.waiting, (-f.size, f.rel, f))
        self.waiting_bytes += f.size

    def _usable(self, old: dict[str, Any], f: FileMeta) -> bool:
        """Whether an upload left open can go on: it is of this very version of the file, was
        made as this run would make it, and its parts follow on from each other. Not one to a
        local disk: its parts went to the disk by range, which a power loss or a kernel crash
        can undo after they were recorded as done, and the file would be placed with holes."""
        if self.route.dst_ep.startswith("file://") and not self.route.dst_net:
            return False
        crcs = any(crc is not None for _, crc in old["done"].values())  # 0.1 did not say
        ends = 0
        for i, (n, (start, end)) in enumerate(sorted((int(n), r) for n, r in old["parts"].items())):
            if (n, start) != (i + 1, ends):
                return False
            ends = end
        return (f.version is not None and (old["version"], old["size"]) == (f.version, f.size)
                and ends <= f.size and old.get("crc", crcs) == self.verify
                and old.get("made_with", self.state.made_with) == self.state.made_with)

    def open_uploads(self, limit: int, memory: float = math.inf) -> None:
        """Start the largest waiting files while fewer than `limit` uploads have bytes left to
        send. Those that only wait for their last parts do not count: 16 of them once kept
        eight nodes waiting, again and again, through a copy of 640 files of 17 GB. A file whose
        parts would not fit in `memory`, the most any node has, fails."""
        ready = sum(large.remaining > 0 for large in self.queues.open.values())
        while self.waiting and ready < limit:
            _, rel, f = heapq.heappop(self.waiting)
            self.waiting_bytes -= f.size
            part = part_size(f.size, 0, 1, self.route.caps)
            if not self.route.copy and footprint(1, part) > memory:
                self.ledger.settled(f, "failed", (
                    f"the destination takes this file only in parts of at least {part / GiB:.1f} "
                    "GiB, and no node has the memory for one"))
                continue
            self.queues.open[rel] = Large(f)
            self.queues.meta.append(Op(OpKind.START, f))
            ready += 1

    def finish_earlier(self, batch: int) -> None:
        """Once everything is listed: what earlier attempts left undone that the listing did
        not bring up again. Files this run's filters leave out wait for a run without them."""
        for upload_id, rel in self.state.aborts.items():
            self.queues.meta.append(Op(OpKind.ABORT, FileMeta(rel, 0), upload_id=upload_id))
        for rel, old in list(self.state.uploads.items()):
            if rel not in self.queues.open and self.covers(rel, old["size"]):
                self._abort(FileMeta(rel, old["size"]), old["upload_id"])
        spent = [FileMeta(rel, size, version=version) for rel, (version, size) in
                 self.owed.items() if self.covers(rel, size)]
        for i in range(0, len(spent), batch):
            self.queues.meta.append(Op(OpKind.DELETE, spent=tuple(spent[i:i + batch]), check=True))
        self.owed.clear()

    def flush_deletes(self, batch: int, final: bool) -> None:
        while len(self.deletes) >= batch or (final and self.deletes):
            spent, self.deletes = self.deletes[:batch], self.deletes[batch:]
            self.queues.meta.append(Op(OpKind.DELETE, spent=tuple(spent)))

    def _abort(self, f: FileMeta, upload_id: str) -> None:
        self.state.aborting(f.rel, upload_id)
        self.state.upload_closed(f.rel)
        self.queues.meta.append(Op(OpKind.ABORT, f, upload_id=upload_id))

    # -- outcomes ----------------------------------------------------------------------------

    def unit_failed(self, ops: list[Op], detail: str, lost: bool = False) -> None:
        for i, op in enumerate(ops):
            self.outcome(op, OpResult(i, Outcome.LOST if lost else Outcome.RETRY, detail))

    def outcome(self, op: Op, r: OpResult) -> None:
        self.worked += r.outcome is Outcome.DONE
        if op.kind in BATCHED and r.outcome is Outcome.DONE:
            op, r = self._paced(op, r)
        if op.kind is OpKind.DELETE:
            self._deleted(op, r)
        elif op.kind is OpKind.UNDELETE:
            self._undeleted(op, r)
        elif op.kind in (OpKind.CHECK, OpKind.HASH) or (op.kind is OpKind.MAP and op.end):
            self._piece(op, r)
        elif op.kind is OpKind.RESTORE:
            self._restored(op, r)
        elif op.kind is OpKind.MAP:
            self._mapped(op, r)
        elif op.kind is OpKind.ABORT:
            self._aborted(op, r)
        elif op.kind in _WHOLE:
            self._whole(op, r)
        else:
            assert op.file is not None
            large = self.queues.open.get(op.file.rel)
            if large is not None and large.upload_id == op.upload_id:  # None until it has started
                self._large(large, op, r)
            elif op.kind is OpKind.START and r.etag:  # another has taken its place
                self.state.aborting(op.file.rel, r.etag)
                self.queues.meta.append(Op(OpKind.ABORT, op.file, upload_id=r.etag))

    def _whole(self, op: Op, r: OpResult) -> None:
        f = op.file
        assert f is not None
        o = r.outcome
        if o is Outcome.DONE:
            self.ledger.moved(f.size)
            self._finished(f, r.crc32c)
            if self.move and op.kind is not OpKind.RENAME:
                self._spend(f)
        elif o is Outcome.CHANGED:
            self._refresh(f, r.detail)
        elif o in _AGAIN or o is Outcome.FATAL:
            if self._again(f, r.detail, 0, o):
                (self.streams.appendleft(op) if op.kind is OpKind.STREAM
                 else self.queues.push(op, front=True))
        else:
            self.ledger.settled(f, o.value, r.detail)

    def _piece(self, op: Op, r: OpResult) -> None:
        """A piece of a file checked or hashed. The file is done once all its pieces are. One
        that changed at the source as it was read is not known."""
        f, o = op.file, r.outcome
        assert f is not None
        pieces = self.pieces.get(f.rel)
        if pieces is None:  # settled by another of its pieces
            return
        left, done = pieces
        if o is Outcome.DONE:
            self.ledger.moved(op.end - op.start)
            left[0] -= 1
            done.append((op.start, op.end, r))
            if not left[0]:
                del self.pieces[f.rel]
                done.sort(key=lambda p: p[0])
                {OpKind.CHECK: self._checked, OpKind.HASH: self._hashed}.get(
                    op.kind, self._mapped_parts)(f, done)
        elif o in _AGAIN or o is Outcome.FATAL:
            mapping = op.kind is OpKind.MAP  # a function that asked to try again: later
            if self._again(f, r.detail, op.part if mapping else op.start // CHECK_PIECE, o):
                self.queues.push(op, front=not mapping)
            else:
                self._unpiece(op, done)
        else:
            self._unpiece(op, done)
            why = "changed as it was read" if o is Outcome.CHANGED else r.detail
            self.ledger.settled(f, "failed" if o is Outcome.CHANGED else o.value, why)

    def _unpiece(self, op: Op, done: list[tuple[int, int, OpResult]]) -> None:
        """A file that ends without all its pieces: what they read no longer counts as done,
        and those still queued are not sent. Settled, it leaves the ledger's work; were its
        pieces done left in what was, and the rest in what waits, a hash of 20 GiB files, one
        of which changed halfway, would take 20 GiB from what runs, and its last units would
        not be shorter."""
        f = op.file
        assert f is not None
        del self.pieces[f.rel]
        self.ledger.moved(-sum(end - start for start, end, _ in done))
        step = self.route.map.split if op.kind is OpKind.MAP and self.route.map else CHECK_PIECE
        if f.size > step:  # others may wait: of a piece's size, or of the last one's
            self.queues.drop(f.rel, {step, f.size - (f.size - 1) // step * step})

    def _restored(self, op: Op, r: OpResult) -> None:
        """Asked for now, or already; or tried again, or failed."""
        f, o = op.file, r.outcome
        assert f is not None
        if o is Outcome.DONE:
            self.ledger.counts["already_restoring" if r.detail == RESTORING else "restoring"] += 1
            self.ledger.moved(f.size)  # what is on its way: progress counts it done
            self.ledger.finished(f)
        elif o in _AGAIN or o is Outcome.FATAL:
            if self._again(f, r.detail, 0, o):
                self.queues.push(op, front=True)
        else:
            self.ledger.settled(f, o.value, r.detail)

    def _mapped(self, op: Op, r: OpResult) -> None:
        """Its row in results.parquet; or tried again later, or failed."""
        f, o = op.file, r.outcome
        assert f is not None
        if op.members:
            self._gathered(op, f, r)
        elif op.check and o in (Outcome.SKIPPED, Outcome.CHANGED):  # an archive looked for
            row = self.looking.pop(f.rel)
            if o is Outcome.SKIPPED:  # the last file it wrote is there
                self._same(f, row)
            else:
                self.queues.push(Op(OpKind.MAP, f))  # unpacked again
        elif o is Outcome.DONE:
            got = dict(r.attrs)
            self.results.add({"rel": f.rel, "size": f.size, "mtime": f.mtime,
                              "version": f.version, "output": got.get("output"),
                              "result": got.get("result")})
            self.ledger.counts["mapped"] += 1
            self.ledger.counts["outputs"] += int(got.get("outputs", 0))  # rayferry unpack
            self.ledger.moved(f.size)  # read, or given to a Lambda function
            self.ledger.finished(f)
        elif o in _AGAIN or o is Outcome.FATAL:
            if self._again(f, r.detail, 0, o):
                self.queues.push(op)  # behind the rest, as Batch Operations redrives
        else:
            self.ledger.settled(f, o.value, r.detail)

    def _gathered(self, op: Op, out: FileMeta, r: OpResult) -> None:
        """A group's output written, or found newer than its files already: a row for each of
        them, and pack's index; then a move deletes them. Else tried again, or all failed."""
        o = r.outcome
        if o in (Outcome.DONE, Outcome.SKIPPED):
            done = o is Outcome.DONE
            self.results.add(*({"rel": m.rel, "size": m.size, "mtime": m.mtime,
                                "version": m.version, "output": out.rel, "result": None}
                               for m in op.members))
            if g := self.layout.pop(out.rel, None):
                self.index.add(*({"rel": m.rel, "shard": out.rel, "offset": at, "size": m.size}
                                 for m, at in zip(g.members, g.offsets, strict=True)))
            for m in op.members:
                if done:
                    self.ledger.finished(m)
                else:
                    self.ledger.planned(m, -1)
                if self.move:
                    self._spend(m)
            self.ledger.counts["mapped" if done else "same"] += len(op.members)
            self.ledger.counts["outputs"] += done
            if done:
                self.ledger.moved(out.size)
        elif o in _AGAIN or o is Outcome.FATAL:
            if self._left(out.rel, 0, o):
                self.queues.push(op)
            else:
                for m in op.members:
                    self.ledger.settled(m, "failed", r.detail)
        else:
            for m in op.members:
                self.ledger.settled(m, o.value, r.detail)

    def _mapped_parts(self, f: FileMeta, done: list[tuple[int, int, OpResult]]) -> None:
        """A row a part, for a file converted in parts, once all of them are."""
        self.results.add(*({"rel": f.rel, "size": f.size, "mtime": f.mtime, "version": f.version,
                            "output": dict(r.attrs).get("output"), "result": None}
                           for _, _, r in done))
        self.ledger.counts["mapped"] += 1
        self.ledger.finished(f)

    def _checked(self, f: FileMeta, done: list[tuple[int, int, OpResult]]) -> None:
        """The same if all its pieces are; else different, as the first that is says."""
        if why := next((r.detail for _, _, r in done if r.detail), ""):
            self.ledger.differs(f, why)
        else:
            self.ledger.counts["same"] += 1
            self.ledger.finished(f)

    def _hashed(self, f: FileMeta, done: list[tuple[int, int, OpResult]]) -> None:
        """Its row in hashes.parquet: the CRC32C of its pieces joined, or the one listed."""
        crc = f.crc32c
        for start, end, r in done:
            if r.crc32c is not None:
                crc = r.crc32c if start == 0 else crc32c_combine(cast(int, crc), r.crc32c,
                                                                 end - start)
        self.hashes.add({"rel": f.rel, "size": f.size, "mtime": f.mtime, "version": f.version,
                         "crc32c": None if crc is None else f"{crc:08x}",
                         **(dict(done[0][2].attrs) if done else {})})
        self.ledger.counts["hashed"] += 1
        if done:
            self.ledger.finished(f)
        else:  # nothing to read: it is no longer work to do
            self.ledger.planned(f, -1)

    def _large(self, large: Large, op: Op, r: OpResult) -> None:
        f, o, kind = large.meta, r.outcome, op.kind
        if o is Outcome.DONE:
            if kind is OpKind.START:
                large.upload_id, large.attrs = r.etag, r.attrs
                fresh = r.meta or f
                if r.etag is None or self.refused(fresh):  # it shrank, and no upload was opened
                    self._drop(large, "", "")
                    self._renew(f, fresh)
                    return
                self.ledger.planned(f, -1)
                large.meta = fresh
                self.ledger.planned(fresh)
                self.state.upload_opened(f.rel, r.etag, large.meta.size, large.meta.version,
                                         large.attrs, self.verify)
                self.queues.reheap(f.rel)
            elif kind is OpKind.FINALIZE:
                self._close(large)
                self._finished(f, op.crc32c)
                if self.move:
                    self._spend(f)
            else:
                large.done[op.part] = (r.etag or "", r.crc32c)
                self.state.part_done(f.rel, op.part, r.etag or "", r.crc32c)
                self.ledger.moved(op.end - op.start)
                self._after_part(large)
        elif o in _AGAIN or o is Outcome.FATAL:
            if not self._again(f, r.detail, op.part, o):
                self._drop(large, "", r.detail)  # _again has recorded the failure
            elif kind in (OpKind.PART, OpKind.COPY_PART):
                large.redo.append(op.part)
                self.queues.reheap(f.rel)
            else:
                self.queues.meta.append(op)
        elif o is Outcome.CHANGED:
            self._drop(large, "", r.detail)
            self._refresh(f, r.detail)
        else:
            self._drop(large, o.value, r.detail)

    def _after_part(self, large: Large) -> None:
        if large.finalizing or not large.complete or large.upload_id is None:
            return
        large.finalizing = True
        parts = []
        crc: int | None = None
        for n in sorted(large.parts):
            start, end = large.parts[n]
            etag, part_crc = large.done[n]
            parts.append((n, etag, end - start, part_crc))
            if self.verify and part_crc is not None:
                crc = part_crc if crc is None else crc32c_combine(crc, part_crc, end - start)
        if any(p[3] is None for p in parts):
            crc = None
        f = large.meta
        if crc is not None and f.crc32c is not None and f.version and crc != f.crc32c:
            self._drop(large, "", "")  # the parts do not say which of them is wrong
            if self._again(f, MISREAD):
                self.add([f], count=False)
            return
        self.queues.meta.append(Op(OpKind.FINALIZE, large.meta, upload_id=large.upload_id,
                                   parts=tuple(parts), crc32c=crc, attrs=large.attrs))

    def _finished(self, f: FileMeta, crc: int | None) -> None:
        self.ledger.verified += crc is not None and self.route.caps.checks
        self.ledger.finished(f, crc)

    def _close(self, large: Large) -> None:
        del self.queues.open[large.meta.rel]
        self.state.upload_closed(large.meta.rel)

    def _drop(self, large: Large, outcome: str, detail: str) -> None:
        """Abandon a large file's upload; outcome '' means it will be planned again."""
        if large.upload_id:
            self._abort(large.meta, large.upload_id)
        self._close(large)
        self.ledger.resumed_bytes -= large.resumed
        self.ledger.moved(large.resumed - sum(
            e - s for n, (s, e) in large.parts.items() if n in large.done))
        if outcome:
            self.ledger.settled(large.meta, outcome, detail)

    def _paced(self, op: Op, r: OpResult) -> tuple[Op, OpResult]:
        """Keys of a batch the store throttled go back in the queue as a batch of their own,
        and what was done settles now. A batch throttled whole counts toward giving up; one
        that got some keys through does not."""
        again = {rel for rel, why in r.kept if why == AGAIN}
        rest = tuple(f for f in op.spent if f.rel not in again)
        if not again or not (len(rest) > sum(why != AGAIN for _, why in r.kept) or self._left(
                min(again), -2, Outcome.RETRY, MAX_LOSSES)):
            return op, r  # what never got through is recorded as failed, AGAIN its reason
        self.queues.meta.append(replace(op, spent=tuple(f for f in op.spent if f.rel in again)))
        return replace(op, spent=rest), replace(r, kept=tuple(
            (rel, why) for rel, why in r.kept if why != AGAIN))

    def _left(self, what: str, part: int, o: Outcome, most: int = 0) -> bool:
        """Count one more try that ended this way. False once there were too many: most, or
        else as many as such an end allows. For want of valid credentials, one counts only if
        anything was done since the last: while nothing works anywhere, it says nothing of this
        file, and the run stops before long."""
        key = (what, part, o)
        if o is Outcome.DENIED:
            if self.denied.get(key) == self.worked:
                return True
            self.denied[key] = self.worked
        self.tries[key] = self.tries.get(key, 0) + 1
        return self.tries[key] <= (most or (
            MAX_LOSSES if o in (Outcome.LOST, Outcome.DENIED) else MAX_TRIES))

    def _again(self, f: FileMeta, detail: str, part: int = 0, o: Outcome = Outcome.RETRY) -> bool:
        """Whether to try this file (or part) once more. If not, it is recorded as failed."""
        if self._left(f.rel, part, o):
            return True
        self.ledger.settled(f, "failed", detail)
        return False

    def _refresh(self, f: FileMeta, detail: str) -> None:
        """The source changed while it was copied: plan it again from fresh metadata."""
        if self._again(f, f"unstable: the source kept changing during the copy ({detail})"):
            self._look_up(f, 0, time.monotonic())

    def _look_up(self, f: FileMeta, attempt: int, started: float) -> None:
        """Plan f again as the source has it now. A throttle or a timeout is tried again after
        the wait an op would get, by look_up_again(): waiting here would hold up the run."""
        try:
            fresh = self.src.head(f.rel)
        except Exception as exc:
            c = self.src.classify(exc)
            wait = retry_delay(attempt, started, c) if c.retryable and c.scope is not Scope.RUN \
                else None
            if wait is None:
                self.ledger.settled(f, "failed", f"{type(exc).__name__}: {exc}")
            else:
                self.lookups.append((time.monotonic() + wait, attempt + 1, started, f))
            return
        if fresh is None:
            self.ledger.settled(f, "vanished")
            return
        self._renew(f, fresh)

    def look_up_again(self, now: float) -> None:
        """The source look-ups whose wait is over."""
        due = [x for x in self.lookups if x[0] <= now]
        self.lookups = [x for x in self.lookups if x[0] > now]
        for _, attempt, started, f in due:
            self._look_up(f, attempt, started)

    def _renew(self, f: FileMeta, fresh: FileMeta) -> None:
        """Plan a file again as it is now, if it is still one that this run copies."""
        self.ledger.planned(f, -1)
        if why := self.refused(fresh):
            self.ledger.leave(f.rel, why)
        else:
            self.add([fresh])

    def _spend(self, f: FileMeta) -> None:
        """This version of the source has been copied, so a move may delete it."""
        if f.version is None:
            self.ledger.record(f.rel, "delete-failed", UNVERSIONED)
        else:
            self.deletes.append(f)
            self.state.spent(f)

    def _aborted(self, op: Op, r: OpResult) -> None:
        assert op.file is not None and op.upload_id is not None
        if r.outcome in (Outcome.DONE, Outcome.VANISHED, Outcome.CHANGED):  # done, or not there
            self.state.aborted(op.upload_id)
        elif r.outcome in _AGAIN and self._left(op.upload_id, 0, r.outcome):
            self.queues.meta.append(op)
        else:
            log.warning("could not abort an upload of %s; the next run will try again: %s",
                        op.file.rel, r.detail)

    def _deleted(self, op: Op, r: OpResult) -> None:
        if op.mirror:
            self._unmirrored(op, r)
        elif r.outcome is Outcome.DONE:
            self.ledger.counts["deleted"] += len(op.spent) - len(r.kept)
            kept = dict(r.kept)
            if self.listed:  # rayferry delete: what went is done, and what stayed is not to do
                self.ledger.removed.add(*({"rel": f.rel} for f in op.spent if f.rel not in kept))
                for f in op.spent:
                    if f.rel in kept:
                        self.ledger.planned(f, -1)
                    else:
                        self.ledger.moved(f.size)
                        self.ledger.finished(f)
            for rel, why in kept.items():
                if why != NO_COPY:
                    self.ledger.record(rel, "delete-failed", why)
            # A rerun tries the others again, unless it copies them first. One whose copy has
            # gone stayed owed for good: its source had been written again, and that copied.
            for f in op.spent:
                if f.rel not in kept or kept[f.rel].startswith(CHANGED) or kept[f.rel] == NO_COPY:
                    self.state.settled(f.rel)
        elif r.outcome in _AGAIN and self._left(op.spent[0].rel, -1, r.outcome):
            self.queues.meta.append(op)
        else:
            for f in op.spent:
                self.ledger.record(f.rel, "delete-failed", r.detail)
                if self.listed:
                    self.ledger.planned(f, -1)

    def _undeleted(self, op: Op, r: OpResult) -> None:
        """Brought back, or not, and why."""
        if r.outcome is Outcome.DONE:
            kept = dict(r.kept)
            self.ledger.counts["undeleted"] += len(op.spent) - len(kept)
            for rel, why in kept.items():
                self.ledger.record(rel, "failed", why)
        elif r.outcome in _AGAIN and self._left(op.spent[0].rel, -1, r.outcome):
            self.queues.meta.append(op)
        else:
            for f in op.spent:
                self.ledger.record(f.rel, "failed", r.detail)

    def _unmirrored(self, op: Op, r: OpResult) -> None:
        """A mirror's deletes at the destination: removed, or failed there. What the source has
        again is neither."""
        if r.outcome is Outcome.DONE:
            kept = dict(r.kept)
            gone = [f.rel for f in op.spent if f.rel not in kept]
            self.ledger.counts["removed"] += len(gone)
            self.ledger.removed.add(*({"rel": rel} for rel in gone))
            for rel, why in kept.items():
                if why != STILL_THERE:
                    self.ledger.record(rel, "failed", f"at the destination: {why}")
        elif r.outcome in _AGAIN and self._left(op.spent[0].rel, -1, r.outcome):
            self.queues.meta.append(op)
        else:
            for f in op.spent:
                self.ledger.record(f.rel, "failed", f"at the destination: {r.detail}")

    def summary(self) -> dict[str, Any]:
        return {"open_uploads": len(self.queues.open), "waiting": len(self.waiting)}


def make_route(src: Backend, dst: Backend, move: bool, server_side: str) -> Route:
    """How bytes travel between the two stores. With server_side "auto" the store copies where it
    can, unless the destination knows a node streams faster; "always" ignores that."""
    s_root, d_root = local_root(src.spec), local_root(dst.spec)
    rename = False
    if move and s_root and d_root:
        while not os.path.exists(d_root):  # a dry run has not made it
            d_root = os.path.dirname(d_root)
        rename = os.stat(s_root).st_dev == os.stat(d_root).st_dev
    copy = server_side != "never" and not rename and dst.can_copy_from(src)
    if copy and put_on_write(dst.spec):  # a copy in the store keeps the source's headers
        if server_side == "always":
            raise ValueError("headers or metadata set with --dst-opt are written only by a copy "
                             "that streams: use --server-side auto or never")
        copy = False
    if copy and server_side == "auto":
        copy = not getattr(dst, "streams_faster_from", lambda _: False)(src)
    return Route(src.endpoint, dst.endpoint, src.network, dst.network, copy,
                 copy and d_root is not None, rename, dst.caps,
                 src.caps.pipe_from and dst.caps.pipe_to and not (copy or rename))
