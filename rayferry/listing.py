"""The scan side of a run: ranges still to list, listings in flight, and the shards of small
files they wrote, loaded into the plan as its size queues run low."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from itertools import zip_longest
from typing import Any

import pyarrow as pa
import ray
from ray.exceptions import RayError, RayTaskError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry import cluster
from rayferry.ledger import Ledger
from rayferry.meta import Spec
from rayferry.packer import LIMITS, queue_of
from rayferry.plan import Plan
from rayferry.scan import ScanConfig, ScanInfo, Work, from_table, scan_task

QUEUED_LOW = 20_000  # load scan shards below this many queued files
# Shards loaded together, their files interleaved. Each shard is one contiguous key range;
# interleaved, every unit reads (and writes) keys from as many places in the key space, which
# an object store serves from as many partitions instead of one hot range at a time.
SPREAD = 8
SLICE = 2_500  # files loaded from each of those at once: the run waits while they are unpacked
READY = 500_000  # files found and not yet loaded at which listings pause, until half are gone
RELIST = 3  # times a range is listed again after its node was lost
WIDE = 16  # listings a node runs at once while no file waits to be copied


class Listing:
    def __init__(self, src: Spec, dst: Spec, cfg: ScanConfig, plan: Plan,
                 ledger: Ledger,
                 lost: Callable[[cluster.Node, RayError], bool] = lambda node, exc: False,
                 ) -> None:
        self.src, self.dst, self.cfg, self.plan, self.ledger = src, dst, cfg, plan, ledger
        self.todo: list[Work] = []
        self.running: dict[Any, tuple[Any, Work]] = {}  # info ref -> (table ref, range)
        self.on: dict[Any, cluster.Node] = {}  # info ref -> the node it is listed on
        self.node_lost = lost  # told of each failure; True if the node is to blame
        self.lost: dict[int, int] = {}  # id(work): times its scan was lost with a node
        self.early: set[Work] = set()  # listed on any node, before preflight
        self.shards: list[tuple[pa.Table, list[int]]] = []  # and how many of each size class
        self.full = False  # enough files are ready for now
        self.sent: Any = None  # cfg, as the tasks get it
        self.unseen = set(cfg.files or ())  # of --files-from, not found so far
        self.turn = 0

    @property
    def open(self) -> bool:
        """Whether there is something left to list, so that more files may be found."""
        return bool(self.todo or self.running)

    @property
    def busy(self) -> bool:
        return self.open or bool(self.shards)

    def step(self, nodes: list[cluster.Node], cpus: float = math.inf, wide: bool = False) -> None:
        """Start listings, round robin over `nodes` and with one of `cpus` each, and load a
        shard if the queues run low. wide: nothing waits to be copied, so the run waits on the
        listing alone, and each node runs WIDE listings rather than two (four in all at least).

        Only nodes that passed preflight list: elsewhere a POSIX root may be another directory.
        """
        self.full = sum(t.num_rows for t, _ in self.shards) > (READY // 2 if self.full else READY)
        if self.sent is None:  # a list of files to copy can be long: Ray keeps one for all tasks
            self.sent = self.cfg if self.cfg.files is None else ray.put(self.cfg)
        most = max(4, (WIDE if wide else 2) * len(nodes))
        while self.todo and nodes and not self.full and cpus >= 1 - 1e-9 and (
                len(self.running) < most):
            work = self.todo.pop()
            cpus -= 1
            self.turn += 1
            node = nodes[self.turn % len(nodes)]
            refs: Any = scan_task.options(
                scheduling_strategy=NodeAffinitySchedulingStrategy(node.id, soft=False),
                max_retries=3, retry_exceptions=True,
            ).remote(self.src, self.dst, work, self.sent)  # num_returns=2: two refs
            table, info = refs
            self.running[info], self.on[info] = (table, work), node
        if not self.shards:
            return
        queues = self.plan.queues
        # A delete's files wait as names, in no queue of sizes: loaded only as they run low,
        # the driver holds a few batches of them at a time, however many are listed.
        waiting = self.plan.to_delete() if self.cfg.purge else sum(queues.count)
        starved = [] if self.cfg.purge else [q for q in range(len(LIMITS)) if not queues.count[q]]
        if waiting >= QUEUED_LOW and not starved:
            return
        richness = [sum(left[q] for q in starved) or sum(left) / 1e9 for _, left in self.shards]
        order = sorted(range(len(self.shards)), key=richness.__getitem__, reverse=True)
        if waiting < QUEUED_LOW or richness[order[0]] >= 1:
            lists = []
            for i in order[:SPREAD]:
                table, left = self.shards[i]
                lists.append(from_table(table.slice(0, SLICE)))
                for f in lists[-1]:
                    left[queue_of(f.size)] -= 1
                self.shards[i] = table.slice(SLICE), left
            self.shards = [shard for shard in self.shards if shard[0].num_rows]
            self.plan.add([f for group in zip_longest(*lists) for f in group if f is not None],
                          count=False)

    def adopt(self, started: Iterable[tuple[Work, Any]]) -> None:
        """Take over listings started before preflight. One that fails, perhaps on a node
        without access, is listed again on a node that passed."""
        for work, (table, info) in started:
            self.running[info] = (table, work)
            self.early.add(work)

    def report_unseen(self) -> None:
        """Once everything is listed: the names in --files-from that are not in the source. No
        failure, as a move that is run again finds none of the files it has moved."""
        for rel in sorted(self.unseen):
            self.ledger.record(rel, "vanished", "not found in the source")

    def done(self, info_ref: Any) -> str:
        """Take a finished listing into the plan. Returns why the run must stop, or ""."""
        table, work = self.running.pop(info_ref)
        node = self.on.pop(info_ref, None)
        try:
            info: ScanInfo = ray.get(info_ref)
            # Now, before anything in it counts: it is on the node that listed it, and should
            # that be lost, no other may list in its place, so Ray could not make it again.
            # A dry run lists the names only for a manifest: it copies none of them.
            small = ray.get(table) if any(c for c, _ in info.hist) and (
                not self.cfg.dry_run or self.ledger.copied is not None) else None
        except RayError as exc:  # its node or worker was lost, or it ran early: list again
            blamed = node is not None and self.node_lost(node, exc)
            if isinstance(exc, RayTaskError) and not blamed and work not in self.early:
                return f"listing failed ({work}): {exc}"[:2000]
            self.lost[id(work)] = lost = self.lost.get(id(work), 0) + 1
            if lost > RELIST:
                return f"listing failed ({work}): {exc}"[:2000]
            self.todo.append(work)
            return ""
        self.todo.extend(info.work)
        self.ledger.scanned(info)
        self.unseen.difference_update(info.found)
        if self.cfg.dry_run:  # the counts are all it reports, and with --manifest, the names
            listed = from_table(small) if small is not None else []
            self.ledger.would_copy([*info.large, *listed])
            return ""
        self.plan.add(info.large, count=False)
        if small is not None:
            self.shards.append((small, [c for c, _ in info.hist]))
        return ""
