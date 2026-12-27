"""The driver loop: place units on nodes, learn from results, and adapt every capacity estimate.

Each second every capacity estimate takes one control step; each finished unit updates the
cost model; each node with room gets the candidate unit whose demand best fits what that node
and the endpoints have left.
"""

from __future__ import annotations

import contextlib
import heapq
import logging
import math
import os
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import ray
from ray.exceptions import (
    LocalRayletDiedError,
    NodeDiedError,
    OutOfMemoryError,
    RayError,
    TaskUnschedulableError,
)
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry import cluster
from rayferry.backends.base import POOL, Backend, hush
from rayferry.control import SHORT, Resource, Signal, step
from rayferry.ledger import Ledger
from rayferry.listing import Listing
from rayferry.meta import WRITES, FileMeta, OpKind, Outcome, StatKey, Stats, Unit, UnitResult
from rayferry.model import Model
from rayferry.packer import (
    COPY_THREADS,
    LIMITS,
    META,
    NODE_DIMS,
    ONE_SIDED,
    QUEUE_NAMES,
    RANGE,
    Candidate,
    Route,
    alignment,
    byte_dims,
    candidate,
    cost_of,
    dst_side,
    files_candidate,
    held_by,
    meta_candidate,
    num_cpus,
    range_candidate,
    rung,
    short_of,
    slow,
    store_bytes,
    take_files,
    take_meta,
    take_parts,
)
from rayferry.plan import Plan
from rayferry.probe import Preflight
from rayferry.roots import RootLost
from rayferry.scan import ScanConfig, Work, covers, refused
from rayferry.state import State
from rayferry.worker import run_unit

log = logging.getLogger("rayferry")
TARGET = 5.0  # seconds per unit, shorter at the end: see _target
# Of the units that fit at least this share as well as the best, the one whose queue has the
# most work left is sent. At 90%, units of large files that filled the card outscored tiny
# files' that needed the CPUs, and those ran last on 8 CPUs with the card idle.
BAND = 0.5
STALLED = 10.0  # seconds past twice its prediction: a unit through the nodes has stalled
QUIET = 3.0  # seconds a node has moved next to nothing while it runs units: they have stalled
# Ticks from a request's end to the dispatcher hearing of it: told the node's probe within a
# second, and read with the counters asked for a tick before.
HEARD = 2
# Requests a second to start from, (reads, writes). S3's are what it documents one key prefix to
# serve at least; it is asked for less when it answers SlowDown, and for more while it does not.
# A Lambda function runs 1,000 at once by default: a thousand a second of runs near a second.
OPS_PRIORS = {"s3": (5500.0, 3500.0), "gs": (2500.0, 500.0), "az": (10_000.0, 10_000.0),
              "lambda": (math.inf, 1000.0)}
NO_NODES_GRACE = 300.0
RECHECK = 300.0  # a node that failed preflight is checked again after this long
OVERDUE = 300.0  # seconds a unit runs before it may be reported as stuck
# A run stops when this many ops have been tried to the last of their retries, over this many
# seconds in which nothing worked: the rest would fare no better.
GIVEN_UP, HOPELESS = 20, 300.0
DENIED = 60.0  # seconds without working credentials before a node is given up: the service that
# issues them may be away for a moment, and for every node at once
# Benchmark baselines only: "adapt" fixes num_cpus at 1 and every estimate where it started, the
# operations' costs, the units' lengths and what nodes and stores can do, except that a node which
# ran out of memory is still given less; "pack" drains the queues in size order, unmixed.
ABLATE = frozenset(filter(None, os.environ.get("RAYFERRY_ABLATE", "").split(",")))


@dataclass
class Flight:
    unit: Unit
    cand: Candidate
    sent: float
    scale: float = 1.0  # the queue's unit scale it was sized with
    # The share of its stay it runs, its start being the rest: what it asks of each estimate is
    # counted at that share, but for --max-gbps. Counted whole, units whose new worker processes
    # took a second to start held a store's estimate full while it served half of it.
    duty: float = 1.0
    refs: dict[Any, cluster.Node] = field(default_factory=dict)
    done: bool = False
    twinned: bool = False
    reported: bool = False  # as running far past its prediction
    ran: set[Any] = field(default_factory=set)  # its refs whose units have run a map's
    # function on all their files: Node.slots


class Dispatcher:
    # For the preflight of nodes that join: rayferry undelete's source may be all deleted, and
    # map's --fn must import there. only: the one node to use, for rayferry stage.
    gone, imports, only = False, "", ""
    deleting: frozenset[tuple[str, str]] = frozenset()  # endpoint sides the run deletes at

    def __init__(self, src: Backend, dst: Backend, route: Route, cfg: ScanConfig, state: State,
                 model: Model, verify: bool, move: bool, max_bps: float | None,
                 progress: Callable[[dict[str, Any]], None] | None = None,
                 max_cpus: float | None = None, max_connections: int | None = None,
                 samples: Sequence[FileMeta] = (), manifest: bool = False) -> None:
        self.max_cpus, self.max_connections, self.samples = max_cpus, max_connections, samples
        self.src, self.dst, self.route, self.cfg, self.state = src, dst, route, cfg, state
        self.model, self.verify, self.progress = model, verify, progress
        self.ledger = Ledger(state, manifest)
        self.plan = Plan(route, src, state, self.ledger, move, verify,
                         lambda rel, size: covers(rel, size, cfg), lambda f: refused(f, cfg),
                         listed=cfg.purge)
        self.nodes: dict[str, cluster.Node] = {}
        self.flights: dict[Any, Flight] = {}
        self.ep_res: dict[str, Resource] = {}
        self.ep_moved: dict[str, float] = {}  # bytes units reported against each, this tick
        self.ep_rates: dict[str, deque[float]] = {}  # and per second, in the last five ticks
        self.ep_used: dict[str, float] = {}
        self.ep_users: dict[str, int] = {}
        self.ep_sig: dict[tuple[str, str], Signal] = {}
        self.throttled: set[tuple[str, str]] = set()
        self.cut_at: dict[str, float] = {}  # endpoint estimate -> when it last went down
        self.blocked: set[str] = set()  # endpoint estimates that held work back this tick
        self.listing = Listing(src.spec, dst.spec, cfg, self.plan, self.ledger, self.lost)
        self.joining: dict[Any, tuple[cluster.NodeInfo, Any, float]] = {}  # and since when
        self.rejected: dict[str, float] = {}  # node id -> when to check it again
        self.uid = self.rotation = 0
        self.started = self.ticked = time.monotonic()
        self.told = 0.0  # when progress was last reported
        self.phases: dict[str, float] = {}  # seconds each took; some overlap
        self.given_up, self.failing = 0, 0.0  # ops, since one last worked, and since when
        self.dropped = ""  # why the last node was given no more work
        self.explore_until = self.next_discover = self.next_report = 0.0
        self.wall = 2.0  # seconds from sending a unit to its result, lately
        self.ratios: deque[float] = deque(maxlen=16)  # of those to their predictions, lately
        self.idle_since = 0.0
        self.claimed = False
        self.stopping = ""
        self.lost_since = 0.0
        # A move's deletes change its source, in the store's class of writes, as a delete's do,
        # and so does each restore's request: with no estimate there, restores of 105,000 tiny
        # objects ran 40 units at once and S3 refused 43% of their requests.
        changes = move or cfg.purge or route.job == "restore"
        self.deleting = frozenset([*([(route.src_ep, "w")] if move or cfg.purge else []),
                                   *([(route.dst_ep, "w")] if cfg.mirror else [])])
        for ep, side, net in ((route.src_ep, "r", route.src_net),
                              *([(route.src_ep, "w", route.src_net)] if changes else []),
                              (route.dst_ep, dst_side(route), route.dst_net)):
            self.ep_sig[(ep, side)] = Signal()
            if not net:  # a node's own disk: its estimates are the node's disk_r and disk_w
                continue
            prior = OPS_PRIORS.get(ep.split("://", 1)[0], (math.inf, math.inf))
            self.ep_res[f"{ep}|{side}|ops"] = Resource(prior[side == "w"], floor=5.0)
            self.ep_res[f"{ep}|{side}|bytes"] = Resource(math.inf, floor=1e6)
        self.capped = f"{route.dst_ep}|w|bytes" if max_bps else ""  # by --max-gbps
        if max_bps:
            self.ep_res[self.capped] = Resource(max_bps, floor=1e6, ceiling=max_bps)

    def add_nodes(self, found: dict[str, tuple[cluster.NodeInfo, Any, Preflight]]) -> list[str]:
        problems = []
        for node_id, (info, probe, pf) in found.items():
            for note in pf.notes:
                log.warning("node %s: %s", info.ip, hush(note))
            if pf.overlaps:  # one node is enough: where copies lag, another may not see it yet
                self.stopping = ("source and destination overlap under two names: what was "
                                 "written to the destination turned up in the source's store, and "
                                 "this run would delete its own source")
            if not pf.ok:
                problems.append(hush(f"node {info.ip}: {'; '.join(pf.errors)}"))
                self.rejected[node_id] = time.monotonic() + RECHECK
                ray.kill(probe)
            else:
                self.nodes[node_id] = cluster.new_node(info, probe, pf)
        return problems

    def lost(self, node: cluster.Node, exc: RayError) -> bool:
        """Whether a task failed because of its node, which then gets no more work. At once:
        tasks may run only on their node, so on a dead one they all fail immediately."""
        if isinstance(exc, RootLost):
            self._drop(node, str(getattr(exc, "cause", exc)))
            return True
        if isinstance(exc, (NodeDiedError, TaskUnschedulableError, LocalRayletDiedError)):
            node.alive = False
            return True
        return False

    def _drop(self, node: cluster.Node, why: str) -> None:
        """No more work for this node, until it passes preflight again."""
        why = hush(why)
        if self.nodes.pop(node.id, None):
            log.warning("node %s %s: no more work for it", node.id[:8], why)
            self.dropped, self.rejected[node.id] = why, time.monotonic() + RECHECK
            ray.kill(node.probe)

    # -- choosing and sending units ----------------------------------------------------------

    def _target(self, parts: bool = False) -> float:
        """Seconds a unit is to take. Whole files' units are shorter as less waits for a node
        than runs, and the last ones sent end close together. Parts are alike, and shorter
        parts each wait as long for the store: theirs shrink over the last 10% of the work."""
        if not self.explore_until or time.monotonic() < self.explore_until:
            return 1.0  # the model is a guess until units report: keep early ones short
        if parts and RANGE not in self.model.slow:  # and until a unit of parts has ended.
            # Copies inside S3 of huge files went in parts of 48 MiB that all ran 14 s, 5,000
            # at once: when exploring stopped at 10 s none had ended, and the next unit, sized
            # by the prior, held 256 parts of 239 MiB and ran 3.5 s past all the others.
            return 1.0
        if self.listing.busy:
            return TARGET
        if parts:
            return min(TARGET, max(0.5, TARGET * self.ledger.remaining_fraction() / 0.1))
        runs = self.ledger.remaining() - self.plan.unsent()
        return min(TARGET, max(0.5, TARGET * self.plan.unsent() / max(runs, 1.0)))

    def _most_threads(self) -> int:
        """Threads one unit may have. A node runs no more units than it has CPUs, and a copy
        inside a store only waits for a reply: the fewer CPUs there are, the more requests each
        unit must have out to keep the store busy. One machine ran 32 units of 128, used 3 of its
        32 CPUs and asked S3 for a fifth of what it allows."""
        most, ops = COPY_THREADS, self.ep_res.get(f"{self.route.dst_ep}|w|ops")
        if self.route.copy and ops and math.isfinite(ops.cap):  # a disk has no such limit
            cpus = sum(n.cpu for n in self.nodes.values()) or 1.0  # all nodes may be lost
            most = min(POOL, max(most, int(ops.cap * TARGET / cpus)))
        most = min(most, self.src.caps.pool, self.dst.caps.pool)
        if self.max_connections is not None:  # a share for each node, in units that fill it
            share = max(1, self.max_connections // max(1, len(self.nodes)))
            most = share // math.ceil(share / most)
        return most

    def _rates(self) -> dict[str, float]:
        """The requests a second one unit may ask of each store's estimate: a share, as of a
        node's, so that units are fine grain to pack and a store hears from several. Copies
        inside S3 went in units of 5,000 on 256 threads, three filled its 3,500 writes a second,
        and what it served came in lumps as each ended: cut to the lumps' peak on a throttle,
        the estimate stayed past what it served, and 7% of requests were throttled."""
        slots = sum(n.cpu for n in self.nodes.values() if n.alive) or 1.0
        share = min(cluster.UNIT_SHARE, slots)
        return {k: r.cap / share for k, r in self.ep_res.items()
                if k.endswith("|ops") and math.isfinite(r.cap)}

    def _candidates(self, node: cluster.Node) -> list[Candidate]:
        q, plan, route, model = self.plan.queues, self.plan, self.route, self.model
        most = min(self._most_threads(), node.threads)
        caps = {k: r.cap for k, r in self.ep_res.items()}
        out = [meta_candidate(q, route, model, most, caps)] if q.meta else []
        budget, proc, target = node.mem_budget(), node.unit_cap(byte_dims(route)), self._target()
        if self.capped:
            proc = min(proc, self.ep_res[self.capped].cap)
        rates = self._rates()
        # Near the end, units of slow ops hold fewer, half as many as the node's slots could
        # fill it with: one sent late runs to the end, and ones on a few nodes leave the others
        # idle. Not copies inside a store, which wait on it alone: fewer at once copy less.
        fewest = min(1.0, 2 * node.shares() / node.slots()) if (
            target < TARGET and not (route.copy and not route.copy_bytes)) else 1.0
        out += [files_candidate(q, i, route, model, target, budget, proc, most, rates, fewest)
                for i in range(len(LIMITS)) if q.count[i]]
        cand = range_candidate(q, self._range_kind(), route, model, self._target(parts=True),
                               budget, proc, most, rates)
        if cand is None and plan.streams:
            cand = candidate(RANGE, cost_of([plan.streams[0]], route, model), 1, route, model)
        return [*out, cand] if cand else out

    def _range_kind(self) -> OpKind:
        return OpKind.COPY_PART if self.route.copy else OpKind.PART

    def _work_left(self, cand: Candidate, node: cluster.Node) -> float:
        """Seconds the rest of the candidate's queue takes on what it needs most: the node's
        estimates, its cores, or a store's. Counted in bytes, a file weighing 256 KiB more,
        tiny files' units on 8 CPUs waited for units of large ones, their CPUs a fraction of
        their bytes', and ran last with the card idle."""
        q = self.plan.queues
        if cand.queue != RANGE:
            share = q.count[cand.queue] / max(cand.n, 1)
        elif cand.part:
            left = sum(lg.remaining for lg in q.open.values()) + self.plan.waiting_bytes
            share = left / (cand.n * cand.part)
        else:  # a file streamed whole, for a destination without multipart uploads
            share = len(self.plan.streams)
        most = 0.0
        for dim, need in cand.demand.items():
            cap = float(node.cores or node.cpu) if dim == "cpu" else node.res[dim].cap if (
                dim in NODE_DIMS) else self.ep_res[dim].cap if dim in self.ep_res else 0.0
            if 0 < cap < math.inf:
                most = max(most, need / cap)
        return share * cand.seconds * most

    def _excess(self, cand: Candidate) -> float:
        """How many times faster the unit would write than --max-gbps has room for, or 1."""
        need = cand.demand.get(self.capped, 0.0)
        room = self.ep_res[self.capped].cap - self.ep_used.get(self.capped, 0.0) if need else 1.0
        return max(1.0, need / max(room, 1.0) * (1 + 1e-9))

    def _left(self) -> float:
        """CPUs of --max-cpus, in the whole cluster, that no unit or listing holds. What still
        runs on a node that gets no more work counts too."""
        if not self.max_cpus:
            return math.inf
        return self.max_cpus - len(self.listing.running) - sum(
            f.unit.num_cpus for f in self.flights.values())

    def _connects(self, threads: int) -> bool:
        """Whether --max-connections leaves room for this many more: a thread uses one."""
        return self.max_connections is None or threads + sum(
            f.unit.threads for f in self.flights.values()) <= self.max_connections

    def _for_listing(self) -> float:
        """CPUs of --max-cpus that units leave to listings until everything is listed."""
        return self.max_cpus // 2 if self.max_cpus and self.listing.busy else 0.0

    def _list(self) -> None:
        """Start listings. While files wait to be copied, only on their own share: each finds
        more to list, and they would take every CPU of --max-cpus that comes free."""
        cpus = self._left()
        if self.max_cpus and self.plan.waits():
            cpus = min(cpus, self._for_listing() - len(self.listing.running))
        self.listing.step([n for n in self.nodes.values() if n.alive], cpus,
                          wide=not self.plan.waits())

    def _num_cpus(self, cand: Candidate, node: cluster.Node) -> float:
        """The unit's share of the node, but no more than we may ever hold there."""
        nc = 1.0 if "adapt" in ABLATE else num_cpus(cand, node.cpu, node.caps())
        most = min(node.limit, (self.max_cpus or math.inf) - self._for_listing())
        return nc if nc <= most + 1e-9 else rung(most)

    def _choose(self, node: cluster.Node, now: float) -> tuple[Candidate, float] | None:
        node_caps = node.caps()
        caps = {**node_caps, **{k: r.cap for k, r in self.ep_res.items()}}
        used = {**node.demand, **self.ep_used}
        scored, left = [], self._left() + 1e-9
        for cand in self._candidates(node):
            times = self._excess(cand)
            if times > 4 and self.ep_used.get(self.capped, 0.0) > 0:
                continue  # wait for more room than that, rather than crawl
            if times > 1:
                cand = slow(cand, times)
            if full := short_of(cand, node_caps, node.demand):
                node.blocked |= full
                continue
            nc = self._num_cpus(cand, node)
            if node.held + nc > node.limit + 1e-9:
                node.blocked.add("cpu")
                continue
            if nc > left or not self._connects(cand.threads):
                continue
            if node.running and node.mem_held + cand.memory > node.mem_limit():
                node.blocked.add("mem")
                continue
            if 0 < node.ray_mem < cand.memory and any(
                    n.alive and n.ray_mem > node.ray_mem for n in self.nodes.values()):
                continue  # more than this node has: a larger one takes it
            score = alignment(cand, caps, used)
            if score is None and self._last_wave(cand, now):
                score = 0.0
            if score is not None:
                scored.append((score, cand, nc))
            else:  # an endpoint estimate had no room left for it
                self.blocked.update(k for k, need in cand.demand.items() if k in self.ep_res
                                    and used.get(k, 0.0) > 0 and caps[k] - used[k] < need)
        if not scored:
            return None
        if scored[0][1].queue == META:
            return scored[0][1], scored[0][2]
        if "pack" in ABLATE:
            _, cand, nc = min(scored, key=lambda x: x[1].queue)
            return cand, nc
        if now < self.explore_until:  # see every kind of work early, so the model does too
            self.rotation += 1
            _, cand, nc = scored[self.rotation % len(scored)]
            return cand, nc
        best = max(s for s, _, _ in scored)
        _, cand, nc = max((x for x in scored if x[0] >= BAND * best),
                          key=lambda x: self._work_left(x[1], node))
        return cand, nc

    def _take(self, cand: Candidate, node: cluster.Node) -> Candidate:
        plan = self.plan
        if cand.queue == META:
            return take_meta(plan.queues, cand)
        if cand.queue < RANGE:
            return take_files(plan.queues, cand, self.route, self.model, node.mem_budget())
        if plan.queues.largest() is None:
            op = plan.streams.popleft()
            real = candidate(RANGE, cost_of([op], self.route, self.model), 1, self.route,
                             self.model)
            real.ops = [op]
            return real
        real = take_parts(plan.queues, cand, self._range_kind(), self.route, self.model,
                          node.mem_budget())
        for op in real.ops:
            assert op.file is not None
            self.state.part_started(op.file.rel, op.part, op.start, op.end)
        return real

    def _send(self, node: cluster.Node, cand: Candidate, now: float) -> None:
        cand = self._take(cand, node)
        if (times := self._excess(cand)) > 1:
            cand = slow(cand, times)
        # What was taken can need more than what was chosen, as queues mix sizes.
        nc, room = self._num_cpus(cand, node), min(node.limit - node.held, self._left())
        nc = nc if nc <= room + 1e-9 else rung(room)
        memory = int(min(cand.memory, node.ray_mem)) if node.ray_mem else cand.memory
        rate = max((v for k, v in cand.demand.items() if k.endswith("|ops")), default=0.0)
        self.uid += 1
        duty = cand.seconds / (cand.seconds + node.startup)
        unit = Unit(self.uid, cand.queue, cand.ops, cand.threads, self.src.spec, self.dst.spec,
                    self.verify, self.cfg.overwrite == "never", 2 * rate or math.inf,
                    cand.seconds, nc, memory, node.id, cand.demand.get(self.capped, math.inf),
                    self.plan.move, self.cfg.case_insensitive, self.route.restore,
                    self.route.map)
        self._launch(Flight(unit, cand, now, self.model.unit_scale(cand.queue), duty), node)
        self.explore_until = self.explore_until or now + 2 * TARGET

    def _launch(self, flight: Flight, node: cluster.Node) -> None:
        unit = flight.unit
        # On this node or not at all: no other is known to see the same directories. And no
        # retries by Ray, which would repeat one that ran out of memory there for ever.
        ref = run_unit.options(
            num_cpus=unit.num_cpus, memory=unit.memory, max_retries=0,
            scheduling_strategy=NodeAffinitySchedulingStrategy(node.id, soft=False),
        ).remote(unit, node.probe)
        flight.refs[ref] = node
        self.flights[ref] = flight
        self._hold(flight, node, 1)

    def _hold(self, flight: Flight, node: cluster.Node, sign: int) -> None:
        node.held += sign * flight.unit.num_cpus
        node.mem_held += sign * flight.unit.memory
        node.running += sign
        # Exactly zero once no unit uses it: a rounding residue would look like a unit in flight.
        # alignment() lets a unit past a full endpoint only when it is idle, and a listing needs
        # all of the one CPU that --max-cpus 1 allows.
        if not node.running:
            node.held = node.mem_held = 0.0
        for k, v in flight.cand.demand.items():
            used, users = (node.demand, node.users) if k in NODE_DIMS else (
                self.ep_used, self.ep_users)
            users[k] = users.get(k, 0) + sign
            share = 1.0 if k == self.capped else flight.duty  # --max-gbps: what moves at once
            used[k] = used.get(k, 0.0) + sign * v * share if users[k] > 0 else 0.0

    def _fill(self, now: float) -> None:
        # Copied inside the store, a unit takes a part for each of its threads, so several files,
        # and a node runs many units: what holds it back should be the store, not files to open.
        files = max(64 * len(self.nodes), self._most_threads()) if self.route.copy else max(
            8, 2 * len(self.nodes))
        self.plan.look_up_again(now)
        self.plan.open_uploads(files, max(
            (n.ray_mem for n in self.nodes.values() if n.alive), default=math.inf))
        # The last deletes, fewer than a batch, go once nothing copied is left to finish, which
        # may add to them: a move's last 885 waited 13 s on the batches of deletes before them.
        # A delete's are all in once listed.
        copying = any(not f.done and any(op.kind is not OpKind.DELETE for op in f.unit.ops)
                      for f in self.flights.values())
        idle = not self.listing.busy and (self.cfg.purge or not (
            copying or any(self.plan.queues.count)))
        self.plan.flush_deletes(self.src.caps.delete_batch, idle)
        if not self.listing.busy and not self.claimed:
            self.claimed = True
            self.plan.finish_earlier(self.src.caps.delete_batch)
        if self.plan.waits():  # work waits while every unit slot is taken
            for n in self.nodes.values():
                n.blocked |= n.held_back(byte_dims(self.route))
        # The least busy node first. One that finds nothing it has room for is not asked again
        # this time: each unit that goes out leaves less room, and fewer files.
        ready = [(n.held / n.limit, i, n) for i, n in enumerate(self.nodes.values())
                 if n.takes(now)]
        heapq.heapify(ready)
        sent = 0
        while ready and sent < 1000:
            _, i, node = heapq.heappop(ready)
            choice = self._choose(node, now)
            if choice is None:
                continue
            self._send(node, choice[0], now)
            sent += 1
            if node.takes(now):
                heapq.heappush(ready, (node.held / node.limit, i, node))

    def _last_wave(self, cand: Candidate, now: float) -> bool:
        """Whether a unit that an endpoint estimate has no room for goes anyway: the work left
        to send, the rest of its queue, is a quarter at most of what the running units have
        left, and none of them ends within a quarter of the unit's run. Sent now, it shares the
        endpoint with them, past its estimate by that much at most; held back, it starts as
        they end, and runs on alone. rayferry pack held 2 of 17 groups of 10,000 small files
        back while 15 filled S3's 5,500 reads a second, and the two ran on for 27 s more. Short
        units find room soon enough: sent past it, copies were throttled at their end."""
        if cand.queue >= RANGE or self.listing.busy:
            return False
        q = self.plan.queues
        if self.plan.waiting or self.plan.streams or q.open or q.meta or any(
                n for i, n in enumerate(q.count) if i != cand.queue):
            return False
        left = math.ceil(q.count[cand.queue] / max(cand.n, 1)) * cand.seconds
        ends = [max(0.0, f.sent + f.unit.predicted - now)
                for f in {id(f): f for f in self.flights.values()}.values() if not f.done]
        return bool(ends) and left <= 0.25 * sum(ends) and min(ends) > 0.25 * cand.seconds

    def _all_sent(self) -> bool:
        """Whether no work waits for a node any more: what is left is out already."""
        q = self.plan.queues
        return not (any(q.count) or self.plan.waiting or self.plan.streams or any(
            large.remaining for large in q.open.values()))

    def _serves(self, cand: Candidate, hung: list[Flight]) -> bool:
        """Whether the stores have requests to spare for a twin. What hung units were to ask
        for is not counted, as they send nothing: one could keep its own twin waiting."""
        for k, need in cand.demand.items():
            if k.endswith("|ops") and k in self.ep_res:
                used = self.ep_used.get(k, 0.0) - sum(f.cand.demand.get(k, 0.0) * f.duty
                                                      for f in hung)
                if used > 1e-6 and used + need > self.ep_res[k].cap:
                    return False
        return True

    def _speculate(self, now: float) -> None:
        """Near the end, give units running far past their prediction a twin: one, and only if
        doing the work twice gives what doing it once does. Parts may have one where the store
        copies them: it puts the same bytes in the same place of the same upload. There a twin
        costs the nodes next to nothing, so the end begins once everything has been sent.
        Through the nodes a twin takes the network from first tries, so one merely late waits
        for the last 5%; one stalled STALLED s more sends nothing, and has its twin as soon as
        everything has been sent. On eight machines units stalled for 50 to 95 s were sent again
        only at 5%, and the copy ended 5 to 20 s after the rest.

        A unit sent while the cards were full is predicted to take long, and one that stalls
        then never looks late. Between two network stores the node's own counters say so: once
        everything has been sent, a unit on nodes that have moved next to nothing for QUIET s,
        under a fiftieth of what they once moved, has stalled. Such units ran alone for 8 s at
        the end of 110 s runs, trickling rather than stopped."""
        stores = self.route.copy and not self.cfg.dst_dirs
        alone = len(self.nodes) < 2  # a twin there has its own process, so its own connections
        if self.listing.busy or (alone and not stores) or self.route.rename:
            return
        late = self.ledger.remaining_fraction() <= 0.05 or (stores and self._all_sent())
        if not (late or self._all_sent()):
            return
        slack = 1.0 if late else STALLED
        # Late as its peers are, a unit waits on what they wait on, a store that copies all it
        # can for one: a twin only adds to that. Copies of 600 GB inside S3 ran 7 times as long
        # as predicted, every unit, and twins copied a third of the files twice.
        flights = list({id(f): f for f in self.flights.values()}.values())
        out = sorted((now - f.sent) / max(f.unit.predicted, 1e-3) for f in flights if not f.done)
        lately = sorted(self.ratios) or (out if len(out) > 1 else [])
        usual = max(1.0, lately[(len(lately) - 1) // 2]) if lately else 1.0
        # One that is done is here still because its original hangs, and has been beaten.
        # compact into an object store sends its outputs in parts of an upload of its own,
        # which a twin's original, stopped once the twin is done, would leave open
        uploads = bool(self.route.map and self.route.map.gather == "compact"
                       and self.route.caps.multipart and not self.route.caps.dirs)
        hung = [f for f in flights if f.done or now - f.sent > 2 * f.unit.predicted * usual
                + slack or (all(n.quiet >= QUIET for n in f.refs.values())
                            and self.route.src_net and self.route.dst_net
                            and not self.route.copy and self._all_sent())]
        for flight in hung:
            parts = flight.unit.queue == RANGE and stores
            files = flight.unit.queue < RANGE and not flight.unit.no_clobber and not uploads
            if flight.done or flight.twinned or not (parts or files) or (
                    not self._serves(flight.cand, hung) or self._excess(flight.cand) > 1):
                continue  # the last: over --max-gbps
            busy = set(map(id, flight.refs.values()))
            spare = [n for n in self.nodes.values() if n.alive and (alone or id(n) not in busy)
                     and n.running < n.slots() and n.held + flight.unit.num_cpus <= n.limit
                     and n.mem_held + flight.unit.memory <= n.mem_limit()
                     and flight.unit.num_cpus <= self._left()
                     and flight.unit.threads <= n.threads
                     and self._connects(flight.unit.threads)]
            if spare:
                flight.twinned = True
                self._launch(flight, min(spare, key=lambda n: n.held / n.limit))

    def _overdue(self, now: float) -> None:
        """Say, once, which units run far longer than they should: one may hang for ever, on a
        mount that went away for example."""
        for flight in self.flights.values():
            took = now - flight.sent
            if flight.reported or took < max(OVERDUE, 10 * flight.unit.predicted):
                continue
            flight.reported = True
            rel = next((op.file.rel for op in flight.unit.ops if op.file), "")
            log.warning("a unit of %d operations (%s...) on node %s has run for %.0f s, and was "
                        "expected to take %.0f", len(flight.unit.ops), rel, ", ".join(
                            n.id[:8] for n in flight.refs.values()), took, flight.unit.predicted)

    # -- results -----------------------------------------------------------------------------

    def _on_unit(self, ref: Any) -> None:
        flight = self.flights.pop(ref)
        node = flight.refs.pop(ref)
        if ref in flight.ran:
            flight.ran.discard(ref)
            node.ran -= 1
        self._hold(flight, node, -1)
        try:
            result: UnitResult = ray.get(ref)
        except RayError as exc:  # a twin that we cancelled, too: its flight is done
            oom = isinstance(exc, OutOfMemoryError)
            if oom and not node.oom:  # at once, as more units go out before the next tick
                mem = node.res["mem"]
                mem.cap, node.oom = max(mem.cap * 0.7, mem.floor), True
            lost = self.lost(node, exc) or oom
            if not flight.done and not flight.refs:  # no twin left to finish it
                flight.done = True
                self.plan.unit_failed(flight.unit.ops, f"{type(exc).__name__}: {exc}"[:1000],
                                      lost)
            return
        if flight.done:
            return
        flight.done = True
        wall = time.monotonic() - flight.sent
        self.ledger.unit_done(QUEUE_NAMES[flight.unit.queue], flight.unit.predicted,
                              result.duration, wall, result.peak)
        if not flight.twinned:  # a twin was sent later than its flight
            node.startup += 0.2 * (max(0.0, wall - result.duration) - node.startup)
            self.wall += 0.2 * (wall - self.wall)
            self.ratios.append(wall / max(flight.unit.predicted, 1e-3))
        if "adapt" not in ABLATE:
            self.model.unit_done(flight.unit.queue, flight.unit.predicted / (
                flight.scale * flight.cand.slowed), result.duration - result.paced)
        for other in flight.refs:
            ray.cancel(other)  # the twin stops between ops; its writes are atomic
        moved = max(result.bytes_read, result.bytes_written)
        node.peak_unit = max(node.peak_unit, moved / max(result.duration, 1e-3))
        self._learn(result, node, flight.sent)
        if (job := self.route.map) and not job.remote and result.bytes_read and result.peak:
            ops = len(flight.unit.ops)
            held = held_by(result.peak, min(flight.unit.threads, ops), result.bytes_read / ops)
            self.model.mapped(job.endpoint, flight.unit.queue, result.bytes_read,
                              result.bytes_written, held)
        for r in result.results:
            self.plan.outcome(flight.unit.ops[r.index], r)
            if r.outcome is Outcome.FATAL:
                self.stopping = r.detail
        self._judge(result, node)

    def _judge(self, result: UnitResult, node: cluster.Node) -> None:
        """Stop sending a node work when its credentials have stopped working, and stop the run
        when nothing has for a while: each file would only fail after all of its retries."""
        ends = [r.outcome for r in result.results]
        if any(o is Outcome.DONE for o in ends):
            self.given_up = 0
        if any(o not in (Outcome.DENIED, Outcome.LOST, Outcome.RETRY) for o in ends):
            node.denied = 0.0  # the store has answered one
        if Outcome.DONE in ends:
            return
        now = time.monotonic()
        if ends and all(o is Outcome.DENIED for o in ends):
            node.breaker.trial = True  # so that the next tick pauses it, for one request too
            node.denied = node.denied or now
            if now - node.denied >= DENIED:
                self._drop(node, f"has no valid credentials any more ({result.results[0].detail})")
        if not self.given_up:
            self.failing = now
        self.given_up += ends.count(Outcome.RETRY)
        if self.given_up >= GIVEN_UP and now - self.failing > HOPELESS:
            self.stopping = self.stopping or (
                f"nothing has worked for {HOPELESS / 60:.0f} minutes, lastly: "
                f"{result.results[-1].detail}")

    def _learn(self, result: UnitResult, node: cluster.Node, sent: float) -> None:
        """Feed the congestion signals, against the model as it was, then the model itself:
        every unit, since a busy cluster (the aim) runs almost none with headroom to spare.
        The stores' signals get what no report carried. The node's gets all of the unit at
        once: a unit's reads and writes load the card's two directions in turn, and judged a
        second at a time, the reads of a compaction slowed by a full card cut its other
        direction too, idle then, to under half: the matrix's compact medium 1x32 fell from
        66% to 62%."""
        self._heard(node, result.stats if result.fresh is None else result.fresh)
        for key, st in result.stats.items():
            node.sig.add(st.t, self.model.expected(key, st), st.n)
        if "adapt" not in ABLATE:
            self.model.update(result.stats, time.monotonic())
        if sent >= node.breaker.until:
            node.ops += sum(result.requests.values())
            node.errors += result.transient
        self._throttles(result.throttles)

    def _heard(self, node: cluster.Node, stats: dict[StatKey, Stats]) -> None:
        """What units on a node finished, as they told its probe while they ran or said as they
        ended: their bytes, to what the node and the stores carried, and their requests, to the
        stores' congestion signals against the model as it is."""
        moved = {side: sum(st.s for (_, s, _), st in stats.items() if s == side)
                 for side in ("r", "w", "c")}
        # What the kernel copied between two filesystems goes through both.
        inside = moved["c"] if self.route.copy_bytes else 0.0
        # A check reads as much at each end, and a hash only reads: neither writes.
        job, read = self.route.job, moved["r"]
        sides = (read,) if job in ONE_SIDED else (read / 2, read / 2) if job == "check" else (
            read, moved["w"])
        for dim, n in zip(byte_dims(self.route), sides, strict=True):
            node.carried[dim] = node.carried.get(dim, 0.0) + n + inside
        for key, n in zip(store_bytes(self.route), sides, strict=True):
            if key in self.ep_res:
                self.ep_moved[key] = self.ep_moved.get(key, 0.0) + n + inside
        for key, st in stats.items():
            sig = self.ep_sig.get(self._side(key))
            if sig is not None:  # a store counts each key deleted
                sig.add(st.t, self.model.expected(key, st), st.s if key[1] == "d" else st.n)

    def _ran(self, node: cluster.Node, uids: set[int]) -> None:
        """Units on a node that have run a map's function on all their files: the node may run
        a unit more for each while they write (Node.slots). A unit that has ended since is not
        one of them."""
        for ref, flight in self.flights.items():
            if flight.unit.uid in uids and flight.refs.get(ref) is node and ref not in flight.ran:
                flight.ran.add(ref)
                node.ran += 1

    def _throttles(self, throttles: dict[tuple[str, str], float]) -> None:
        """Seconds since a store last throttled a unit, at each endpoint and side."""
        for (e, s), ago in throttles.items():
            ep, side = self._side((e, s, ""))
            # Throttled before the last cut, it was at the old rate: that cut answered it.
            if time.monotonic() - ago > self.cut_at.get(f"{ep}|{side}|ops", -math.inf):
                self.throttled.add((ep, side))

    @staticmethod
    def _side(key: StatKey) -> tuple[str, str]:
        """The endpoint limit a request counts against: the store's class of requests that
        change it, or of those that read. Until December 2026 a look at the destination counted
        as a write, and a delete at the source as a read."""
        return key[0], "w" if key[1] in WRITES else "r"

    # -- control -----------------------------------------------------------------------------

    def _tick(self, now: float) -> None:
        self._read_counters()
        dt, self.ticked = now - self.ticked, now
        binding = self._step_nodes(now, dt)
        self._share()
        self._step_endpoints(now, dt, binding)
        self.throttled.clear()
        self.blocked.clear()
        self._report(now)
        if now >= self.next_discover:
            self.next_discover = now + 5.0
            self._discover()
        self.state.flush(now)
        self.ledger.timeline(now - self.started, self.nodes, self.ep_res, self.ep_used,
                             self.ep_users)
        self.tell()

    def _step_nodes(self, now: float, dt: float) -> bool:
        """One control step for each node's estimates. Returns whether any of them limits the
        work: 85% used, by what was admitted or by what its counter shows, or holding a unit
        back. Then a slowdown is not the stores'."""
        binding, started = False, self._started(now)
        for node in self.nodes.values():
            if not node.alive:
                continue
            node.sig.tick()
            node.breaker.record(now, node.ops, node.errors)
            node.ops, node.errors = 0.0, 0.0
            if "adapt" in ABLATE:
                continue
            retrans, measured = 0.85 if node.losing else None, node.measured(dt)
            full = False  # its card or disks
            for dim in (*cluster.RATES, "cpu"):
                admitted, r = node.demand.get(dim, 0.0), node.res[dim]
                old = r.cap
                step(f"node {node.id[:8]} {dim}", r, admitted, node.sig,
                      hard=retrans if dim == "tx" else None,  # what a node resends, it sent
                      blocked=dim in node.blocked, measured=measured.get(dim, 0.0),
                      units=node.users.get(dim, 0), lag=1,
                      owns=float(node.cores or node.cpu) if dim == "cpu" else 0.0,
                      running=started.get(node.id, {}).get(dim, 0.0))
                # Past its CPUs only while nothing else of the node's limits the work: with
                # its card full, more units on 8 CPUs were of tiny files, in slots that units
                # of large ones would have filled, and the card fell to two thirds.
                if dim == "cpu" and full and r.cap > max(old, node.cpu):
                    r.cap = max(old, float(node.cpu))
                full |= r.binding
                binding |= r.binding
            mem = node.res["mem"]
            if not node.oom and ("mem" in node.blocked or node.mem_held >= 0.85 * mem.cap):
                mem.cap = min(mem.cap * 1.05, mem.ceiling)
            node.blocked.clear()
            step(f"node {node.id[:8]} proc", node.res["proc"], node.peak_unit, node.sig,
                  units=2)  # one unit's threads can reach a process's ceiling on their own
            node.oom, node.peak_unit = False, 0.0
        return binding

    def _started(self, now: float) -> dict[str, dict[str, float]]:
        """Each node's demand of the units that have started there, as far as can be told: out
        for longer than a unit there takes to start."""
        out: dict[str, dict[str, float]] = {}
        for ref, flight in self.flights.items():
            node = flight.refs[ref]
            if now - flight.sent >= node.startup:
                mine = out.setdefault(node.id, {})
                for dim, v in flight.cand.demand.items():
                    if dim in NODE_DIMS:
                        mine[dim] = mine.get(dim, 0.0) + v
        return out

    def tell(self, last: bool = False) -> None:
        """Report progress, about once a second, and the last word when all is done."""
        now = time.monotonic()
        if self.progress and (last or now - self.told > 0.9):
            self.told = now
            self.progress(self.ledger.progress(now - self.started, self.listing.open))

    def _report(self, now: float) -> None:
        """Log the controller's state every 30 s (-v); warn if work waits but nothing runs."""
        waiting = not self.flights and not self.listing.running and bool(
            self.listing.todo or not self.plan.empty())
        self.idle_since = (self.idle_since or now) if waiting else 0.0
        stalled = waiting and now - self.idle_since > 30 and not self.stopping
        if now < self.next_report or not (stalled or log.isEnabledFor(logging.INFO)):
            return
        self.next_report = now + 30.0
        q = self.plan.queues
        nodes = "; ".join(n.describe() for n in self.nodes.values() if n.alive)
        endpoints = "; ".join(f"{k} cap {r.cap:.3g} used {self.ep_used.get(k, 0.0):.3g} "
                              f"by {self.ep_users.get(k, 0)}" for k, r in self.ep_res.items())
        (log.warning if stalled else log.info)(
            "%s: to list %d queues %s open %d meta %d waiting %d streams %d flights %d | %s | %s",
            "stalled, work left but nothing running" if stalled else "state",
            len(self.listing.todo), q.count,
            len(q.open), len(q.meta), len(self.plan.waiting), len(self.plan.streams),
            len(self.flights), nodes, endpoints)

    def _share(self) -> None:
        """Leave room for other work on the cluster: CPUs held by anyone else are not ours.
        And spread --max-cpus over the nodes: each has a network card to use."""
        total = ray.cluster_resources().get("CPU", 0.0)
        free = ray.available_resources().get("CPU", 0.0)
        alive = [n for n in self.nodes.values() if n.alive]
        others = max(0.0, total - free - sum(n.held for n in alive) - len(self.listing.running))
        ours = min(1 - others / total, (self.max_cpus or total) / total) if total else 1.0
        for n in alive:
            n.limit = max(n.cpu * ours, min(1.0, n.cpu))
        if alive:
            self.lost_since = 0.0
        else:
            self.lost_since = self.lost_since or time.monotonic()
            if time.monotonic() - self.lost_since > NO_NODES_GRACE:
                self.stopping = "no live nodes for five minutes"

    def _step_endpoints(self, now: float, dt: float, binding: bool) -> None:
        """One control step for each endpoint estimate. A slowdown that no node estimate explains
        gives an endpoint with no estimate its first one, but only for what the work running
        against it presses on: set from the same moment, the other would hold back later work of
        the other kind. A disk's request rate, set while a few 64 MiB writes filled it, once held
        a run's small files to one task at a time."""
        lag = max(1, min(round(self.wall), HEARD))
        for (ep, side), sig in self.ep_sig.items():
            sig.tick()
            if "adapt" in ABLATE:
                continue
            pressed = self._pressed(ep, side)
            for kind in ("ops", "bytes"):
                key = f"{ep}|{side}|{kind}"
                if key not in self.ep_res:
                    continue
                hard = 0.7 if kind == "ops" and (ep, side) in self.throttled else None
                if step(key, self.ep_res[key], self.ep_used.get(key, 0.0), sig, hard=hard,
                        remote=not binding and kind == pressed, units=self.ep_users.get(key, 0),
                        blocked=key in self.blocked, lag=lag, smooth=True,
                        measured=self._served(ep, side) if kind == "ops" else self._moved(key, dt),
                        # A batch of up to 1,000 deletes ends at once: a second of it overstates
                        # what the store takes.
                        latest=self._latest(ep, side, dt)
                        if kind == "ops" and (ep, side) not in self.deleting else 0.0):
                    self.cut_at[key] = now

    def _moved(self, key: str, dt: float) -> float:
        """Bytes a second that units moved against an endpoint, over the last five ticks: each
        reports its bytes when it ends, so one tick alone comes in bursts."""
        seen = self.ep_rates.setdefault(key, deque(maxlen=5))
        seen.append(self.ep_moved.pop(key, 0.0) / max(dt, 1e-3))
        return sum(seen) / len(seen)

    def _pressed(self, ep: str, side: str) -> str:
        """"bytes" if the work running against an endpoint spends, by the model, more of its time
        moving bytes than starting requests; "ops" otherwise."""
        p = self.model.params(ep, side, "")
        moved, reqs = (self.ep_used.get(f"{ep}|{side}|{k}", 0.0) for k in ("bytes", "ops"))
        return "bytes" if moved * p.beta > reqs * p.a else "ops"

    def _latest(self, ep: str, side: str, dt: float) -> float:
        """Requests a second the endpoint finished in the last tick, as running units tell."""
        copied = self.route.copy and (ep, side) == (self.route.src_ep, "r")
        return self.ep_sig[(self.route.dst_ep, "w") if copied else (ep, side)].last / max(dt, 1e-3)

    def _served(self, ep: str, side: str) -> float:
        """Requests a second the endpoint has finished, over ~5 s. A copy inside the store is a
        request to both ends, but only the destination's is timed: the source's reads are served
        as the copies are. Nothing else is: a move's deletes at its source were judged by its
        copies, and their estimate grew to twice what the store took."""
        copied = self.route.copy and (ep, side) == (self.route.src_ep, "r")
        return SHORT * self.ep_sig[(self.route.dst_ep, "w") if copied else (ep, side)].recent

    def _read_counters(self, ask: bool = True) -> None:
        """Take the counters each node's probe has answered with, and ask again once a tick.
        Taken as soon as they come, not at the next tick: a unit that only writes now gives
        its node a unit more at once, where it had waited 1.5 s on average (Node.slots)."""
        refs = {n.pending: n for n in self.nodes.values() if n.pending is not None}
        ready = ray.wait(list(refs), num_returns=len(refs), timeout=0)[0] if refs else []
        for ref in ready:
            node = refs[ref]
            node.pending = None
            try:
                counters = ray.get(ref)
            except RayError:
                continue
            node.absorb(counters)
            self._heard(node, counters.stats)
            self._throttles(counters.throttles)
            if counters.ran:
                self._ran(node, set(counters.ran))
        if not ask:
            return
        for node in self.nodes.values():
            if node.alive and node.pending is None:
                node.pending = node.probe.counters.remote()

    def _discover(self) -> None:
        """Notice nodes that died or joined; check new ones before giving them work."""
        alive = cluster.alive_nodes(self.only)
        for node in self.nodes.values():
            node.alive &= node.id in alive  # Ray never brings a dead node back under its id
        known = set(self.nodes) | {info.id for info, _, _ in self.joining.values()}
        now = time.monotonic()
        for node_id, info in alive.items():
            if node_id not in known and self.rejected.get(node_id, 0.0) <= now:
                probe = cluster.start_probe(node_id)
                ref = probe.preflight.remote(
                    self.src.spec, self.dst.spec,
                    not (self.cfg.dry_run or self.cfg.purge or self.cfg.check),
                    self.samples, self.cfg.move or self.cfg.mirror, gone=self.gone,
                    imports=self.imports)
                self.joining[ref] = (info, probe, now)
        ready = ray.wait(list(self.joining), num_returns=len(self.joining), timeout=0)[0] if (
            self.joining) else []
        for ref, (info, probe, since) in list(self.joining.items()):
            if ref not in ready and now - since <= cluster.PREFLIGHT_TIMEOUT:
                continue
            del self.joining[ref]
            pf = cluster.checked(info, probe, ref if ref in ready else None)
            if pf is None:
                self.rejected[info.id] = now + RECHECK
                continue
            for problem in self.add_nodes({info.id: (info, probe, pf)}):
                log.warning("%s", problem)

    # -- loop --------------------------------------------------------------------------------

    def run(self, work: list[Work]) -> None:
        self.listing.todo.extend(work)
        last_tick = 0.0
        while True:
            now = time.monotonic()
            if now - last_tick >= 1.0:
                last_tick = now
                self._tick(now)
                self._speculate(now)
                self._overdue(now)
            else:
                self._read_counters(ask=False)
            if not self.listing.open:
                self.phases.setdefault("list", now - self.started)
            if not self.stopping:
                self._list()
                if not self.listing.busy:  # the last files are in: pack and compact group them
                    self.plan.all_listed(sum(n.cpu for n in self.nodes.values() if n.alive))
                if not self.cfg.dry_run:
                    self._fill(now)
            if not self.nodes and not self.stopping:
                self.stopping = f"no usable nodes: the last one {self.dropped}"
            if self._over():
                break
            refs = [*self.flights, *self.listing.running]
            if not refs:
                time.sleep(0.05)
                continue
            ready, _ = ray.wait(refs, num_returns=1, timeout=0.1)
            if ready:
                ready = ray.wait(refs, num_returns=len(refs), timeout=0)[0]
            for ref in ready:
                if ref in self.listing.running:
                    self.stopping = self.listing.done(ref) or self.stopping
                elif ref in self.flights:
                    self._on_unit(ref)
        self.cancel()
        self.phases["copy"] = time.monotonic() - self.started

    def _waiting(self) -> bool:
        """Whether a unit is out that must be waited for. Not one whose twin has finished its
        work: one request can hang for a minute, and if it goes through it writes the same
        file whole. Except to a store with directories, such as a disk or SFTP, where files
        are written under a temporary name that killing it could leave behind."""
        return any(not f.done or self.cfg.dst_dirs for f in self.flights.values())

    def _over(self) -> bool:
        finished = not self.listing.busy and self.plan.empty()
        return not self._waiting() and (finished or bool(self.stopping))

    def cancel(self) -> None:
        """Stop the units still out: after a run, only ones whose twin has finished."""
        for ref in self.flights:
            ray.cancel(ref, force=True)
        self.flights.clear()

    def close(self) -> None:
        """Stop whatever still runs on the cluster, however the run ended."""
        self.cancel()
        for ref in self.listing.running:
            # Ray forces no actor's call to stop: the first page, on a probe that is killed
            # below, which ends the call with it.
            with contextlib.suppress(ValueError):
                ray.cancel(ref, force=True)
        self.listing.running.clear()
        for probe in [*(n.probe for n in self.nodes.values()),
                      *(probe for _, probe, _ in self.joining.values())]:
            ray.kill(probe)
        self.joining.clear()

    def summary(self, **extra: Any) -> dict[str, Any]:
        t = time.monotonic() - self.started
        copied = self.phases.setdefault("copy", t)
        if self.cfg.mirror:
            self.phases["delete"] = t - copied
        return self.ledger.summary(t, nodes=len(self.nodes), stopped=self.stopping,
                                   phases={k: round(v, 2) for k, v in self.phases.items()},
                                   **self.plan.summary(), **extra)
