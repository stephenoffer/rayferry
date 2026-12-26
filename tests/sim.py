"""A cluster, its stores and a clock, simulated, for the real dispatcher to run against.

What decides is rayferry's own: the dispatcher, its plan, the packing of units, the cost model and
every control step. What it decides about is not: Ray, the clock, the node probes and the workers
are replaced by a fluid model of the hardware, so that a test can watch a whole run in seconds.

Each of a unit's threads does one request at a time, as a worker's do: a first-byte latency, then
its bytes at the slowest of its connection's speed and an equal share of each thing they pass
through (the node's network card or disk, the store's bandwidth, its worker process). A read piped
into its write is one request through both sides, which starts after the read's first byte. A store
answers SlowDown, at random, to the share of requests over its limit, and the op starts again after
a backoff, as S3 and the worker do. Probes count the bytes through each node, as the kernel does.

`python -m tests.sim [names]` runs scenarios and prints what the estimates did, second by second.
"""

from __future__ import annotations

import contextlib
import logging
import math
import random
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from types import SimpleNamespace
from typing import Any
from unittest import mock

from ray.exceptions import TaskCancelledError

from rayferry import cluster, dispatch
from rayferry.backends.base import GiB, MiB
from rayferry.dispatch import Dispatcher
from rayferry.meta import (
    FileMeta,
    MapJob,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Spec,
    Stats,
    Unit,
    UnitResult,
)
from rayferry.meta import type_key as type_of
from rayferry.model import PRIORS, Model, endpoint_kind
from rayferry.packer import (
    CONNECTION,
    HASH_AHEAD,
    MAP_RANGE,
    MIN_PART,
    OVERHEAD,
    READERS,
    STREAM_CHUNK,
    Route,
    hash_key,
    map_ranges,
    op_size,
    pipes,
)
from rayferry.pipe import HELD
from rayferry.probe import Counters, Preflight
from rayferry.scan import ScanConfig
from rayferry.state import State
from rayferry.worker import ATTEMPTS, BACKOFF_BASE, BACKOFF_CAP, REPORT, UPLOADS, tells_ran
from tests.unit.test_pack import POSIX, S3

START = 100.0  # the clock's first reading
COLD, WARM = 1.0, 0.05  # seconds before a unit runs: a new worker process, or an idle one


@dataclass
class Machine:
    cpus: int = 32
    nic: float = 1.5e9  # bytes/s each way: 12.5 Gbit/s, less what TCP and TLS take
    disk_r: float = 2.5e9
    disk_w: float = 1.8e9
    probed_disk_w: float | None = None  # what preflight measures, for a local destination
    probed_disk_r: float | None = None  # and for a local source
    process: float = 1.2e9  # bytes/s one worker process moves, all its threads together
    memory: float = 128e9


@dataclass
class Store:
    reads: float = 5500.0  # requests a second it serves before answering SlowDown
    writes: float = 3500.0
    first_byte: float = 0.030  # seconds
    write_latency: float = 0.040
    copy_latency: float = 0.100
    meta_latency: float = 0.030
    # A batch's keys deleted a request each, 64 at once, as rayferry deletes on AWS: on 20
    # December one process deleted 950 keys a second so, each answered in 0.06 s.
    delete_latency: float = 0.06
    delete_key: float = 1 / 950  # seconds more a delete takes for each key
    stream: float = 90e6  # bytes/s one connection carries
    copy_stream: float = 50e6
    bandwidth: float = math.inf  # bytes/s in all, each way
    copy_bandwidth: float = math.inf
    local: bool = False  # a node's own disk: its bytes pass through disk_r and disk_w


def nvme() -> Store:
    return Store(math.inf, math.inf, first_byte=0.0002, write_latency=0.0005, copy_latency=0.001,
                 meta_latency=0.0002, delete_latency=0.0002, stream=2e9, local=True)


@dataclass(frozen=True, slots=True)
class Req:
    ep: str
    side: str  # r, w, c, m, u, d or f, as the worker times it; p: a read piped into its write
    cls: str  # r or w: the store limit it counts against; f: a map's function, in the thread
    tkey: str
    size: int
    keys: int = 1  # requests it is to the store: a batch delete is one per key
    parts: tuple[int, ...] = ()  # a group's files, read side by side: each timed by itself


def halves(req: Req, dst: str) -> list[Req]:
    """A piped request as the worker makes it: a read, and a write from its first byte on. A
    write under way already, a pack's shard after its first files, is no new request (keys 0)."""
    return [Req(req.ep, "r", "r", req.tkey, req.size, parts=req.parts),
            Req(dst, "w", "w", req.tkey, req.size, keys=req.keys)]


@dataclass(frozen=True)
class Work:
    """What a job does with each file, and what that really costs, for rayferry to learn."""

    job: str = "copy"  # or check, hash, restore, map, pack, compact
    algos: tuple[str, ...] = ()  # hash: the digests
    fn_cpu: float = 1 / 50e6  # CPU seconds a map's function takes per byte it is given
    fn_out: float = 1.0  # and the bytes it returns per byte
    digest: float = 1 / 1e9  # CPU seconds a hash's digests take per byte
    target: int = 256 * MiB  # pack and compact: the bytes of an output


FN = "fn://bench.fn"  # a map's function, as the model knows it
ROW_GROUP_IN = 64 * MiB  # the files' bytes of a compact's row group, 1,048,576 rows of ~64 B


def map_job(work: Work) -> MapJob | None:
    if work.job not in ("map", "pack", "compact"):
        return None
    gather = "" if work.job == "map" else work.job
    return MapJob("bench:fn", FN, writes=True, gather=gather, target=work.target,
                  name="part" if gather else "")


def requests(op: Op, src: str, dst: str, piped: bool = False, work: Work = Work(),
             streams: bool = False) -> list[Req]:
    """The requests a worker makes for an op, in order."""
    f, k = op.file, op.kind
    tkey = f.type_key if f else ""
    size = op.end - op.start if k in (OpKind.PART, OpKind.COPY_PART) else (f.size if f else 0)
    if k in (OpKind.CHECK, OpKind.HASH):  # HASH_AHEAD chunks side by side: of both ends, in
        # turn, to check; digested in order to hash, as fast as one core
        key = tkey if k is OpKind.CHECK else hash_key(tkey, op.algos)
        chunks = [min(STREAM_CHUNK, op.end - at) for at in range(op.start, op.end, STREAM_CHUNK)]
        return [Req(ep, "r", "r", key, sum(chunks[i:i + HASH_AHEAD]),
                    parts=tuple(chunks[i:i + HASH_AHEAD]))
                for ep in ((src, dst) if k is OpKind.CHECK else (src,))
                for i in range(0, len(chunks), HASH_AHEAD)] or [
            Req(ep, "r", "r", key, 0) for ep in ((src, dst) if k is OpKind.CHECK else (src,))]
    if k is OpKind.RESTORE:
        return [Req(src, "u", "w", "restore", 0)]
    if k is OpKind.MAP:  # read, the function in the thread, and what it returns written
        if op.members:
            sizes = [m.size for m in op.members]
            if streams:  # its output written as they are read: a shard's tar, or compact's
                # join, a file at a time
                return [Req(src, "p", "r", op.members[0].type_key, sum(sizes[i:i + READERS]),
                            keys=int(i == 0), parts=tuple(sizes[i:i + READERS]))
                        for i in range(0, len(sizes), READERS)]
            reads = [Req(src, "r", "r", op.members[0].type_key, sum(sizes[i:i + READERS]),
                         parts=tuple(sizes[i:i + READERS])) for i in range(0, len(sizes), READERS)]
        elif op.end or f is None or map_ranges(f) == 1:
            reads = [Req(src, "r", "r", tkey, op.end - op.start if op.end else size)]
        else:  # ranges, HASH_AHEAD side by side
            n = [min(MAP_RANGE, size - at) for at in range(0, size, MAP_RANGE)]
            reads = [Req(src, "r", "r", tkey, sum(n[i:i + HASH_AHEAD]),
                         parts=tuple(n[i:i + HASH_AHEAD])) for i in range(0, len(n), HASH_AHEAD)]
        given = sum(r.size for r in reads)
        return [*reads, Req(FN, "f", "f", tkey, given),
                Req(dst, "w", "w", tkey, int(given * work.fn_out))]
    if pipes(op, size, piped):
        return [Req(src, "p", "r", tkey, size)]  # and one to the destination: see World
    if k in (OpKind.FILE, OpKind.PART):
        return [Req(src, "r", "r", tkey, size), Req(dst, "w", "w", tkey, size)]
    if k is OpKind.STREAM:
        out = [Req(dst, "u", "w", "open", 0)]
        for at in range(0, size, STREAM_CHUNK):
            n = min(STREAM_CHUNK, size - at)
            out += [Req(src, "r", "r", tkey, n), Req(dst, "w", "w", tkey, n)]
        return [*out, Req(dst, "u", "w", "commit", 0)]
    if k in (OpKind.COPY, OpKind.COPY_PART, OpKind.RENAME):
        return [Req(dst, "c", "w", tkey, size)]
    if k is OpKind.START:
        return [Req(src, "m", "r", "head", 0), Req(dst, "u", "w", "start", 0)]
    if k is OpKind.DELETE:
        n = len(op.spent)
        at, looked = (dst, src) if op.mirror else (src, dst)
        first = [Req(looked, "m", "r", "lookup", n)] if op.mirror else (
            [Req(looked, "m", "r", "head", 0)] * n if op.check else [])
        return [*first, Req(at, "d", "w", "", n, keys=n)]
    if k is OpKind.FINALIZE:
        return [Req(dst, "u", "w", "finalize", len(op.parts))]
    return [Req(dst, "u", "w", "abort", 0)]


def answer(i: int, op: Op) -> OpResult:
    if op.kind is OpKind.START:
        assert op.file is not None
        return OpResult(i, Outcome.DONE, etag=f"upload-{op.file.rel}")
    if op.kind in (OpKind.PART, OpKind.COPY_PART):
        return OpResult(i, Outcome.DONE, etag=f"etag-{op.part}")
    return OpResult(i, Outcome.DONE)


NEXT, TOKEN, WAIT, LATENCY, BYTES, DONE = range(6)


class Thread:
    __slots__ = ("at", "attempt", "cpu", "dims", "factor", "finished", "first", "index", "left",
                 "op", "python", "reqs", "since", "speed", "state", "weight")

    def __init__(self) -> None:
        self.state, self.left, self.at, self.attempt = NEXT, 0.0, 0, 0
        self.index, self.since, self.finished, self.speed, self.weight = -1, 0.0, 0.0, 0.0, 1.0
        self.first = 0.0  # of a piped request: the read's first-byte latency
        # CPU seconds the request under way takes for each byte it moves (or 1, while it runs
        # Python: its CPU is what it waits on), and the share of its speed the cores give it.
        self.cpu, self.factor, self.python = 0.0, 1.0, False
        self.op: Op | None = None
        self.reqs: list[Req] = []
        self.dims: list[tuple[str, ...]] = []


class Running:
    """A unit on its node: its threads, and what its meter counts."""

    def __init__(self, unit: Unit, begins: float) -> None:
        self.unit, self.begins, self.started, self.next = unit, begins, False, 0
        self.threads: list[Thread] = []
        self.results: list[OpResult] = []
        self.stats: dict[tuple[str, str, str], Stats] = {}
        self.requests: dict[tuple[str, str], int] = {}
        self.throttled: dict[tuple[str, str], float] = {}
        self.read = self.written = 0
        self.new: dict[tuple[str, str, str], Stats] = {}  # what it has not told its node yet
        self.told = begins
        self.ran = not tells_ran(unit.map)  # through the map's function, or never says so
        self.burst = max(unit.ops_rate, unit.threads, 1.0)
        self.tokens, self.stamp = self.burst, begins  # full, as a worker's bucket starts
        self.result: UnitResult | None = None
        self.cancelled = False
        self.gil = 0.0  # cores its threads' Python wanted, at the step's start

    def take(self, now: float) -> float:
        """Seconds to wait for a token to start an op; 0 if one was taken."""
        rate = self.unit.ops_rate
        if math.isinf(rate):
            return 0.0
        self.tokens = min(self.burst, self.tokens + (now - self.stamp) * rate)
        self.stamp = now
        if self.tokens >= 1.0 - 1e-9:
            self.tokens = max(0.0, self.tokens - 1.0)
            return 0.0
        # At least a microsecond: a shorter wait can be lost in the clock's rounding, and then
        # no token ever comes.
        return max((1.0 - self.tokens) / rate, 1e-6)


class Ref:
    """What Ray's remote calls return: a unit's result, or a probe's counters."""

    def __init__(self, running: Running | None = None, counters: Counters | None = None) -> None:
        self.running, self.counters = running, counters

    @property
    def ready(self) -> bool:
        return self.counters is not None or (
            self.running is not None and (self.running.result is not None or
                                          self.running.cancelled))


class Overtime(Exception):
    pass


class World:
    def __init__(self, machines: dict[str, Machine], stores: dict[str, Store], src: str,
                 dst: str, dt: float = 0.02, seed: int = 1, limit: float = 900.0,
                 piped: bool = False, work: Work = Work(), streams: bool = False) -> None:
        self.machines, self.stores, self.src, self.dst = machines, stores, src, dst
        self.piped = piped  # reads go to their writes as they arrive, as the route says
        self.streams = streams  # a group's output is written as its files are read
        self.work = work
        self.t, self.dt, self.deadline = START, dt, START + limit
        self.rng = random.Random(seed)
        self.units: list[Running] = []
        self.counted = {n: dict.fromkeys(("rx", "tx", "disk_r", "disk_w", "cpu"), 0.0)
                        for n in machines}
        # Processes started on each node: one for every two CPUs, as cluster.warm starts them
        # while the run gets ready
        self.workers = {n: max(1, m.cpus // 2) for n, m in machines.items()}
        self.issued: dict[tuple[str, str], float] = {}  # requests this step, by store and class
        # Batch deletes under way: (store and class, keys a second, from, until). S3 deletes a
        # batch's keys one by one in the 1.5 s its request takes; counted when it was sent, a
        # batch of 1,000 alone came to a second's worth of keys, and deletes at 3,500 keys a
        # second, all S3 takes, looked overloaded half of the time.
        self.batches: list[tuple[tuple[str, str], float, float, float]] = []
        self.load: dict[tuple[str, str], float] = {}  # requests a second, over about a second
        # What units told each node's probe since the dispatcher last looked, and when a store
        # last throttled one there.
        self.heard: dict[str, dict[tuple[str, str, str], Stats]] = {}
        self.heard_throttled: dict[str, dict[tuple[str, str], float]] = {}
        self.heard_ran: dict[str, list[int]] = {}
        self.throttles = 0
        self.level: dict[str, float] = {}  # a thread's share of a node's cores, where they are full

    # -- what Ray and the probes see ----------------------------------------------------------

    def launch(self, unit: Unit, _probe: Any) -> Ref:
        here = sum(1 for r in self.units if r.unit.node == unit.node)
        cold = here >= self.workers[unit.node]
        self.workers[unit.node] += cold
        running = Running(unit, self.t + (COLD if cold else WARM) * self.rng.uniform(0.5, 1.5))
        self.units.append(running)
        return Ref(running)

    def cancel(self, ref: Ref) -> None:
        r = ref.running
        if r is not None and r.result is None and not r.cancelled:
            r.cancelled = True
            self.units.remove(r)

    def counters(self, node: str) -> Counters:
        c, m = self.counted[node], self.machines[node]
        mem = sum(r.unit.memory for r in self.units if r.unit.node == node)
        ends = self.heard_throttled.pop(node, {})
        return Counters(self.t, int(c["rx"]), int(c["tx"]), int(c["disk_r"]), int(c["disk_w"]),
                        c["cpu"], 0, int(mem), int(m.memory), 0, int((c["rx"] + c["tx"]) / 1448),
                        self.heard.pop(node, {}), {k: self.t - t for k, t in ends.items()},
                        tuple(self.heard_ran.pop(node, ())))

    def held(self) -> float:
        return sum(r.unit.num_cpus for r in self.units)

    def alive(self, only: str = "") -> dict[str, cluster.NodeInfo]:
        return {n: info(n, m) for n, m in self.machines.items() if only in ("", n)}

    # -- time --------------------------------------------------------------------------------

    def advance(self, seconds: float, stop: Callable[[], bool] = lambda: False) -> None:
        until = self.t + seconds
        while self.t < until - 1e-9 and not stop():
            self.step(min(self.dt, until - self.t))

    def step(self, dt: float) -> None:
        if self.t > self.deadline:
            raise Overtime(f"still running after {self.deadline - START:.0f} simulated seconds")
        now = self.t
        live = []
        for r in self.units:
            if not r.started and r.begins <= now:
                r.started, r.stamp = True, now
                r.threads = [Thread() for _ in range(max(1, r.unit.threads))]
            if r.started:
                live.append(r)
        sharing: dict[tuple[str, ...], float] = {}  # the weights of the transfers through each
        for r in live:
            for th in r.threads:
                if th.state == BYTES:
                    for d in th.dims:
                        sharing[d] = sharing.get(d, 0.0) + th.weight
        self._share_cores(live, sharing)
        for r in live:
            for th in r.threads:
                if th.state != DONE:
                    self._advance(th, r, now, dt, sharing)
        self.t = now + dt
        for key, rate, start, _ in self.batches:
            if start <= now:
                self.issued[key] = self.issued.get(key, 0.0) + rate * dt
        self.batches = [b for b in self.batches if b[3] > self.t]
        for key, n in self.issued.items():
            self.load[key] = self.load.get(key, 0.0) + (n / dt - self.load.get(key, 0.0)) * min(
                1.0, dt)
        for key in self.load:
            if key not in self.issued:
                self.load[key] *= 1 - min(1.0, dt)
        self.issued.clear()
        for r in live:
            if all(th.state == DONE for th in r.threads):
                self._finish(r)
            elif self.t >= r.told + REPORT:
                self._report(r)

    def _report(self, r: Running) -> None:
        """What the unit finished since it last told its node's probe, as its worker does."""
        heard = self.heard.setdefault(r.unit.node, {})
        for key, st in r.new.items():
            heard.setdefault(key, Stats()).merge(st)
        ends = self.heard_throttled.setdefault(r.unit.node, {})
        for key, t in r.throttled.items():
            if t > r.told:
                ends[key] = max(ends.get(key, t), t)
        r.new, r.told = {}, r.told + REPORT

    def _finish(self, r: Running) -> None:
        end = max(th.finished for th in r.threads)
        r.result = UnitResult(
            r.unit.uid, end - r.begins, sorted(r.results, key=lambda x: x.index), r.stats,
            r.read, r.written, r.requests, {k: end - t for k, t in r.throttled.items()},
            peak=self.peak(r.unit), fresh=r.new)
        self.units.remove(r)

    def cpu_of(self, req: Req) -> float:
        """CPU seconds a request really takes."""
        python, per_byte = self.cpu_split(req)
        return python + per_byte * (0 if req.side == "f" else req.size)

    def cpu_split(self, req: Req) -> tuple[float, float]:
        """A request's CPU: seconds of Python, which holds its process's one interpreter, and
        seconds for each byte, which do not (TLS, copies and digests in C). A transfer takes
        what the priors say; a map's function, all Python, what the work says; a hash its
        digests on top of its read."""
        if req.side == "f":
            return 0.001 + req.size * self.work.fn_cpu, 0.0
        if req.side == "p":
            r, w = (self.cpu_split(one) for one in halves(req, self.dst))
            joined = req.size * self.work.fn_cpu if self.streams and req.parts else 0.0
            return r[0] + w[0] + joined, r[1] + w[1]  # a group's files joined as they come
        p = PRIORS[endpoint_kind(req.ep)][req.side]
        return max(1, len(req.parts)) * p.c0, p.c1 + (self.work.digest if "#" in req.tkey else 0)

    def _rate(self, th: Thread, sharing: dict[tuple[str, ...], float]) -> float:
        """Its speed through all it shares with other transfers, and one core at most."""
        rate = th.speed
        for d in th.dims:
            rate = min(rate, self.cap(d) * th.weight / max(sharing.get(d, 0.0), th.weight))
        return min(rate, 1 / th.cpu) if th.cpu else rate

    def _share_cores(self, live: list[Running], sharing: dict[tuple[str, ...], float]) -> None:
        """What share of that speed each thread's cores give it this step. A process runs one
        thread of Python at a time, so the Python of a unit's threads shares a core; and a node
        gives each thread that wants more than an equal share of its cores that share, and the
        others what they want, as a kernel's scheduler does."""
        wants: dict[str, list[tuple[Thread, float]]] = {}
        self.level = {}
        for r in live:
            busy = [(th, self._rate(th, sharing) * th.cpu) for th in r.threads
                    if th.state == BYTES and th.cpu]
            python = r.gil = sum(u for th, u in busy if th.python)
            out = wants.setdefault(r.unit.node, [])
            for th, u in busy:
                th.factor = 1.0
                if python > 1 and th.python:
                    th.factor, u = 1 / python, u / python
                out.append((th, u))
        for node, busy in wants.items():
            left = float(self.machines[node].cpus)
            if sum(u for _, u in busy) <= left:
                continue
            busy.sort(key=lambda x: x[1])
            for i, (_, u) in enumerate(busy):
                share = left / (len(busy) - i)
                if u > share:
                    for other, v in busy[i:]:
                        other.factor *= share / v
                    self.level[node] = share
                    break
                left -= u

    def _contended(self, th: Thread, r: Running, sharing: dict[tuple[str, ...], float]) -> float:
        """The share of its speed a thread that starts to use a core during a step gets: what
        those that used one at its start were given. Given all of it, ops whose Python took
        less than a step ran at full speed however many shared the cores, and a node of 32
        CPUs used 46."""
        gil = 1 / (1 + r.gil) if th.python else 1.0  # its share of its process's interpreter
        want = self._rate(th, sharing) * th.cpu * gil
        return gil * min(1.0, self.level.get(r.unit.node, math.inf) / want) if want else 1.0

    def peak(self, unit: Unit) -> int:
        """The most a unit's process held: what each thread holds of the op it runs, at the
        most, past what the process takes before any data. A map's function holds the file
        and what it returns; a whole file read before its write, it and a copy of part of it;
        a piped one or a chunk, its buffers."""
        def held(op: Op) -> float:
            size = op_size(op)
            if op.kind is OpKind.MAP and op.members and self.streams:  # as the worker holds a
                # group written as read: READERS files read ahead, and what waits to be sent
                ahead = sum(sorted((m.size for m in op.members), reverse=True)[:READERS])
                sent = (min(size, ROW_GROUP_IN) * (1 + self.work.fn_out) + (UPLOADS + 1)
                        * MIN_PART) if self.work.job == "compact" else HELD
                return ahead * (1 + self.work.fn_out) + sent
            if op.kind is OpKind.MAP:
                return size * (1 + self.work.fn_out)
            if op.kind in (OpKind.FILE, OpKind.PART):
                return 2 * min(size, HELD) if pipes(op, size, self.piped) else 1.5 * size
            if op.kind is OpKind.HASH:
                return min(size, HASH_AHEAD * STREAM_CHUNK)
            if op.kind in (OpKind.CHECK, OpKind.STREAM):
                return 2 * min(size, STREAM_CHUNK)
            return CONNECTION
        most = max((held(op) for op in unit.ops), default=0.0)
        return int(OVERHEAD + min(max(1, unit.threads), len(unit.ops)) * most)

    def cap(self, dim: tuple[str, ...]) -> float:
        kind, who = dim[0], dim[1]
        if kind in ("rx", "tx"):
            return self.machines[who].nic
        if kind == "disk_r":
            return self.machines[who].disk_r
        if kind == "disk_w":
            return self.machines[who].disk_w
        if kind == "proc":
            return self.machines[who].process
        store = self.stores[who]
        return store.copy_bandwidth if kind == "copy" else store.bandwidth

    def _dims(self, req: Req, r: Running) -> tuple[list[tuple[str, ...]], float]:
        if req.side == "f":  # in the thread: only the cores limit it
            return [], math.inf
        store, node = self.stores[req.ep], r.unit.node
        # Connections differ in speed; a group's files are read on a connection each.
        jitter = self.rng.uniform(0.7, 1.3)
        spread = jitter * max(1, len(req.parts))
        if req.side == "p":  # through the read's side and the write's, at the slower's speed:
            dst = self.stores[self.dst]  # the write on one connection
            dims = [("proc", node, str(r.unit.uid)), ("disk_r" if store.local else "rx", node),
                    ("disk_w" if dst.local else "tx", node)]
            dims += [("out", req.ep)] if math.isfinite(store.bandwidth) else []
            dims += [("in", self.dst)] if math.isfinite(dst.bandwidth) else []
            return dims, min(store.stream * spread, dst.stream * jitter)
        if req.side == "c":
            return ([("copy", req.ep)] if math.isfinite(store.copy_bandwidth) else []), (
                store.copy_stream * spread)
        dims: list[tuple[str, ...]] = [("proc", node, str(r.unit.uid))]
        if req.side == "r":
            dims.append(("disk_r" if store.local else "rx", node))
        else:
            dims.append(("disk_w" if store.local else "tx", node))
        if math.isfinite(store.bandwidth):
            dims.append(("out" if req.side == "r" else "in", req.ep))
        return dims, store.stream * spread

    def _latency(self, req: Req, load: float, limit: float) -> float:
        store = self.stores[req.ep]
        base = {"r": store.first_byte, "w": store.write_latency, "c": store.copy_latency,
                "m": store.meta_latency, "u": store.meta_latency,
                "d": store.delete_latency + req.size * store.delete_key}[req.side]
        rho = min(load / limit, 2.0) if math.isfinite(limit) else 0.0
        # A store slows a little as it nears its limit, and no two requests take the same time.
        # A batch's keys, each a request of its own, vary as their mean does: on 20 December
        # units of single deletes took 3-7% longer than predicted, where one draw for the whole
        # batch made it 9%.
        return base * (1 + 0.5 * rho**4) * self.rng.lognormvariate(0.0, 0.4 / math.sqrt(req.keys))

    def _issue(self, th: Thread, r: Running, now: float) -> None:
        """Send the thread's next request; a throttled one starts the op again later."""
        req = th.reqs[th.at]
        if req.side == "f":  # a map's function asks no store
            r.requests[(req.ep, req.side)] = r.requests.get((req.ep, req.side), 0) + 1
            th.state, th.left, th.since = LATENCY, 0.0, now
            return
        sent = [req] if req.side != "p" else [
            one for one in halves(req, self.dst) if one.keys]
        latency, throttled = 0.0, False
        for one in sent:  # a piped read's write starts after its first byte
            store, key = self.stores[one.ep], (one.ep, one.cls)
            r.requests[(one.ep, one.side)] = r.requests.get((one.ep, one.side), 0) + one.keys
            limit = store.reads if one.cls == "r" else store.writes
            load = self.load.get(key, 0.0)
            throttled |= load > limit and self.rng.random() > limit / load
            if throttled:  # SlowDown comes back at once, not after the work it refused
                self.issued[key] = self.issued.get(key, 0.0) + 1
                latency += store.meta_latency * self.rng.lognormvariate(0.0, 0.4)
                req = one
                break
            took = self._latency(one, load, limit)
            if one.parts:  # a pool: one's wait for its first byte passes in the others' Python
                took = max(0.0, took - (len(one.parts) - 1) * self.cpu_split(one)[0] / len(
                    one.parts))
            if one.keys > 1:
                self.batches.append((key, one.keys / took, now + latency, now + latency + took))
            else:
                self.issued[key] = self.issued.get(key, 0.0) + 1
            latency += took
            th.first = latency if one.side == "r" else th.first
        if throttled:
            self.throttles += 1
            r.throttled[(req.ep, req.side)] = now
            if th.attempt + 1 >= ATTEMPTS:
                r.results.append(OpResult(th.index, Outcome.RETRY, "attempts exhausted"))
                th.state = NEXT
                return
            backoff = self.rng.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2 ** th.attempt))
            th.attempt += 1
            th.state, th.left, th.at = WAIT, latency + backoff, 0
            return
        th.state, th.left, th.since = LATENCY, latency, now

    def _complete(self, th: Thread, r: Running, now: float) -> None:
        req = th.reqs[th.at]
        # As the worker times them: a piped read until its last byte, and its write from the
        # read's first byte on.
        timed = [(req, now - th.since)] if req.side != "p" else list(zip(
            halves(req, self.dst), (now - th.since, now - th.since - th.first), strict=True))
        if req.side == "p" and self.streams and req.parts:  # each file's join, or tar
            # entry, is timed as the function's work, as the worker times it
            assert th.op is not None and th.op.file is not None
            for size in req.parts:
                for into in (r.stats, r.new):
                    into.setdefault((FN, "f", th.op.file.type_key), Stats()).add(
                        size, size * self.work.fn_cpu, size * self.work.fn_cpu)
        for one, seconds in timed:
            cpu = self.cpu_of(one)  # spent while its bytes moved: see _advance
            for size in one.parts or (one.size,):  # a group's files each timed by itself
                for into in (r.stats, r.new):
                    into.setdefault((one.ep, one.side, one.tkey), Stats()).add(
                        size, seconds, cpu * size / one.size if one.parts else cpu)
            if one.side == "r":
                r.read += one.size
            elif one.side == "w":
                r.written += one.size
        th.at += 1
        if th.at < len(th.reqs):
            self._issue(th, r, now)
        else:
            assert th.op is not None
            r.results.append(answer(th.index, th.op))
            th.state = NEXT
        if not r.ran and self._ran(r):  # as its worker tells the probe, at once
            r.ran = True
            self.heard_ran.setdefault(r.unit.node, []).append(r.unit.uid)

    @staticmethod
    def _ran(r: Running) -> bool:
        """Whether every op of the unit is through the map's function, or has ended."""
        if r.next < len(r.unit.ops):
            return False
        for th in r.threads:
            if th.op is None or th.state == DONE:
                continue
            if th.state in (TOKEN, WAIT):  # its op not begun
                return False
            sides = [q.side for q in th.reqs]
            if th.at <= sides.index("f") if "f" in sides else th.at < len(th.reqs):
                return False
        return True

    def _move(self, th: Thread, r: Running, req: Req,
              sharing: dict[tuple[str, ...], float]) -> None:
        """Start moving the request's bytes."""
        th.state, th.left, th.python = BYTES, float(req.size), False
        th.dims, th.speed = self._dims(req, r)
        # TCP shares a link unevenly; a group's reads are a connection each.
        th.weight = self.rng.uniform(0.5, 1.5) * max(1, len(req.parts))
        th.cpu = self.cpu_split(req)[1]
        th.factor = self._contended(th, r, sharing)

    def _advance(self, th: Thread, r: Running, now: float, budget: float,
                 sharing: dict[tuple[str, ...], float]) -> None:
        """Run one thread for `budget` seconds from `now`, through as many states as fit."""
        node = r.unit.node
        while budget > 1e-12:
            s = th.state
            if s == NEXT:
                if r.next >= len(r.unit.ops):
                    th.state, th.finished = DONE, now
                    return
                th.index, th.op, th.attempt = r.next, r.unit.ops[r.next], 0
                th.reqs = requests(th.op, self.src, self.dst, self.piped, self.work,
                                   self.streams)
                r.next += 1
                th.state = TOKEN
            elif s == TOKEN:
                wait = r.take(now)
                if wait > 0:
                    th.state, th.left = WAIT, wait
                else:
                    th.at = 0
                    self._issue(th, r, now)
            elif s == WAIT:
                used = min(budget, th.left)
                th.left -= used
                budget -= used
                now += used
                if th.left <= 1e-12:
                    th.state = TOKEN
            elif s == LATENCY:
                used = min(budget, th.left)
                th.left -= used
                budget -= used
                now += used
                if th.left > 1e-12:
                    return
                req = th.reqs[th.at]
                python, _ = self.cpu_split(req)
                if python:  # its Python first, at one core at most
                    th.state, th.left, th.dims, th.speed, th.weight, th.cpu, th.python = \
                        BYTES, python, [], 1.0, 1.0, 1.0, True
                    th.factor = self._contended(th, r, sharing)
                elif req.size:
                    self._move(th, r, req, sharing)
                else:
                    self._complete(th, r, now)
            elif s == BYTES:
                rate = self._rate(th, sharing) * th.factor
                moved = min(th.left, rate * budget)
                used = moved / rate
                th.left -= moved
                budget -= used
                now += used
                for d in th.dims:
                    if d[0] in ("rx", "tx", "disk_r", "disk_w"):
                        self.counted[node][d[0]] += moved
                self.counted[node]["cpu"] += moved * th.cpu
                if th.left > 0:
                    return
                req = th.reqs[th.at]
                if th.python and req.size and req.side != "f":  # then its bytes
                    self._move(th, r, req, sharing)
                else:
                    self._complete(th, r, now)
            else:
                return


class FakeRay:
    """The calls the dispatcher makes to Ray, answered from the world."""

    def __init__(self, world: World) -> None:
        self.world = world

    def wait(self, refs: list[Any], num_returns: int = 1, timeout: float | None = None,
             **_: Any) -> tuple[list[Any], list[Any]]:
        if timeout:
            self.world.advance(timeout, lambda: sum(r.ready for r in refs) >= num_returns)
        ready = [r for r in refs if r.ready][:num_returns]
        chosen = set(map(id, ready))
        return ready, [r for r in refs if id(r) not in chosen]

    def get(self, ref: Ref) -> Any:
        if ref.counters is not None:
            return ref.counters
        assert ref.running is not None
        if ref.running.result is None:
            raise TaskCancelledError()
        return ref.running.result

    def cancel(self, ref: Ref, force: bool = False) -> None:
        self.world.cancel(ref)

    def kill(self, actor: Any) -> None:
        pass

    def cluster_resources(self) -> dict[str, float]:
        return {"CPU": float(sum(m.cpus for m in self.world.machines.values()))}

    def available_resources(self) -> dict[str, float]:
        return {"CPU": self.cluster_resources()["CPU"] - self.world.held()}

    def options(self, **_: Any) -> Any:
        return SimpleNamespace(remote=self.world.launch)


def node_id(i: int) -> str:
    """A node ID as Ray makes them, 28 bytes in hex, that starts with the node's number."""
    return f"{i:02x}".ljust(56, "0")


def info(node: str, m: Machine) -> cluster.NodeInfo:
    return cluster.NodeInfo(node, float(m.cpus), 0.7 * m.memory, f"10.0.0.{int(node[:2], 16)}")


class Traced(Dispatcher):
    """Records every estimate, and what each node carried, once a second."""

    trace: list[dict[str, Any]]

    def _tick(self, now: float) -> None:
        super()._tick(now)
        row: dict[str, Any] = {"t": now - self.started, "done": self.ledger.done_bytes,
                               "files": self.ledger.done_files,
                               "deleted": self.ledger.counts["deleted"]}
        for name, node in self.nodes.items():
            for dim in ("rx", "tx", "disk_r", "disk_w", "cpu", "proc"):
                row[f"{name}.{dim}"] = node.res[dim].cap
                row[f"{name}.{dim}.used"] = node.rates.get(dim, 0.0)
                row[f"{name}.{dim}.admitted"] = node.demand.get(dim, 0.0)
            row[f"{name}.held"], row[f"{name}.running"] = node.held, node.running
            row[f"{name}.ran"] = node.ran
        for key, r in self.ep_res.items():
            row[key] = r.cap
            row[f"{key}.used"] = self.ep_used.get(key, 0.0)
            row[f"{key}.measured"] = r.peaks[-1] if r.peaks else 0.0
        self.trace.append(row)


@dataclass
class Scenario:
    name: str
    machines: dict[str, Machine]
    stores: dict[str, Store]
    src: str
    dst: str
    files: list[FileMeta]
    copy: bool = False  # the stores copy the bytes, not the nodes
    limit: float = 900.0
    move: bool = False  # each source is deleted once copied
    purge: bool = False  # rayferry delete: the files are deleted, not copied
    work: Work = field(default_factory=Work)


@dataclass
class Record:
    seconds: float
    trace: list[dict[str, Any]]
    cuts: list[tuple[float, str]]
    summary: dict[str, Any]
    throttles: int
    world: World = field(repr=False)

    def series(self, key: str) -> list[tuple[float, float]]:
        return [(row["t"], row.get(key, math.nan)) for row in self.trace]


class _Cuts(logging.Handler):
    def __init__(self, world: World) -> None:
        super().__init__(logging.INFO)
        self.world, self.seen = world, list[tuple[float, str]]()

    def emit(self, record: logging.LogRecord) -> None:
        msg = record.getMessage()
        if " -> " in msg:
            self.seen.append((self.world.t - START, msg))


def backend(uri: str, store: Store) -> Any:
    return SimpleNamespace(spec=Spec(uri), caps=POSIX if store.local else S3, endpoint=uri,
                           network=not store.local)


@contextlib.contextmanager
def simulated(world: World) -> Iterator[FakeRay]:
    fake = FakeRay(world)
    clock = SimpleNamespace(monotonic=lambda: world.t, sleep=world.advance)
    with contextlib.ExitStack() as stack:
        for name in ("wait", "get", "cancel", "kill", "cluster_resources", "available_resources"):
            stack.enter_context(mock.patch.object(dispatch.ray, name, getattr(fake, name)))
        stack.enter_context(mock.patch.object(dispatch, "time", clock))
        stack.enter_context(mock.patch.object(dispatch, "run_unit", fake))
        stack.enter_context(mock.patch.object(cluster, "alive_nodes", world.alive))
        yield fake


def run(sc: Scenario, state_dir: str, dt: float = 0.02, piped: bool = True,
        seed: int = 1) -> Record:
    """piped: whether the worker hands reads to writes as they arrive, as it does between
    stores that can (S3 over HTTPS, with awscrt where it is to send a CRC32C, and disks).
    seed: the world's chance, in connections' speeds and requests' times."""
    src, dst = backend(sc.src, sc.stores[sc.src]), backend(sc.dst, sc.stores[sc.dst])
    dst.caps = replace(dst.caps, pipe_to=piped)  # it takes what is piped to it, as the route says
    local, work = sc.stores[sc.dst].local, sc.work
    job = {"pack": "map", "compact": "map"}.get(work.job, work.job)
    route = Route(sc.src, sc.dst, src.network, dst.network, sc.copy, False, False, dst.caps,
                  piped and not sc.copy, job="delete" if sc.purge else job, algos=work.algos,
                  restore=(1, "Standard") if job == "restore" else (0, ""), map=map_job(work))
    # as worker._gather decides: piped stands for the destination's pipe_to here, and a local
    # store for one with directories
    streams = (work.job == "pack" and route.piped) or (
        work.job == "compact" and dst.caps.multipart and not local)
    world = World(sc.machines, sc.stores, sc.src, sc.dst, dt=dt, limit=sc.limit,
                  piped=route.piped, work=work, seed=seed, streams=bool(streams))
    cfg = ScanConfig(overwrite="if-different", run_start=0.0, dst_dirs=local, purge=sc.purge,
                     check=job == "check")
    handler = _Cuts(world)
    log = logging.getLogger("rayferry")
    old = log.level
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    try:
        with simulated(world):
            state = State(Spec(state_dir), sc.src, sc.dst, {})
            disp = Traced(src, dst, route, cfg, state, Model(), verify=False, move=sc.move,
                          max_bps=None)
            disp.trace = []
            found = {}
            for node, m in sc.machines.items():
                probe = SimpleNamespace(counters=SimpleNamespace(
                    remote=lambda node=node: Ref(counters=world.counters(node))))
                pf = Preflight(ok=True, cpu_limit=float(m.cpus), mem_limit=int(m.memory),
                               disk_w_bps=m.probed_disk_w if local else None,
                               disk_r_bps=m.probed_disk_r if sc.stores[sc.src].local else None)
                found[node] = (info(node, m), probe, pf)
            disp.add_nodes(found)
            disp.plan.add(sc.files)  # a delete's, into batches as the dispatcher fills units
            disp.run([])
            summary = disp.summary()
    finally:
        log.removeHandler(handler)
        log.setLevel(old)
    return Record(world.t - START, disp.trace, handler.seen, summary, world.throttles, world)


# -- scenarios: each a scaled-down run from the logs ------------------------------------------


def mixed(rng: random.Random, classes: list[tuple[int, int, int]], ext: str = ".bin",
          ) -> list[FileMeta]:
    """Files whose sizes are spread evenly in log scale within each (count, low, high) class."""
    out = []
    for count, low, high in classes:
        for _ in range(count):
            size = int(math.exp(rng.uniform(math.log(low), math.log(high))))
            rel = f"d{len(out) % 97:02}/f{len(out):07}{ext}"
            out.append(FileMeta(rel, size, version="v1", type_key=type_of(rel, None)))
    return out


def s3_to_disk() -> Scenario:
    """S3 to the NVMe disk of one m6id.8xlarge: 47,302 files, 50 GB. JuiceFS took 37-40 s;
    Rayferry 52-57 s, with the disk's estimate cut below what the network card carries."""
    files = mixed(random.Random(1), [(40_000, 4096, 64 * 1024), (5_000, 64 * 1024, MiB),
                                     (2_000, MiB, 16 * MiB), (300, 16 * MiB, 256 * MiB),
                                     (2, 5 * GiB, 5 * GiB + 1)])
    return Scenario("s3-to-disk", {node_id(0): Machine(probed_disk_w=1.16e9)},
                    # Spread over a hundred prefixes, which S3 serves 5,500 reads a second each.
                    {"s3://src": Store(reads=50_000), "file:///mnt/local_storage/bench": nvme()},
                    "s3://src", "file:///mnt/local_storage/bench", files)


def streamed(nodes: int = 8, total: float = 400e9) -> Scenario:
    """Parquet files of ~94 MB between S3 buckets, every byte through eight m6i.8xlarge. On
    1.1 TB JuiceFS took 101-109 s and Rayferry 117-146, with the source bucket's estimate cut
    from 11.7 to 7.5 GB/s in 16 s."""
    n = int(total / 94e6)
    files = mixed(random.Random(3), [(n, 60_000_000, 140_000_000)], ".parquet")
    return Scenario(f"streamed-{nodes}", {node_id(i): Machine() for i in range(nodes)},
                    {"s3://src": Store(), "s3://dst": Store()}, "s3://src", "s3://dst", files)


def small_copies(count: int = 100_000) -> Scenario:
    """Small objects copied inside S3, which allows 3,500 writes a second to a prefix."""
    files = mixed(random.Random(4), [(count, 4096, 64 * 1024)])
    return Scenario("small-copies", {node_id(0): Machine()},
                    {"s3://src": Store(), "s3://dst": Store()}, "s3://src", "s3://dst", files,
                    copy=True)


def far_store(nodes: int = 4, bandwidth: float = 2e9, total: float = 120e9) -> Scenario:
    """A source that gives the cluster less than its network cards take: another region."""
    files = mixed(random.Random(5), [(int(total / 94e6), 60_000_000, 140_000_000)], ".parquet")
    return Scenario("far-store", {node_id(i): Machine() for i in range(nodes)},
                    {"s3://src": Store(first_byte=0.08, bandwidth=bandwidth), "s3://dst": Store()},
                    "s3://src", "s3://dst", files)


def coarse(total: float = 60e9) -> Scenario:
    """Eight CPUs and a 12.5 Gbit/s card: units take coarse shares of the node, which fills its
    CPUs well before its network card."""
    files = mixed(random.Random(6), [(int(total / 300e6), 150_000_000, 600_000_000)], ".parquet")
    return Scenario("coarse", {node_id(0): Machine(cpus=8, memory=64e9)},
                    {"s3://src": Store(), "s3://dst": Store()}, "s3://src", "s3://dst", files)


def small_moves(count: int = 100_000) -> Scenario:
    """The small copies, moved: each source is deleted once copied, a thousand keys a request.
    S3 counts every key against the source's 3,500 writes a second."""
    return replace(small_copies(count), name="small-moves", move=True)


def deletes(count: int = 100_000) -> Scenario:
    """rayferry delete of small objects under one prefix: S3 takes 3,500 keys a second."""
    return replace(small_copies(count), name="deletes", purge=True)


SCENARIOS = {f.__name__: f for f in (s3_to_disk, streamed, small_copies, far_store, coarse,
                                     small_moves, deletes)}


def show(sc: Scenario, out: Record, every: int = 2) -> None:
    gb = sum(f.size for f in sc.files) / 1e9
    print(f"== {sc.name}: {len(sc.files)} files, {gb:.1f} GB, {out.seconds:.1f} s simulated, "
          f"{out.throttles} throttled requests, status {out.summary['status']}")
    print("units:", out.summary["units"])
    nodes = list(sc.machines)
    eps = [k for k in out.trace[-1] if "|" in k and "." not in k.rsplit("|", 1)[1]]
    for row in out.trace[::every]:
        parts = [f"t {row['t']:5.1f} done {row['done'] / 1e9:6.1f}"]
        for dim in ("rx", "tx", "disk_r", "disk_w", "cpu"):  # carried/admitted/estimate
            unit = 1.0 if dim == "cpu" else 1e9
            used, adm, cap = (sum(row[f"{n}.{dim}{x}"] for n in nodes) / unit
                              for x in (".used", ".admitted", ""))
            if used or adm:
                parts.append(f"{dim} {used:.3g}/{adm:.3g}/{cap:.3g}")
        parts.append(f"held {sum(row[f'{n}.held'] for n in nodes):.1f} "
                     f"run {sum(row[f'{n}.running'] for n in nodes)}")
        for k in eps:
            if math.isfinite(row[k]):  # measured/admitted/estimate
                parts.append(f"{k} {row[f'{k}.measured']:.3g}/{row[f'{k}.used']:.3g}/"
                             f"{row[k]:.3g}")
        print(" | ".join(parts))
    for t, msg in out.cuts:
        print(f"  cut at {t:5.1f}: {msg}")


def main(names: list[str]) -> None:
    for name in names or list(SCENARIOS):
        sc = SCENARIOS[name]()
        began = time.perf_counter()
        with tempfile.TemporaryDirectory() as tmp:
            out = run(sc, tmp)
        print(f"({time.perf_counter() - began:.1f} s to simulate)")
        show(sc, out)


if __name__ == "__main__":
    main(sys.argv[1:])
