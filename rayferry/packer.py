"""Size queues, lazy carving of units, demand vectors and the alignment choice.

A unit's demand is a vector of rates (bytes in and out, requests, CPU) over its predicted
duration. Its num_cpus is the node's CPU count times its largest share of any node resource,
so Ray's usual admission (sum of num_cpus <= CPU) keeps every node resource within capacity.
"""

from __future__ import annotations

import heapq
import itertools
import math
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from itertools import islice, takewhile

from rayferry.backends.base import POOL, Caps, GiB, MiB
from rayferry.meta import BATCHED, FileMeta, MapJob, Op, OpKind
from rayferry.model import MAP_HELD, Model
from rayferry.pipe import HELD

KiB = 1024
LIMITS = (64 * KiB, MiB, 16 * MiB, 256 * MiB)  # queues 0-3 hold whole files below these sizes
RANGE, META = 4, 5
QUEUE_NAMES = ("<64KiB", "<1MiB", "<16MiB", "<256MiB", "parts", "meta")
NODE_DIMS = ("rx", "tx", "disk_r", "disk_w", "cpu")
LADDER = tuple(2 ** (i / 4) for i in range(-24, 17))  # 1/64 ... 16, 19% apart
OP_BYTES = 256 * 1024  # a file's fixed cost, in bytes, when weighing work left
MIN_PART, MAX_PART = 8 * MiB, 512 * MiB
MAX_THREADS = 32
COPY_THREADS = 128  # an op that moves no bytes here only waits on the store's reply
MAX_FILES = 5000
MAX_META = 16  # one thread each: a slow request holds up no more than 15 others
DELETE_SHARE = 4  # units of deletes that fill a store's estimate between them
DELETE_UNIT = 1.0  # seconds a unit of deletes runs, its threads each deleting batch after batch
OVERHEAD = 160 * MiB  # a worker process before any data: 130-150 MiB measured
CONNECTION = 1.4 * MiB  # a thread and its connection, where no data passes through it, for
CONNECTIONS = 220  # so many: threads past that share what the others have allocated
STREAM_CHUNK = 64 * MiB  # what a STREAM op reads and writes at a time
CHECK_PIECE = 256 * MiB  # a larger file is checked in pieces of this size, side by side
# Chunks of a hash's range read side by side, while their digests are made in order: one at a
# time, at a connection's 90 MB/s, an 8 GB file took 90 s and held up the end of a 35 GB hash.
HASH_AHEAD = 8
_STREAMED = (OpKind.FILE, OpKind.PART, OpKind.STREAM)
_SERVER = (OpKind.COPY, OpKind.COPY_PART, OpKind.RENAME)
PIPED_FROM = MiB  # a smaller file comes in a read or two: there is nothing to overlap


def op_size(op: Op) -> int:
    """The bytes an op reads: its range, or its whole file. A restore reads none, nor a look
    for what an archive left."""
    if op.kind is OpKind.MAP and op.check:
        return 0
    if op.kind in (OpKind.PART, OpKind.COPY_PART, OpKind.CHECK, OpKind.HASH, OpKind.RESTORE) or (
            op.kind is OpKind.MAP and op.end):  # a part of a line file that convert splits
        return op.end - op.start
    return op.file.size if op.file else 0


def weight(op: Op) -> int:
    """An op's share of the work as the ledger weighs it: its files' bytes, each file OP_BYTES
    more. A piece of a file weighs its bytes, and the first the file's OP_BYTES too; a restore
    weighs its file, which the ledger holds until it is done. A group weighs its files' bytes
    and one OP_BYTES, not one a file: what runs then seems more than it is, and its last units
    are shorter sooner. A unit of a group reads all its files, then writes the archive, and
    shorter ones keep the card's two directions busy together. Weighed as the ledger weighs
    it, pack small fell from 79% to 75% of what the hardware allows, and compact small's first
    seed from over 67% to 64%."""
    if op.members:
        return sum(m.size for m in op.members) + OP_BYTES
    if op.file is None:
        return 0
    if op.end:
        return op.end - op.start + (OP_BYTES if op.start == 0 else 0)
    return op.file.size + OP_BYTES


def queue_of(size: int) -> int:
    return next((i for i, limit in enumerate(LIMITS) if size < limit), RANGE)


def ladder(x: float, cpu: float) -> float:
    """The nearest, in proportion, of a fixed set of values, so Ray sees few distinct resource
    shapes; past the last, x rounded up; never more than cpu. Not rounded up the ladder: units
    that each keep a core busy, on a node whose estimate was 90% of its CPUs, asked for 1.11
    CPUs each and were given 1.41, and 22 of them held every CPU of a 32-CPU node."""
    if x > LADDER[-1]:
        return min(float(math.ceil(x - 1e-9)), cpu)
    return min(min(LADDER, key=lambda level: abs(math.log(level / max(x, LADDER[0])))), cpu)


def rung(x: float) -> float:
    """The largest of those values within x."""
    return max((level for level in LADDER if level <= x + 1e-9), default=x)


def mem_round(n: int) -> int:
    return 1 << max((max(n, 1) - 1).bit_length(), 26)


def footprint(threads: int, held: int) -> int:
    """Memory a unit uses whose threads each hold up to `held` bytes of a file. As measured:
    about half of them have a second copy of their bytes at any moment, to join, checksum or
    read back, and the one at its peak a third."""
    return OVERHEAD + int(held * (1.5 * threads + 1) if held else (
        min(threads, CONNECTIONS) * CONNECTION))


def held_by(peak: int, threads: int, size: float) -> float:
    """What footprint() says each thread held, per byte of the file it was given, of a unit
    whose memory peaked at `peak`: footprint(threads, size * held_by(...)) == peak."""
    return max(0, peak - OVERHEAD) / (1.5 * threads + 1) / max(size, 1.0)


def memory_for(threads: int, held: int) -> int:
    return mem_round(footprint(threads, held))


def threads_in(budget: float, held: int) -> int:
    """The most threads for which that stays within the budget; at least one."""
    if not held and budget >= footprint(CONNECTIONS, 0):
        return POOL
    return max(1, int((budget - OVERHEAD - held) / (1.5 * held or CONNECTION)))


def part_size(remaining: int, used: int, target: int, caps: Caps) -> int:
    """Bytes for the next part: about target, always finishable within the part limits."""
    left = caps.max_parts - used
    if left <= 1:
        return remaining
    size = max(target, caps.min_part, -(-remaining // left))
    size = min(-(-size // MiB) * MiB, caps.max_part)
    if remaining - size < size // 4 and remaining <= caps.max_part:
        return remaining  # fold a small tail into this part
    return min(size, remaining)


@dataclass(frozen=True, slots=True)
class Route:
    src_ep: str
    dst_ep: str
    src_net: bool
    dst_net: bool
    copy: bool  # copies run inside the stores (or the kernel, for POSIX)
    copy_bytes: bool  # copies still move bytes through the node (POSIX kernel copies)
    rename: bool  # same-filesystem rename (moves only)
    caps: Caps  # destination limits
    piped: bool = False  # reads go to their writes as they arrive (rayferry.pipe)
    job: str = "copy"  # or "check" (both ends are read), "hash" (the source is) or "delete": no
    # writes
    algos: tuple[str, ...] = ()  # hash: the digests to make
    restore: tuple[int, str] = (0, "")  # restore: days readable, and the tier
    map: MapJob | None = None  # map, apply and lambda: what each file is given to

    @property
    def name(self) -> str:
        return "rename" if self.rename else ("server-side" if self.copy else "streamed")


def pipes(op: Op, size: int, piped: bool) -> bool:
    """Whether this op's read goes to its write as it arrives, on a route where they can. Not a
    whole file that has no version: its size is only a guess until it has been read."""
    return piped and size >= PIPED_FROM and (op.kind is OpKind.PART or (
        op.kind is OpKind.FILE and op.file is not None and bool(op.file.version)))


Requests = tuple[tuple[str, float], ...]  # ("endpoint|r" or "endpoint|w", requests)
OpCost = tuple[float, float, int, int, Requests]


def op_cost(op: Op, route: Route, model: Model) -> OpCost:
    """(seconds, CPU seconds, bytes through the node, bytes held in memory, requests to each
    store's class of reads or writes)."""
    meta = op.file
    tkey = meta.type_key if meta else ""
    size = op_size(op)
    src_r, dst_w = f"{route.src_ep}|r", f"{route.dst_ep}|w"
    if op.kind is OpKind.CHECK:  # chunks side by side from one end, then the other
        chunk = min(size, STREAM_CHUNK)
        n = max(1, math.ceil(size / STREAM_CHUNK)) if size else 0
        tr, cr = model.predict(route.src_ep, "r", tkey, chunk)
        td, cd = model.predict(route.dst_ep, "r", tkey, chunk)
        ahead = max(1, min(n, HASH_AHEAD))
        return (tr + td) * max(n, 1) / ahead, (cr + cd) * max(n, 1), size, ahead * chunk, (
            (src_r, n), (f"{route.dst_ep}|r", n))
    if op.kind is OpKind.HASH:  # chunks read side by side, digested in order as they come
        chunk = min(size, STREAM_CHUNK)
        n = max(1, math.ceil(size / STREAM_CHUNK)) if size else 0
        t, c = model.predict(route.src_ep, "r", hash_key(tkey, op.algos), chunk)
        ahead = max(1, min(n, HASH_AHEAD))
        return (max(t * max(n, 1) / ahead, c * max(n, 1)), c * max(n, 1), size, ahead * chunk,
                ((src_r, n),))
    if op.kind in _STREAMED:
        chunk = min(size, STREAM_CHUNK) if op.kind is OpKind.STREAM else size
        chunks = size / chunk if chunk else 1.0
        tr, cr = model.predict(route.src_ep, "r", tkey, chunk)
        tw, cw = model.predict(route.dst_ep, "w", tkey, chunk)
        if pipes(op, size, route.piped):  # the write starts with the read's first bytes
            first, _ = model.predict(route.src_ep, "r", tkey, 0)
            return max(tr, first + tw), cr + cw, size, min(size, HELD), ((src_r, 1), (dst_w, 1))
        n = math.ceil(chunks)
        return ((tr + tw) * chunks, (cr + cw) * chunks, size, chunk,
                ((src_r, n if size else 0), (dst_w, n)))
    if op.kind in _SERVER:
        t, c = model.predict(route.dst_ep, "c", tkey, size)
        moved = size if route.copy_bytes and op.kind is not OpKind.RENAME else 0
        return t, c, moved, 0, ((src_r, 1), (dst_w, 1))
    if op.kind in BATCHED:
        return delete_cost(op, route, model)
    if op.kind is OpKind.MAP and op.check:  # one look at the destination
        t, c = model.predict(route.dst_ep, "m", "head", 0)
        return t, c, 0, 0, ((f"{route.dst_ep}|r", 1),)
    if op.kind is OpKind.MAP:
        n, ahead = (len(op.members), READERS) if op.members else (
            1 if op.end or meta is None else map_ranges(meta), HASH_AHEAD)
        return map_cost(size, tkey, route, model, n, ahead)
    if op.kind is OpKind.RESTORE:  # one request that changes the object
        t, c = model.predict(route.src_ep, "u", "restore", 0)
        return t, c, 0, 0, ((f"{route.src_ep}|w", 1),)
    if op.kind is OpKind.START:  # the source is looked at again first
        th, ch = model.predict(route.src_ep, "m", "head", 0)
        t, c = model.predict(route.dst_ep, "u", "start", 0)
        return th + t, ch + c, 0, 0, ((src_r, 1), (dst_w, 1))
    name, n = ("finalize", len(op.parts)) if op.kind is OpKind.FINALIZE else ("abort", 0)
    t, c = model.predict(route.dst_ep, "u", name, n)
    return t, c, 0, 0, ((dst_w, 1),)


def batch_key(op: Op) -> str:
    """The type key a batch's keys are timed under: a delete's, or an undelete's."""
    return "undelete" if op.kind is OpKind.UNDELETE else ""


def delete_cost(op: Op, route: Route, model: Model) -> OpCost:
    """A store counts each key of a delete as a request that changes it. A move's deletes are
    at its source, after looking at the copies if an earlier attempt sent them; a mirror's at
    its destination, after looking at the source."""
    keys = len(op.spent)
    at, looked = (route.dst_ep, route.src_ep) if op.mirror else (route.src_ep, route.dst_ep)
    t, c = model.predict(at, "d", batch_key(op), keys)
    reqs: Requests = ((f"{at}|w", keys),)
    if op.mirror:
        tl, cl = model.predict(looked, "m", "lookup", keys)
        t, c, reqs = t + tl, c + cl, (*reqs, (f"{looked}|r", 1))
    elif op.check:  # 16 at a time
        th, ch = model.predict(looked, "m", "head", 0)
        t, c, reqs = t + th * keys / 16, c + ch * keys, (*reqs, (f"{looked}|r", keys))
    return t, c, 0, 0, reqs


def threads_for(cost: OpCost, n_ops: int, mem_budget: float, proc_cap: float,
                most: int = COPY_THREADS) -> int:
    """Threads that keep a core busy on ops of this cost, within the memory and per-process
    ceilings, and `most`: a thread more rather than one fewer. A node runs a unit a CPU, and
    units that kept 0.7 of a core busy each left a third of a node's CPUs idle where ops were
    mostly CPU: a function on the files, or tiny copies on eight CPUs (tests/matrix.py)."""
    seconds, cpu, nbytes, held, _ = cost
    k = min(math.ceil(seconds / max(cpu, 1e-6) - 1e-9), threads_in(mem_budget, held))
    if nbytes:
        k = min(k, proc_cap * seconds / nbytes)
    return int(max(1, min(k, MAX_THREADS if nbytes else most, n_ops, most)))


@dataclass
class Cost:
    """Predicted totals for a group of ops."""

    n: int = 0
    total: float = 0.0
    longest: float = 0.0
    cpu: float = 0.0
    moved: int = 0
    held: int = 0  # the most one op holds in memory
    reqs: dict[str, float] = field(default_factory=dict)  # by "endpoint|r" or "endpoint|w"

    def add(self, cost: OpCost, times: int = 1) -> None:
        t, c, b, held, reqs = cost
        self.n += times
        self.total += t * times
        self.longest = max(self.longest, t)
        self.cpu += c * times
        self.moved += b * times
        self.held = max(self.held, held)
        for key, n in reqs:
            self.reqs[key] = self.reqs.get(key, 0.0) + n * times


def cost_of(ops: Iterable[Op], route: Route, model: Model) -> Cost:
    cost = Cost()
    for op in ops:
        cost.add(op_cost(op, route, model))
    return cost


@dataclass
class Candidate:
    queue: int
    n: int  # ops
    threads: int
    seconds: float
    demand: dict[str, float]  # rates: bytes/s, requests/s, CPU cores
    memory: int
    part: int = 0  # RANGE: target part size
    slowed: float = 1.0  # how many times, to fit under --max-gbps
    ops: list[Op] = field(default_factory=list)  # filled when the unit is taken


READERS = 16  # a group's files are read, and an archive's written, this many at a time
# What a group written as it is read holds past the files read ahead: a compact's rows waiting
# for their row group, that row group made, and the parts being sent; a pack's pipe.
STREAM_HELD = 128 * MiB
UNPACKED = 256 << 10  # the size an archive's files are guessed at, to count their writes


def map_cost(size: int, tkey: str, route: Route, model: Model, n: int = 1,
             ahead: int = READERS) -> OpCost:
    """A file given to a map's function: read whole, the function run on it in the thread, and
    what it returns written. Its n reads, a group's files or a file's ranges, are `ahead` at a
    time, and an archive's files written READERS at a time. A Lambda function, or its handler
    here, is one request, and moves nothing itself: what a handler reads and writes, it times."""
    job = route.map
    assert job is not None
    if job.invoked:
        t, c = model.predict(job.endpoint, "w", tkey, size)
        return t, c, 0, 0, ((f"{job.endpoint}|w", 1),)
    out, ratio = model.map_ratios(job.endpoint, min(queue_of(size), len(LIMITS) - 1))
    held = int(size * ratio)
    if job.unpacks:  # streamed: a window of the archive, and its files being written
        held = min(held, STREAM_CHUNK + MAP_MOST)
    elif n > 1 and written_as_read(job, route.caps):  # `ahead` of its files at a time, as the
        # prior holds a file, and what waits to be sent. Costed whole until its units said, 17
        # units of a pack took a node's memory for 6 s where it had room for 40
        held = min(held, int(size / n * min(n, ahead) * MAP_HELD) + STREAM_HELD)
    tr, cr = model.predict(route.src_ep, "r", tkey, size // n)
    tf, cf = model.predict(job.endpoint, "f", tkey, size)
    reqs: Requests = ((f"{route.src_ep}|r", n),)
    tr, cr = tr * n / min(n, ahead), cr * n
    if not job.writes:
        return tr + tf, cr + cf, size, held, reqs
    k = max(1, size // UNPACKED) if job.unpacks else 1
    tw, cw = model.predict(route.dst_ep, "w", tkey, int(size * out) // k)
    return (tr + tf + tw * k / min(k, READERS), cr + cf + cw * k, size, held,
            (*reqs, (f"{route.dst_ep}|w", k)))


def written_as_read(job: MapJob, caps: Caps) -> bool:
    """Whether a group's output is written as its files are read (worker._gather): a shard
    where the destination takes a pipe, a compacted file where it takes multipart uploads and
    has no directories."""
    return (job.gather == "pack" and caps.pipe_to) or (
        job.gather == "compact" and caps.multipart and not caps.dirs)


def hash_key(tkey: str, algos: tuple[str, ...]) -> str:
    """The model's key for reads that are digested as they arrive: they cost more CPU."""
    return f"{tkey}#{'+'.join(algos)}"


ONE_SIDED = ("hash", "restore", "apply", "lambda", "delete")  # jobs that write nothing at the
# destination
MAPS = ("map", "apply", "lambda")  # rayferry map: to a destination, or results alone, or Lambda
MAP_MOST = GiB  # a larger file is more than a unit's memory budget holds, read whole
# A map's larger file is read in ranges of this size, HASH_AHEAD side by side: read whole at a
# connection's 90 MB/s, a 250 MB file kept its function's core idle 3 s of every 16.
MAP_RANGE = 16 * MiB


def map_ranges(f: FileMeta) -> int:
    """The ranges a map's file is read in: one if it has no version, as its size is only a
    guess until it has been read."""
    return max(1, -(-f.size // MAP_RANGE)) if f.version else 1


def byte_dims(route: Route) -> tuple[str, ...]:
    """The node resources a route's bytes pass through: in, then out. A check reads the same
    bytes at both ends instead, each through its own: rx twice for two stores. A hash only
    reads, and a restore or a Lambda function only asks."""
    src = "rx" if route.src_net else "disk_r"
    if route.job in ONE_SIDED:
        return (src,)
    if route.job == "check":
        return src, "rx" if route.dst_net else "disk_r"
    return src, "tx" if route.dst_net else "disk_w"


def dst_side(route: Route) -> str:
    """The class of requests a route's ops ask of its destination."""
    return "r" if route.job == "check" else "w"


def store_bytes(route: Route) -> tuple[str, ...]:
    """The stores' byte estimates a route's bytes count against, in byte_dims' order."""
    src = f"{route.src_ep}|r|bytes"
    return (src,) if route.job in ONE_SIDED else (
        src, f"{route.dst_ep}|{dst_side(route)}|bytes")


def candidate(queue: int, cost: Cost, threads: int, route: Route, model: Model) -> Candidate:
    """A unit of the costed ops on `threads` threads: how long it takes, at the queue's learned
    unit scale, and what it asks per second of each resource and endpoint."""
    threads = max(1, min(threads, cost.n))
    seconds = max(cost.total / threads, cost.longest, 1e-3) * model.unit_scale(queue)
    demand = {"cpu": cost.cpu / seconds}
    if cost.moved:
        rate = cost.moved / seconds
        # A map writes what its function returns, the share of what it reads its units tell.
        # Charged all it read, a function that returned 30% held its node's units back on a
        # card that sent a fifth of its speed: 93% of what the card allows, and 96% at 30%.
        out = model.map_ratios(route.map.endpoint, min(queue, len(LIMITS) - 1))[0] if (
            route.map is not None and route.map.writes) else 1.0
        for keys in (byte_dims(route), store_bytes(route)):
            for i, key in enumerate(keys):  # a check of a store against itself: 2x
                demand[key] = demand.get(key, 0.0) + rate * (out if i else 1.0)
    for key, n in cost.reqs.items():
        if n:
            demand[f"{key}|ops"] = n / seconds
    return Candidate(queue, cost.n, threads, seconds, demand, memory_for(threads, cost.held))


def slow(cand: Candidate, times: float) -> Candidate:
    """The same work at a fraction of the rate."""
    return replace(cand, seconds=cand.seconds * times, slowed=times,
                   demand={k: v / times for k, v in cand.demand.items()})


def num_cpus(cand: Candidate, cpu: float, caps: dict[str, float]) -> float:
    """The CPUs the unit will use, as its share of the node's CPU estimate, on the ladder.
    What it moves through the node's network card and disk is held to their estimates by the
    dispatcher (short_of). Reserving its largest share of any of them instead, rounded up the
    ladder, held every CPU of a node while its card was at 80%: S3 to a local disk, in
    tests/sim.py."""
    cap = caps.get("cpu", math.inf)
    return ladder(cpu * cand.demand.get("cpu", 0.0) / cap if 0 < cap < math.inf else 0.0, cpu)


def short_of(cand: Candidate, caps: dict[str, float], used: dict[str, float]) -> set[str]:
    """The node estimates without room for the unit. A node running nothing takes any one.

    Held to whole units, a node runs half a unit under each estimate on average: a unit of a
    quarter of one or more goes where half of it fits. Units hashing huge files read 0.55 GB/s
    each against a card's 1.44: two fit, and the card ran at three quarters until its estimate
    grew, 8 s in. Smaller units sent so gained nothing, and cost a check of mixed files on 8
    nodes 4 to 10 points, in tests/sim.py."""

    def short(d: str) -> bool:
        need, cap = cand.demand.get(d, 0.0), caps.get(d, math.inf)
        return cap - used[d] < (need / 2 if need >= cap / 4 else need)

    return {d for d in NODE_DIMS if used.get(d, 0.0) > 0 and short(d)}


def alignment(cand: Candidate, caps: dict[str, float], used: dict[str, float]) -> float | None:
    """Tetris score: how well the unit's demand fits the room left. None if an endpoint is full."""
    score = 0.0
    for dim, need in cand.demand.items():
        cap = caps.get(dim, math.inf)
        if math.isinf(cap) or cap <= 0:
            continue
        room = cap - used.get(dim, 0.0)
        if dim not in NODE_DIMS and room < need and used.get(dim, 0.0) > 0:
            return None  # an endpoint limit is reached; always allow one unit per endpoint
        score += (need / cap) * max(room, 0.0) / cap
    return score


@dataclass
class Large:
    """A file moved in parts, carved lazily from a cursor so part sizes track the model."""

    meta: FileMeta
    upload_id: str | None = None
    attrs: tuple[tuple[str, str], ...] = ()
    offset: int = 0
    parts: dict[int, tuple[int, int]] = field(default_factory=dict)
    done: dict[int, tuple[str, int | None]] = field(default_factory=dict)
    redo: list[int] = field(default_factory=list)
    finalizing: bool = False
    resumed: int = 0  # bytes in parts that an earlier attempt sent

    @property
    def remaining(self) -> int:
        return self.meta.size - self.offset + sum(
            self.parts[n][1] - self.parts[n][0] for n in self.redo)

    @property
    def complete(self) -> bool:
        return self.offset >= self.meta.size and not self.redo and len(self.done) == len(
            self.parts)

    def next_size(self, target: int, caps: Caps) -> int:
        """Bytes in the part that carve() gives next: about target, if the limits allow it."""
        if self.redo:
            start, end = self.parts[self.redo[-1]]
            return end - start
        return part_size(self.meta.size - self.offset, len(self.parts), target, caps)

    def carve(self, target: int, caps: Caps) -> tuple[int, int, int]:
        """(part number, start, end) of the next part to send."""
        size = self.next_size(target, caps)
        if self.redo:
            number = self.redo.pop()
            return number, *self.parts[number]
        number = len(self.parts) + 1
        self.parts[number] = (self.offset, self.offset + size)
        self.offset += size
        return number, *self.parts[number]


class Queues:
    """Whole files by size class, open large files by bytes left, and metadata ops."""

    def __init__(self) -> None:
        self.files: list[deque[Op]] = [deque() for _ in LIMITS]
        self.count = [0] * len(LIMITS)
        self.bytes = [0] * len(LIMITS)
        self.weight = 0  # of the files' ops: the sum of weight(op)
        self.meta: deque[Op] = deque()
        self.open: dict[str, Large] = {}
        self._heap: list[tuple[int, str]] = []
        self.most = 0  # bytes in the largest file ever queued

    def push(self, op: Op, front: bool = False) -> None:
        size = op_size(op)
        self.most = max(self.most, size)
        q = min(queue_of(size), len(LIMITS) - 1)
        (self.files[q].appendleft if front else self.files[q].append)(op)
        self.count[q] += 1
        self.bytes[q] += size
        self.weight += weight(op)

    def longest_first(self) -> None:
        """Each size class's largest files to the front: the last units then hold the small
        ones, and end close together. A function on files of 16-256 MiB ran 20 s on the last
        ones sent, with 8 nodes idle for most of that."""
        for q, files in enumerate(self.files):
            self.files[q] = deque(sorted(files, key=op_size, reverse=True))

    def take(self, q: int, n: int) -> list[Op]:
        ops = [self.files[q].popleft() for _ in range(n)]
        self.count[q] -= n
        self.bytes[q] -= sum(op_size(op) for op in ops)
        self.weight -= sum(weight(op) for op in ops)
        return ops

    def drop(self, rel: str, sizes: Iterable[int]) -> None:
        """Take a file's ops of these sizes out of the queues: the file ended without them.
        Only their size classes are looked through, not those of a million small files. A
        group, whose output may share a name with a source, is left."""
        for q in {min(queue_of(size), len(LIMITS) - 1) for size in sizes}:
            files = self.files[q]
            keep, gone = deque(), []
            for op in files:
                (gone if op.file and op.file.rel == rel and not op.members else keep).append(op)
            if gone:
                self.files[q] = keep
                self.count[q] -= len(gone)
                self.bytes[q] -= sum(op_size(op) for op in gone)
                self.weight -= sum(weight(op) for op in gone)

    def reheap(self, rel: str) -> None:
        large = self.open.get(rel)
        if large and large.upload_id and not large.finalizing and large.remaining > 0:
            heapq.heappush(self._heap, (-large.remaining, rel))

    def largest(self) -> Large | None:
        """The open file with the most bytes left to carve (stale heap entries are skipped)."""
        while self._heap:
            neg, rel = self._heap[0]
            large = self.open.get(rel)
            if large and large.upload_id and not large.finalizing and -neg == large.remaining > 0:
                return large
            heapq.heappop(self._heap)
        return None

    def empty(self) -> bool:
        return not any(self.files) and not self.meta and not self.open


def within(k: int, one: OpCost, seconds: float, rates: dict[str, float] | None) -> int:
    """At most k threads, and only as many as keep the requests of ops of this cost, each
    `seconds` long, within what one unit may ask of each store's class of requests."""
    for key, n in one[4]:
        most = (rates or {}).get(f"{key}|ops")
        if most is not None and n > 0:
            k = min(k, max(1, int(most * seconds / n)))
    return k


def files_candidate(queues: Queues, q: int, route: Route, model: Model, target: float,
                    mem_budget: float, proc_cap: float, most: int = COPY_THREADS,
                    rates: dict[str, float] | None = None, fewest: float = 1.0) -> Candidate:
    """A whole-file unit from queue q, costed from the queue's average file: O(1). rates: the
    requests a second one unit may ask of each store's estimate. fewest: the least share of
    its threads a unit of ops slower than the target keeps, where the node has slots for that
    many more units."""
    count, head = queues.count[q], queues.files[q][0]
    meta, size = head.file, queues.bytes[q] // count
    # A check's or a hash's bytes are its range: without one the sample was free, and the first
    # two units took every file of a check between them.
    sample = replace(head, file=replace(meta, size=size) if meta else None, start=0, end=size)
    one = op_cost(sample, route, model)
    seconds = one[0] * model.unit_scale(q)
    k = within(threads_for(one, count, mem_budget, proc_cap, most), one, seconds, rates)
    # Whole waves only: a unit lasts as long as its slowest thread, so a ragged last wave
    # leaves the other threads idle. Ops slower than the target run one wave, of fewer: a unit
    # of 21 checks of large files, each slow where the cards were full, ran 24 s, sent 15 s
    # before the end, and with others like it on a few of 8 nodes, half the cards were idle.
    waves = max(1, int(target / max(seconds, 1e-6)))
    if seconds > target:
        k = max(1, min(k, math.ceil(k * max(target / seconds, fewest))))
    n = min(waves * k, count, MAX_FILES)
    cost = Cost()
    cost.add(one, n)
    return candidate(q, cost, k, route, model)


def take_files(queues: Queues, cand: Candidate, route: Route, model: Model,
               mem_budget: float) -> Candidate:
    """Up to cand.n files from the head, but no more bytes than cand was sized for (with some
    slack): a queue can mix sizes, and a few big files at its head must not make one long unit.
    Nor more waves than it was sized for, on the threads the memory of the files taken leaves
    it: a function on three files of up to 256 MiB, sized for three threads, ran on one, one
    file after another, 17 to 32 s where units were to take 5."""
    q = cand.queue
    budget = 1.5 * cand.n * queues.bytes[q] / max(queues.count[q], 1)
    waves = max(1, cand.n // max(cand.threads, 1))
    cost, total = Cost(), 0
    for op in itertools.islice(queues.files[q], cand.n):
        size, one = op_size(op), op_cost(op, route, model)
        k = min(cand.threads, threads_in(mem_budget, max(cost.held, one[3])))
        if cost.n and (total + size > budget or cost.n >= waves * k):
            break
        cost.add(one)
        total += size
    ops = queues.take(q, cost.n)
    k = min(cand.threads, threads_in(mem_budget, cost.held))
    real = candidate(cand.queue, cost, k, route, model)
    real.ops = ops
    return real


def meta_candidate(queues: Queues, route: Route, model: Model, most: int = COPY_THREADS,
                   caps: dict[str, float] | None = None) -> Candidate:
    """The next metadata ops, one a thread: deletes, or the others, never both, as uploads wait
    for their starts."""
    if queues.meta[0].kind in BATCHED:
        return deletes_candidate(queues, route, model, most, caps or {})
    ops = list(islice(takewhile(lambda op: op.kind not in BATCHED, queues.meta),
                      min(MAX_META, most)))
    cand = candidate(META, cost_of(ops, route, model), len(ops), route, model)
    cand.ops = ops
    return cand


def deletes_candidate(queues: Queues, route: Route, model: Model, most: int,
                      caps: dict[str, float]) -> Candidate:
    """Deletes for a unit that asks their store for a DELETE_SHARE of what it is estimated to
    take, at most, and runs about DELETE_UNIT seconds: no more keys than that share takes in that
    time. A thread deleting 1,000 keys at a time asks S3 for some 1,800 a second, of the 3,500 it
    takes: 16 such asked for 29,000, and one alone left the estimate half used, which it could
    then never grow past. A batch is split where one alone would ask for more. Units sized by
    their threads alone took every key waiting, 30,000, and ran for ten seconds while the
    others found nothing to take: a move deleted 2,300 keys a second where S3 takes 3,500."""
    head = queues.meta[0]
    at = route.dst_ep if head.mirror else route.src_ep
    room = caps.get(f"{at}|w|ops", math.inf) / DELETE_SHARE
    p = model.params(at, "d", batch_key(head))
    if p.beta * room < 1:  # k keys at a time, as k / (a + beta k) keys a second, within room
        k = max(1, int(room * p.a / (1 - p.beta * room)))
        if k < len(head.spent):
            queues.meta.popleft()
            queues.meta.extendleft(reversed([replace(head, spent=head.spent[i:i + k])
                                             for i in range(0, len(head.spent), k)]))
    most = min(most, MAX_META)
    ops: list[Op] = []
    keys, seconds = 0, 0.0
    for op in takewhile(lambda op: op.kind is head.kind, queues.meta):
        t = op_cost(op, route, model)[0]
        if ops and (keys + len(op.spent) > room * DELETE_UNIT or seconds + t > most * DELETE_UNIT):
            break
        ops.append(op)
        keys, seconds = keys + len(op.spent), seconds + t
    threads = max(1, min(most, len(ops), int(seconds / DELETE_UNIT)))
    cand = candidate(META, cost_of(ops, route, model), threads, route, model)
    cand.ops = ops
    return cand


def take_meta(queues: Queues, cand: Candidate) -> Candidate:
    for _ in cand.ops:
        queues.meta.popleft()
    return cand


def range_candidate(queues: Queues, kind: OpKind, route: Route, model: Model, target: float,
                    mem_budget: float, proc_cap: float, most: int = COPY_THREADS,
                    rates: dict[str, float] | None = None) -> Candidate | None:
    """k parts from the open uploads with the most bytes left, sized to take about target."""
    large = queues.largest()
    if large is None:
        return None
    tkey = large.meta.type_key
    if kind is OpKind.COPY_PART:  # the store's own copies: no card shared with other units
        beta = model.params(route.dst_ep, "c", tkey).beta
    else:
        beta = model.byte_time(route.src_ep, "r", tkey) + model.byte_time(route.dst_ep, "w", tkey)
    size = int(min(max(target / max(beta * model.unit_scale(RANGE), 1e-12), MIN_PART), MAX_PART))
    size = large.next_size(size, route.caps)
    one = op_cost(Op(kind, large.meta, 0, size), route, model)
    available = 0
    for lg in queues.open.values():  # there can be thousands, and a few fill a unit
        if lg.upload_id and not lg.finalizing:
            available += -(-lg.remaining // size)
            if available >= most:
                break
    k = within(threads_for(one, available, mem_budget, proc_cap, most), one,
               one[0] * model.unit_scale(RANGE), rates)
    cost = Cost()
    cost.add(one, k)
    cand = candidate(RANGE, cost, k, route, model)
    cand.part = size
    return cand


def take_parts(queues: Queues, cand: Candidate, kind: OpKind, route: Route, model: Model,
               mem_budget: float) -> Candidate:
    ops: list[Op] = []
    held = 0
    for _ in range(cand.threads):
        large = queues.largest()
        if large is None:
            break
        if kind is OpKind.PART:  # files differ in the least a part may be
            held = max(held, large.next_size(cand.part, route.caps))
            if ops and len(ops) >= threads_in(mem_budget, held):
                break
        number, start, end = large.carve(cand.part, route.caps)
        ops.append(Op(kind, large.meta, start, end, number, large.upload_id))
        queues.reheap(large.meta.rel)
    real = candidate(RANGE, cost_of(ops, route, model), len(ops), route, model)
    real.ops, real.part = ops, cand.part
    return real
