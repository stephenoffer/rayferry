"""Connecting to Ray, finding usable nodes, and checking each one before it gets work."""

from __future__ import annotations

import contextlib
import logging
import os
import uuid
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import Any

import ray
from ray.exceptions import RayError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

import rayferry
from rayferry.backends.base import GiB
from rayferry.control import Breaker, Resource, Signal
from rayferry.meta import WORKER_LOGS, Seen, Spec
from rayferry.probe import MANY, Counters, NodeProbe, Preflight
from rayferry.roots import local_root, sample

RATES = ("rx", "tx", "disk_r", "disk_w")
QUIET_BPS = 1e6  # what a node moves without a unit: Ray, the counters, logs
QUIET_SHARE = 0.02  # of its own peak: a unit that trickles, where it once ran at its cards' speed
UNIT_SHARE = 8  # at its estimates a node runs at least this many units: fine grain to pack
# Units a node runs at most, for each CPU: each is a worker process, and 160 of them starting at
# once on a node overran EC2's credential service. One a CPU left a function in Python on 8 nodes
# at 70-86% of their CPUs: a unit holds its process's one interpreter, and waits on reads.
SLOTS = 1.25
# And this many more a node, for units that keep its card busy and its cores idle: as many as
# a card takes, whatever the CPUs. On 8 CPUs, units of large files held 8 to 10 of the 10 slots
# while the card was full, and the CPUs did 6 of 8 until only tiny files were left: 80% of what
# the CPUs allow in tests/matrix.py, 83% with 8 more. A function's units that read while
# others ran theirs kept 32 CPUs busy to the end: from 85% to 92%.
EXTRA_SLOTS = 8
# And one more for each unit that has run a map's function on all its files, up to this many a
# CPU: what is left of it is writing, which needs no core. Units of a function at 20 MB/s a
# core, sent largest file first, ran their functions to an end together, and their 6 GB of
# outputs took 4 s to send with the 40 slots of 32 CPUs taken: the CPUs fell to a third. With
# a slot for each, such a map of 16-256 MiB files went from 79% of what the CPUs allow to 84%
# in tests/sim.py.
RAN_SLOTS = 0.75
LOSSY = 0.02  # more retransmits than this above a path's usual share mean congestion

log = logging.getLogger("rayferry")
PREFLIGHT_TIMEOUT = 120.0


started_here = False  # Ray, by connect(): this process's own shutdown stops it


def connect() -> str:
    """Join the running cluster, or start Ray on this machine if there is none."""
    global started_here
    if ray.is_initialized():
        return "existing"
    # A Ray Job ships its own code (working_dir); elsewhere, ship this package to the workers.
    env = None if "RAY_JOB_CONFIG_JSON_ENV_VAR" in os.environ else {"py_modules": [rayferry]}
    shown = os.environ.get(WORKER_LOGS) == "1"  # off by default: a million files, a million lines
    try:
        ray.init(address="auto", runtime_env=env, log_to_driver=shown)
        return "cluster"
    except ConnectionError:
        log.info("no Ray cluster found; starting Ray on this machine")
        ray.init(log_to_driver=shown)
        started_here = True
        return "local"


@dataclass
class NodeInfo:
    id: str
    cpu: float
    memory: float  # Ray's schedulable memory, bytes
    ip: str


def alive_nodes(only: str = "") -> dict[str, NodeInfo]:
    """Nodes that can run tasks; nodes without CPUs (such as a dedicated head) are left out.
    With only, that node alone, if it can: rayferry stage runs a copy on each node by itself."""
    out = {}
    for n in ray.nodes():
        res: dict[str, Any] = n.get("Resources", {})
        if n.get("Alive") and res.get("CPU", 0) > 0 and only in ("", n["NodeID"]):
            out[n["NodeID"]] = NodeInfo(n["NodeID"], float(res["CPU"]), float(res.get("memory", 0)),
                                        n.get("NodeManagerAddress", ""))
    return out


def start_probe(node_id: str) -> Any:
    # Two calls at a time: one node's probe lists the first page while it checks the node.
    return NodeProbe.options(
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False),
        max_concurrency=2).remote()


@ray.remote(num_cpus=0)
def _ready() -> None:
    """Load what a unit runs with, in a worker process that then waits for the node's first
    units. On one machine that unit had waited 0.8 s for a process of its own."""
    import rayferry.worker  # noqa: F401


def warm(info: NodeInfo) -> None:
    """Start worker processes on a node while the run gets ready: one for every two of its CPUs,
    for its first units and listings. With one, a copy of 2,000 files between S3 folders on 32
    CPUs listed in 1.7 s and copied in 2.5; with 16, in 0.9 and 1.7. With 32 their imports
    slowed preflight by 0.6 s."""
    for _ in range(max(1, int(info.cpu // 2))):
        _ready.options(scheduling_strategy=NodeAffinitySchedulingStrategy(info.id, soft=False)
                       ).remote()


def stop(probes: Iterable[Any]) -> None:
    """End probes a run started, as it ends with an error. Ray ends an actor once nothing refers
    to it, but the error's traceback refers to these, and a notebook keeps the last one."""
    for probe in probes:
        with contextlib.suppress(Exception):  # not in place of the error the run ends with
            ray.kill(probe)


def checked(info: NodeInfo, probe: Any, ref: Any) -> Preflight | None:
    """What a node's preflight found. If it failed, or never came (ref is None), says so and
    gives the node up."""
    try:
        if ref is not None:
            return ray.get(ref)
        why = f"did not finish preflight in {PREFLIGHT_TIMEOUT:.0f} s"
    except RayError as exc:
        why = f"failed preflight: {exc}"
    log.warning("node %s %s", info.ip, why)
    ray.kill(probe)
    return None


class Markers:
    """Marker files at POSIX roots, so each node can tell whether it sees the same directory."""

    def __init__(self, write: bool = True) -> None:
        self.write = write  # False for a dry run
        self.name = f".rayferry-mark-{uuid.uuid4().hex[:12]}"
        self.written: list[str] = []

    def stamp(self, spec: Spec) -> Spec:
        """The spec with what a node must find at its root: our marker or, in a read-only
        source or a dry run, some of the entries already there."""
        root = local_root(spec)
        if root is None:
            return spec
        path = os.path.join(root, self.name)
        if os.path.exists(path):  # written a moment ago through the other root's path
            raise ValueError("source and destination are the same place")
        if self.write:
            with contextlib.suppress(OSError), open(path, "w"):
                self.written.append(path)
                return replace(spec, seen=Seen(mark=self.name))
        try:
            return replace(spec, seen=Seen(entries=sample(root)))
        except OSError as exc:
            raise ValueError(f"cannot list {spec.uri}: {exc}") from exc

    def close(self) -> None:
        for path in self.written:
            with contextlib.suppress(OSError):
                os.unlink(path)


@dataclass
class Node:
    id: str
    cpu: float  # Ray CPUs
    ray_mem: float  # Ray's schedulable memory
    probe: Any
    res: dict[str, Resource]
    limit: float  # num_cpus rayferry may hold here; shrinks if others use the node
    threads: int = MANY  # most that a unit may have here
    cores: float = 0.0  # CPUs its counter can show: its container's, if fewer; 0, cpu
    sig: Signal = field(default_factory=Signal)
    breaker: Breaker = field(default_factory=Breaker)
    held: float = 0.0
    mem_held: float = 0.0
    demand: dict[str, float] = field(default_factory=dict)
    users: dict[str, int] = field(default_factory=dict)  # units counted in each demand
    running: int = 0
    ran: int = 0  # of them, units that have run a map's function on all their files
    last: Counters | None = None
    pending: Any = None
    rates: dict[str, float] = field(default_factory=dict)
    losses: deque[float] = field(default_factory=lambda: deque(maxlen=60))  # retransmitted, by s
    carried: dict[str, float] = field(default_factory=dict)  # bytes its units report, this tick
    recent: dict[str, deque[tuple[float, float]]] = field(default_factory=dict)  # per second, in
    # the last ten ticks, by the counters and by the units
    quiet: float = 0.0  # seconds it has moved next to nothing, by its own clock
    peak: float = 0.0  # the most its cards and disks have moved in a second, in all
    denied: float = 0.0  # since when every unit has found its credentials not to work
    ops: float = 0.0
    errors: float = 0.0
    peak_unit: float = 0.0
    blocked: set[str] = field(default_factory=set)  # estimates that held a unit back this tick
    startup: float = 1.0  # seconds from sending a unit to its start: a new process, or not
    oom: bool = False
    alive: bool = True

    def caps(self) -> dict[str, float]:
        return {k: r.cap for k, r in self.res.items()}

    def takes(self, now: float) -> bool:
        """Whether it can run another unit: no more than its slots, and up to 32 threads a unit
        give the rest of the concurrency."""
        return (self.alive and self.running < self.slots() and self.held < self.limit - 1e-9
                and self.breaker.allows(now, self.running))

    def describe(self) -> str:
        caps = " ".join(f"{k} {self.res[k].cap:.3g}" for k in (*RATES, "cpu"))
        return (f"{self.id[:8]} held {self.held:.2f}/{self.limit:.1f} running {self.running} "
                f"breaker {self.breaker.level} {caps}")

    def slots(self) -> int:
        """Units it may run at once: SLOTS a CPU and EXTRA_SLOTS more, and one for each unit
        that only writes what a map's function made, up to RAN_SLOTS a CPU."""
        return max(1, int(SLOTS * self.cpu)) + EXTRA_SLOTS + min(
            self.ran, int(RAN_SLOTS * self.cpu))

    def shares(self) -> float:
        """Units that share each estimate of the node at least: UNIT_SHARE, for fine grain to
        pack, but no more than half its unit slots, one a CPU. Its units' threads are rounded
        down, and an eighth of an 8-CPU node made units of one thread that filled every slot
        and half of its card."""
        return min(UNIT_SHARE, max(1.0, self.cpu / 2))

    def unit_cap(self, dims: tuple[str, ...]) -> float:
        """Bytes/s one unit may be sized for: the per-process ceiling, and its share of the
        estimate on each resource its bytes pass through."""
        return min(self.res["proc"].cap, *(self.res[d].cap / self.shares() for d in dims))

    def held_back(self, dims: tuple[str, ...]) -> set[str]:
        """The estimates that hold the work back when every unit slot is taken, one a CPU: a
        unit may be sized for a share of each, and from one below the hardware it is too
        small to fill it, with no slot for another. Eight units of 8 CPUs filled a node at 80%
        of an estimate a quarter of its card's speed, and it never grew. And the CPU estimate
        when its CPUs are all held, by units that each asked for their share of it: eight
        units of tiny files held all 8 CPUs of a node and used 6.8, and with no unit turned
        away the estimate stayed put for 12 s."""
        cpus = {"cpu"} if self.held >= self.limit - 1e-9 else set()
        if self.running < self.slots():
            return cpus
        return cpus | {d for d in dims if self.res[d].cap / self.shares() < self.res["proc"].cap}

    def absorb(self, c: Counters) -> None:
        """Turn the probe's cumulative counters into per-second rates."""
        p = self.last
        if p is not None and c.time > p.time:
            dt, sent = c.time - p.time, c.segments - p.segments
            self.rates = {dim: (getattr(c, dim) - getattr(p, dim)) / dt for dim in RATES}
            self.rates["cpu"] = (c.cpu - p.cpu) / dt
            self.rates["mem"] = float(c.mem)
            self.rates["retrans"] = (c.retrans - p.retrans) / sent if sent > 1000 else 0.0
            moving = sum(self.rates[dim] for dim in RATES)
            self.peak = max(self.peak, moving)
            still = moving < max(QUIET_BPS, QUIET_SHARE * self.peak)
            self.quiet = self.quiet + dt if still else 0.0
            if sent > 1000:
                self.losses.append(self.rates["retrans"])
        self.last = c

    @property
    def losing(self) -> bool:
        """Whether more is retransmitted than this path always loses. Long and policed links
        lose some packets at any speed: slowing down for those only ever slows down."""
        return self.rates.get("retrans", 0.0) > min(self.losses, default=0.0) + LOSSY

    def measured(self, dt: float) -> dict[str, float]:
        """Bytes per second on each resource in the last dt seconds: as the kernel counts them
        or, where it misses most of what the units moved, as they do. It does not see RDMA,
        nor a filesystem that the host mounted for this container."""
        out = dict(self.rates)
        for dim in RATES:
            seen = self.recent.setdefault(dim, deque(maxlen=10))
            seen.append((self.rates.get(dim, 0.0), self.carried.pop(dim, 0.0) / max(dt, 1e-3)))
            kernel, units = (sum(x) / len(seen) for x in zip(*seen, strict=True))
            if units > 2 * kernel:
                out[dim] = units
        return out

    def mem_budget(self) -> float:
        """Memory one unit may be sized for."""
        return min(self.res["mem"].cap / self.cpu, 3 * GiB, self.ray_mem / 4)

    def mem_limit(self) -> float:
        return min(self.ray_mem, self.res["mem"].cap)


def new_node(info: NodeInfo, probe: Any, pf: Preflight) -> Node:
    # A NIC's rated speed is a physical fact, so start near it; congestion and retransmits
    # cut it where a network shares the link. EC2 reports none: general-purpose instances
    # have about 50 MB/s per vCPU (12.5 Gbit/s on 32), and the smaller ones up to 10 or 12.5
    # Gbit/s for minutes at a time, as GCP's and Azure's do: from 50 MB/s a vCPU, an 8-CPU
    # node's estimate took 10 s to grow to its card, a third of a 30 s copy. Where credits
    # run out, the estimate is cut to what the card then carries.
    nic = 0.9 * (pf.nic_bps or max(info.cpu * 50e6, 1.25e9))
    cpu = min(pf.cpu_limit, info.cpu)
    res = {
        "rx": Resource(nic, floor=1e6), "tx": Resource(nic, floor=1e6),
        "disk_r": Resource(pf.disk_r_bps or 500e6, floor=1e6),
        "disk_w": Resource(pf.disk_w_bps or 500e6, floor=1e6),
        "cpu": Resource(0.9 * cpu, floor=0.25, ceiling=2 * cpu),  # past them: Resource.tick
        "mem": Resource(0.6 * pf.mem_limit, floor=min(GiB, 0.2 * pf.mem_limit),
                        ceiling=0.9 * pf.mem_limit),
        "proc": Resource(500e6, floor=50e6),
    }
    # Containers can allow few threads in all. Half are for Ray, which has dozens a worker.
    threads = min(pf.threads / 2 / max(info.cpu, 1), pf.files - 100)
    return Node(info.id, info.cpu, info.memory, probe, res, limit=info.cpu,
                threads=max(1, int(threads)), cores=cpu)
