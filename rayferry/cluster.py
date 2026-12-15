"""Connecting to Ray, finding usable nodes, and checking each one before it gets work."""

from __future__ import annotations

import contextlib
import logging
import os
import uuid
from dataclasses import dataclass, field
from typing import Any

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

import rayferry
from rayferry.backends.base import GiB, MiB
from rayferry.control import Breaker, Resource, Signal
from rayferry.meta import Spec
from rayferry.probe import Counters, NodeProbe, Preflight
from rayferry.roots import local_root

RATES = ("rx", "tx", "disk_r", "disk_w")
UNIT_SHARE = 8  # at its estimates a node runs at least this many units: fine grain to pack

log = logging.getLogger("rayferry")
PREFLIGHT_TIMEOUT = 120.0


def connect() -> str:
    """Join the running cluster, or start Ray on this machine if there is none."""
    if ray.is_initialized():
        return "existing"
    # A Ray Job ships its own code (working_dir); elsewhere, ship this package to the workers.
    env = None if "RAY_JOB_CONFIG_JSON_ENV_VAR" in os.environ else {"py_modules": [rayferry]}
    try:
        ray.init(address="auto", runtime_env=env, log_to_driver=False)
        return "cluster"
    except ConnectionError:
        log.info("no Ray cluster found; starting Ray on this machine")
        ray.init(log_to_driver=False)
        return "local"


@dataclass
class NodeInfo:
    id: str
    cpu: float
    memory: float  # Ray's schedulable memory, bytes
    ip: str


def alive_nodes() -> dict[str, NodeInfo]:
    """Nodes that can run tasks; nodes without CPUs (such as a dedicated head) are left out."""
    out = {}
    for n in ray.nodes():
        res: dict[str, Any] = n.get("Resources", {})
        if n.get("Alive") and res.get("CPU", 0) > 0:
            out[n["NodeID"]] = NodeInfo(n["NodeID"], float(res["CPU"]), float(res.get("memory", 0)),
                                        n.get("NodeManagerAddress", ""))
    return out


def start_probe(node_id: str) -> Any:
    return NodeProbe.options(
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False)).remote()


class Markers:
    """Marker files at POSIX roots, so each node can tell whether it sees the same directory."""

    def __init__(self, specs: list[Spec]) -> None:
        self.name = f".rayferry-mark-{uuid.uuid4().hex[:12]}"
        self.written: list[str] = []
        self.roots: set[str] = set()
        for spec in specs:
            root = local_root(spec)
            if root is None:
                continue
            try:
                os.makedirs(root, exist_ok=True)
                path = os.path.join(root, self.name)
                with open(path, "w"):
                    pass
                self.written.append(path)
                self.roots.add(root)
            except OSError:
                pass  # a read-only source: visibility is then judged by the listing alone

    def written_for(self, spec: Spec) -> bool:
        return local_root(spec) in self.roots

    def close(self) -> None:
        for path in self.written:
            with contextlib.suppress(OSError):
                os.unlink(path)


def usable(pf: Preflight, src_marked: bool, dst_marked: bool) -> str:
    """'' if the node can take work, else why not."""
    if not pf.ok:
        return "; ".join(pf.errors)
    if src_marked and pf.src_seen is False:
        return "source directory is not shared with this node"
    if dst_marked and pf.dst_seen is False:
        return "destination directory is not shared with this node"
    return ""


@dataclass
class Node:
    id: str
    cpu: float  # Ray CPUs
    ray_mem: float  # Ray's schedulable memory
    probe: Any
    res: dict[str, Resource]
    limit: float  # num_cpus rayferry may hold here; shrinks if others use the node
    sig: Signal = field(default_factory=Signal)
    breaker: Breaker = field(default_factory=Breaker)
    held: float = 0.0
    mem_held: float = 0.0
    demand: dict[str, float] = field(default_factory=dict)
    users: dict[str, int] = field(default_factory=dict)  # units counted in each demand
    running: int = 0
    last: Counters | None = None
    pending: Any = None
    rates: dict[str, float] = field(default_factory=dict)
    ops: float = 0.0
    errors: float = 0.0
    peak_unit: float = 0.0
    blocked: set[str] = field(default_factory=set)  # estimates that held a unit back this tick
    oom: bool = False
    alive: bool = True

    def caps(self) -> dict[str, float]:
        return {k: r.cap for k, r in self.res.items()}

    def takes(self, now: float) -> bool:
        """Whether it can run another unit. At most one per CPU: each is a worker process, and
        160 of them starting at once on a node overran EC2's credential service; up to 32
        threads a unit give the rest of the concurrency."""
        return (self.alive and self.running < self.cpu and self.held < self.limit - 1e-9
                and self.breaker.allows(now, self.running))

    def describe(self) -> str:
        caps = " ".join(f"{k} {self.res[k].cap:.3g}" for k in (*RATES, "cpu"))
        return (f"{self.id[:8]} held {self.held:.2f}/{self.limit:.1f} running {self.running} "
                f"breaker {self.breaker.level} {caps}")

    def unit_cap(self, dims: tuple[str, ...]) -> float:
        """Bytes/s one unit may be sized for: the per-process ceiling, and 1/UNIT_SHARE of the
        estimate on each resource its bytes pass through. A unit claiming half a node packs
        badly, and rounding its num_cpus up the ladder wastes up to 30% of it."""
        return min(self.res["proc"].cap, *(self.res[d].cap / UNIT_SHARE for d in dims))

    def absorb(self, c: Counters) -> None:
        """Turn the probe's cumulative counters into per-second rates."""
        p = self.last
        if p is not None and c.time > p.time:
            dt, sent = c.time - p.time, c.segments - p.segments
            self.rates = {dim: (getattr(c, dim) - getattr(p, dim)) / dt for dim in RATES}
            self.rates["cpu"] = (c.cpu - p.cpu) / dt
            self.rates["mem"] = float(c.mem)
            self.rates["retrans"] = (c.retrans - p.retrans) / sent if sent > 1000 else 0.0
        self.last = c

    def mem_budget(self) -> float:
        """Buffer bytes one unit may hold."""
        per_unit = self.res["mem"].cap / (2 * self.cpu)
        return min(max(per_unit, 64 * MiB), 2 * GiB, max(self.ray_mem / 4, 64 * MiB))


def new_node(info: NodeInfo, probe: Any, pf: Preflight) -> Node:
    # A NIC's rated speed is a physical fact, so start near it; congestion and retransmits
    # cut it where a network shares the link. EC2 reports none: general-purpose instances
    # have about 50 MB/s per vCPU (12.5 Gbit/s on 32).
    nic = 0.9 * (pf.nic_bps or info.cpu * 50e6)
    cpu = min(pf.cpu_limit, info.cpu)
    res = {
        "rx": Resource(nic, floor=1e6), "tx": Resource(nic, floor=1e6),
        "disk_r": Resource(500e6, floor=1e6),
        "disk_w": Resource(pf.disk_w_bps or 500e6, floor=1e6),
        "cpu": Resource(0.9 * cpu, floor=0.25, ceiling=cpu),
        "mem": Resource(0.6 * pf.mem_limit, floor=GiB, ceiling=0.9 * pf.mem_limit),
        "proc": Resource(500e6, floor=50e6),
    }
    return Node(info.id, info.cpu, info.memory, probe, res, limit=info.cpu)
