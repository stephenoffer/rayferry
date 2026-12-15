"""One actor per node: cumulative hardware counters, and the preflight checks run there.

Counters come from cgroups where present (so pods and containers with CPU or memory limits
report their own limits), then /proc, then psutil. The driver differences successive reads.
"""

from __future__ import annotations

import contextlib
import os
import random
import shutil
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

import psutil
import ray

from rayferry.backends import open_backend
from rayferry.backends.base import Backend, MiB, split_uri
from rayferry.meta import FileMeta, Scope, Spec
from rayferry.worker import ATTEMPTS, BACKOFF_BASE, BACKOFF_CAP

T = TypeVar("T")


def _patiently(b: Backend, fn: Callable[..., T], *args: Any) -> T:
    """A preflight call, retried like a copy op: one SlowDown must not exclude a node."""
    for attempt in range(ATTEMPTS):
        try:
            return fn(*args)
        except Exception as exc:
            c = b.classify(exc)
            if (not c.retryable or c.scope is Scope.RUN
                    or attempt + 1 == ATTEMPTS):
                raise
            delay = random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt))
            time.sleep(max(delay, c.retry_after or 0.0))
    raise AssertionError("unreachable")

CGROUP = "/sys/fs/cgroup"


def _read(path: str) -> str | None:
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def _keyed(text: str | None) -> dict[str, int]:
    out: dict[str, int] = {}
    for line in (text or "").splitlines():
        key, _, value = line.partition(" ")
        if value.strip().isdigit():
            out[key] = int(value)
    return out


def _cpu_seconds() -> tuple[float, int]:
    """(CPU seconds used by this container or host, times it was throttled)."""
    v2 = _keyed(_read(f"{CGROUP}/cpu.stat"))
    if "usage_usec" in v2:
        return v2["usage_usec"] / 1e6, v2.get("nr_throttled", 0)
    usage = _read(f"{CGROUP}/cpuacct/cpuacct.usage")
    if usage and usage.strip().isdigit():
        throttled = _keyed(_read(f"{CGROUP}/cpu/cpu.stat")).get("nr_throttled", 0)
        return int(usage) / 1e9, throttled
    t = psutil.cpu_times()
    return t.user + t.system + getattr(t, "irq", 0.0) + getattr(t, "softirq", 0.0), 0


def _cpu_limit() -> float:
    quota = (_read(f"{CGROUP}/cpu.max") or "").split()
    if len(quota) == 2 and quota[0].isdigit():
        return int(quota[0]) / int(quota[1])
    q, p = _read(f"{CGROUP}/cpu/cpu.cfs_quota_us"), _read(f"{CGROUP}/cpu/cpu.cfs_period_us")
    if q and p and q.strip().lstrip("-").isdigit() and int(q) > 0:
        return int(q) / int(p)
    return float(psutil.cpu_count() or 1)


def _memory() -> tuple[int, int]:
    """(bytes used, limit)."""
    for cur, lim in (("memory.current", "memory.max"),
                     ("memory/memory.usage_in_bytes", "memory/memory.limit_in_bytes")):
        used, limit = _read(f"{CGROUP}/{cur}"), _read(f"{CGROUP}/{lim}")
        if used and used.strip().isdigit():
            total = psutil.virtual_memory().total
            cap = int(limit) if limit and limit.strip().isdigit() else total
            return int(used), min(cap, total)
    vm = psutil.virtual_memory()
    return vm.total - vm.available, vm.total


def _retransmits() -> tuple[int, int]:
    """(TCP segments retransmitted, segments sent), or zeros where /proc/net/snmp is absent."""
    lines = [line.split() for line in (_read("/proc/net/snmp") or "").splitlines()
             if line.startswith("Tcp:")]
    if len(lines) == 2:
        row = dict(zip(lines[0], lines[1], strict=True))
        return int(row.get("RetransSegs", 0)), int(row.get("OutSegs", 0))
    return 0, 0


@dataclass(frozen=True, slots=True)
class Counters:
    time: float
    rx: int
    tx: int
    disk_r: int
    disk_w: int
    cpu: float
    throttled: int
    mem: int
    mem_limit: int
    retrans: int
    segments: int


@dataclass
class Preflight:
    ok: bool
    errors: list[str] = field(default_factory=list)
    cpu_limit: float = 1.0
    mem_limit: int = 0
    nic_bps: float = 0.0
    src_seen: bool | None = None  # POSIX roots: the driver's marker file is visible here
    dst_seen: bool | None = None
    free: int | None = None
    disk_w_bps: float | None = None  # measured write speed of a local destination
    case_insensitive: bool = False
    notes: list[str] = field(default_factory=list)  # worth a warning, not exclusion


def write_speed(root: str) -> float:
    """Bytes/s one synced sequential write of 64 MiB reaches under root: where the disk's
    estimate starts. A disk's speed can be measured, unlike a store's, and guessing 500 MB/s
    left a 1.5 GB/s NVMe climbing for much of a one-minute copy."""
    path = os.path.join(root, f".rayferry-probe-{uuid.uuid4().hex[:12]}")
    block, started = os.urandom(MiB), time.monotonic()
    try:
        with open(path, "wb") as f:
            for _ in range(64):
                f.write(block)
            f.flush()
            os.fsync(f.fileno())
    finally:
        with contextlib.suppress(OSError):
            os.unlink(path)
    return 64 * MiB / max(time.monotonic() - started, 1e-3)


def local_root(spec: Spec) -> str | None:
    """The directory a POSIX spec names, or None for any other store."""
    scheme, netloc, path = split_uri(spec.uri)
    if scheme not in ("", "file"):
        return None
    return os.path.abspath(path if scheme == "" else "/" + "/".join(p for p in (netloc, path) if p))


def _sees(spec: Spec, mark: str) -> bool | None:
    """Whether this node sees the driver's marker file at a POSIX root (None: not POSIX)."""
    root = local_root(spec)
    return None if root is None else os.path.exists(os.path.join(root, mark))


@ray.remote(num_cpus=0, max_restarts=-1, max_task_retries=-1)
class NodeProbe:
    def counters(self) -> Counters:
        net = psutil.net_io_counters(pernic=True)
        rx = sum(c.bytes_recv for name, c in net.items() if name != "lo")
        tx = sum(c.bytes_sent for name, c in net.items() if name != "lo")
        disk = psutil.disk_io_counters()
        cpu, throttled = _cpu_seconds()
        mem, mem_limit = _memory()
        retrans, segments = _retransmits()
        return Counters(time.monotonic(), rx, tx, disk.read_bytes if disk else 0,
                        disk.write_bytes if disk else 0, cpu, throttled, mem, mem_limit,
                        retrans, segments)

    def preflight(self, src: Spec, dst: Spec, multipart: bool, mark: str) -> Preflight:
        out = Preflight(ok=True, cpu_limit=_cpu_limit(), mem_limit=_memory()[1])
        speeds = [s.speed for name, s in psutil.net_if_stats().items() if s.isup and
                  name != "lo" and s.speed > 0]
        out.nic_bps = max(speeds, default=0) * 1e6 / 8
        probe = f".rayferry-probe-{uuid.uuid4().hex[:12]}"
        try:
            s = open_backend(src)
            kind = _patiently(s, s.stat_root)
            if kind == "missing":
                out.errors.append(f"source not found: {src.uri}")
            elif kind == "dir":
                _patiently(s, s.list_dir, "")
            out.src_seen = _sees(src, mark)
        except Exception as exc:
            out.errors.append(f"source: {type(exc).__name__}: {exc}"[:300])
        try:
            d = open_backend(dst)
            _patiently(d, d.mkdir, "")
            meta = FileMeta(rel=probe, size=1)
            _patiently(d, d.write, probe, b"x", {}, meta, False, None)
            upper = probe.upper().replace("PROBE", "Probe")
            out.case_insensitive = upper != probe and _patiently(d, d.head, upper) is not None
            if multipart and d.caps.multipart:
                upload = _patiently(d, d.mpu_start, probe, {}, meta, False)
                _patiently(d, d.mpu_abort, probe, upload)
            if _patiently(d, d.delete, [probe]):  # allowed to write but not to delete
                out.notes.append(f"could not delete the preflight object {probe} on the "
                                 "destination")
            _patiently(d, d.flush)
            out.dst_seen = _sees(dst, mark)
            root = local_root(dst)
            if root is not None:
                out.free = shutil.disk_usage(root).free
                out.disk_w_bps = write_speed(root)
        except Exception as exc:
            out.errors.append(f"destination: {type(exc).__name__}: {exc}"[:300])
        out.ok = not out.errors
        return out
