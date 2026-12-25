"""One actor per node: cumulative hardware counters, and the preflight checks run there.

Counters come from cgroups where present (so pods and containers with CPU or memory limits
report their own limits), then /proc, then psutil. The driver differences successive reads.
"""

from __future__ import annotations

import contextlib
import glob
import itertools
import math
import os
import posixpath
import random
import resource
import shutil
import sys
import threading
import time
import uuid
from collections.abc import Iterable, Sequence
from copy import copy
from dataclasses import dataclass, field, replace
from typing import Any

import google_crc32c
import psutil
import ray

from rayferry import maps
from rayferry.backends import open_backend
from rayferry.backends.base import Backend, MiB, redact
from rayferry.meta import FileMeta, Kind, Scope, Spec, StatKey, Stats
from rayferry.roots import local_root, may_be_one, paths_overlap, sees, within
from rayferry.worker import patiently

CGROUP = "/sys/fs/cgroup"
SYS_NET = "/sys/class/net"
MANY = 1 << 30  # where there is no limit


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


def _thread_limits() -> tuple[int, int]:
    """(threads that may exist here, of all processes, files that one process may open)."""
    tasks = (_read(f"{CGROUP}/pids.max") or _read(f"{CGROUP}/pids/pids.max") or "").strip()
    user, files = (n if 0 <= n < MANY else MANY for n in (
        resource.getrlimit(r)[0] for r in (resource.RLIMIT_NPROC, resource.RLIMIT_NOFILE)))
    return min(user, int(tasks) if tasks.isdigit() else MANY), files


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


def counted(names: Iterable[str]) -> set[str]:
    """The interfaces that between them see each byte once. A bond, a bridge or a VLAN passes on
    what the cards below it also count: adding them all up made 524 MB look like 1,575."""
    found = {n for n in names if n != "lo"}
    cards = {n for n in found if os.path.exists(f"{SYS_NET}/{n}/device")}
    if cards:  # but not one that is itself the fast path of another, as on Azure
        return {n for n in cards
                if os.path.basename(os.path.realpath(f"{SYS_NET}/{n}/master")) not in cards}
    return {n for n in found if not glob.glob(f"{SYS_NET}/{glob.escape(n)}/lower_*")}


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
    # What units here finished since the last look, and seconds since each store throttled one.
    stats: dict[StatKey, Stats] = field(default_factory=dict)
    throttles: dict[tuple[str, str], float] = field(default_factory=dict)
    ran: tuple[int, ...] = ()  # units here that have since run a map's function on every file


@dataclass
class Preflight:
    ok: bool
    errors: list[str] = field(default_factory=list)
    cpu_limit: float = 1.0
    mem_limit: int = 0
    threads: int = MANY  # that may exist on the node
    files: int = MANY  # that one process may have open
    nic_bps: float = 0.0
    free: int | None = None
    disk_w_bps: float | None = None  # measured write speed of a local destination
    disk_r_bps: float | None = None  # measured read speed of a local source
    case_insensitive: bool = False
    overlaps: bool = False  # with the source, under another name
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


def read_speed(root: str, walks: int = 32) -> float | None:
    """Bytes/s one sequential read of up to 64 MiB of a file under root reaches, its cached
    pages dropped first: where the disk's read estimate starts, as write_speed's does for
    writes. From a guess of 500 MB/s a node's card was full 12 s into an upload of 35 GB from
    a disk that read 2.5 GB/s, in tests/sim.py. Of the largest file _largest finds, only if it
    is 16 MiB or more: a smaller one times its opening more than the disk. None if there is
    none, or it cannot be read."""
    best, size = _largest(root, walks)
    if size < 16 * MiB:
        return None
    n = min(size, 64 * MiB)
    try:
        fd = os.open(best, os.O_RDONLY)
        try:
            if sys.platform == "linux":  # pages read earlier would time memory, not the disk
                os.posix_fadvise(fd, 0, n, os.POSIX_FADV_DONTNEED)
            started, got = time.monotonic(), 0
            while got < n and (block := os.read(fd, min(MiB, n - got))):
                got += len(block)
            return got / max(time.monotonic() - started, 1e-3) if got >= 16 * MiB else None
        finally:
            os.close(fd)
    except OSError:
        return None


def _largest(root: str, walks: int) -> tuple[str, int]:
    """The largest file found on `walks` random ways down from root, and its size: 16 files
    looked at in each folder on the way, each folder listed once, no more than its first
    10,000 entries. The first 1,000 files of a walk of the tree can all be in one folder of
    small ones, such as a tree's tiny/ next to its large/."""
    rng, best, size = random.Random(0), "", 0
    listed: dict[str, tuple[list[os.DirEntry[str]], list[str]]] = {}
    for _ in range(walks):
        top = root
        for _ in range(32):  # folders down, at most
            if top not in listed:
                listed[top] = _entries(top)
            files, dirs = listed[top]
            for e in rng.sample(files, min(16, len(files))):
                if (n := _size(e)) > size:
                    best, size = e.path, n
            if not dirs:
                break
            top = rng.choice(dirs)
    return best, size


def _size(e: os.DirEntry[str]) -> int:
    """A file's size, not its link's target's, which may be elsewhere; 0 if it is gone."""
    try:
        return e.stat(follow_symlinks=False).st_size
    except OSError:
        return 0


def _entries(top: str) -> tuple[list[os.DirEntry[str]], list[str]]:
    """A folder's files and the paths of its folders, of its first 10,000 entries: a folder can
    hold millions. None of either if it cannot be listed."""
    try:
        with os.scandir(top) as found:
            entries = list(itertools.islice(found, 10_000))
        return ([e for e in entries if e.is_file(follow_symlinks=False)],
                [e.path for e in entries if e.is_dir(follow_symlinks=False)])
    except OSError:
        return [], []


def readable(s: Backend, samples: Sequence[FileMeta]) -> None:
    """Raise if not one of these files can be read. Listing a bucket takes another permission
    than reading from it, and decrypting a third: without them every file would fail by itself."""
    for i, f in enumerate(samples):
        try:
            patiently(s, s.read, f.rel, 0, 1, None)
            patiently(s, s.head, f.rel)  # which also asks for tags, where they are wanted
            return
        except Exception as exc:
            if s.classify(exc).kind is Kind.NOT_FOUND:  # deleted since: that says nothing
                return
            if i + 1 == len(samples):
                raise PermissionError(
                    f"can be listed but not read, as with {f.rel} ({type(exc).__name__}: {exc}). "
                    "If only some of it is closed to you, leave that out with --exclude") from exc


def overlap(src: Backend, dst: Backend, name: str) -> tuple[bool, str]:
    """Whether what was just written to dst as `name` turns up in src's store. Then they are one
    place under two names, such as a bucket and its access point or a directory it is mounted
    on, and a sync or move would delete its own source. Also why that cannot be told, if their
    names leave it open."""
    if within(src, dst) is not None or within(dst, src) is not None:
        return False, ""  # the driver saw that by their names
    kind, other = (b.endpoint.partition(":")[0] for b in (src, dst))
    local = local_root(src.spec)
    root = src.prefix if local is None else os.path.realpath(local)
    if kind == other and kind in ("s3", "gs", "az"):  # both write a path the same way
        look = [(dst.prefix, name)] if paths_overlap(src, dst) else []
    else:  # dst may be src's root, one below it by some part of dst's path, or one above it
        there = local_root(dst.spec)
        below = dst.prefix if there is None else os.path.realpath(there)
        parts, top = [part for part in below.split("/") if part], root
        look = [(root, "/".join([*parts[i:], name])) for i in range(len(parts), -1, -1)]
        while (up := posixpath.dirname(top)) != top and not (
                up.endswith(":") and root.startswith(f"{up}//")):  # https: is no directory
            look.append((up, name))
            top = up
    at, unsure, doubt = copy(src), may_be_one(src, dst), ""
    for path, rel in look:
        for attr in {"prefix", "root"} & vars(at).keys():
            setattr(at, attr, path.rstrip("/") or ("" if local is None else "/"))
        try:
            if patiently(at, at.head, rel) is not None:
                return True, ""
        except Exception as exc:  # not a no, though one to be expected above the source
            c = at.classify(exc)
            if unsure or (c.retryable and c.scope is not Scope.NODE):
                doubt = f"{type(exc).__name__}: {exc}"[:200]
            elif c.scope is Scope.NODE:  # credentials for the source only: no use further up
                break
    if unsure and any(e.endswith(".mrap") for e in (src.endpoint, dst.endpoint)):
        doubt = doubt or "a multi-region access point may answer from a copy that lags"
    return False, doubt


def folds_case(root: str | None) -> bool:
    """Whether the filesystem holding a directory, or that will hold it, ignores case: whether
    the nearest name that exists and has letters is also found with its case swapped."""
    while root and root != "/":
        head, name = os.path.split(root)
        if name != name.swapcase() and os.path.exists(root):
            return os.path.exists(os.path.join(head, name.swapcase()))
        root = head
    return False


@ray.remote(num_cpus=0, max_restarts=-1, max_task_retries=-1)
class NodeProbe:
    def __init__(self) -> None:
        self.lock = threading.Lock()  # two calls run at a time
        self.stats: dict[StatKey, Stats] = {}
        self.throttled: dict[tuple[str, str], float] = {}  # when, by this node's clock
        self.ran: list[int] = []

    def heard(self, stats: dict[StatKey, Stats], throttles: dict[tuple[str, str], float],
              ran: int | None = None) -> None:
        """What a unit running here finished since it last said, for the next look. ran: the
        unit, once it has run a map's function on all its files (worker.tells_ran)."""
        now = time.monotonic()
        with self.lock:
            if ran is not None:
                self.ran.append(ran)
            for key, st in stats.items():
                self.stats.setdefault(key, Stats()).merge(st)
            for key, ago in throttles.items():
                self.throttled[key] = max(self.throttled.get(key, -math.inf), now - ago)

    def scan(self, src: Spec, dst: Spec, work: Any, cfg: Any) -> Any:
        """The first page of the listing. This process runs already: a task waited up to 3 s
        on eight machines for one to start, and nothing could be copied until it returned."""
        from rayferry.scan import scan

        return scan(src, dst, work, cfg)

    def counters(self) -> Counters:
        net = psutil.net_io_counters(pernic=True)
        cards = [net[name] for name in counted(net)]
        rx, tx = sum(c.bytes_recv for c in cards), sum(c.bytes_sent for c in cards)
        disk = psutil.disk_io_counters()
        cpu, throttled = _cpu_seconds()
        mem, mem_limit = _memory()
        retrans, segments = _retransmits()
        with self.lock:
            stats, self.stats, ends, self.throttled = self.stats, {}, self.throttled, {}
            ran, self.ran = self.ran, []
        now = time.monotonic()
        return Counters(now, rx, tx, disk.read_bytes if disk else 0,
                        disk.write_bytes if disk else 0, cpu, throttled, mem, mem_limit,
                        retrans, segments, stats, {k: now - t for k, t in ends.items()},
                        tuple(ran))

    def preflight(self, src: Spec, dst: Spec, write: bool,
                  samples: Sequence[FileMeta] = (), deletes: bool = False, gone: bool = False,
                  imports: str = "") -> Preflight:
        """Check this node against both stores; write=False (a dry run) changes neither. samples:
        files of the source to try to read. deletes: for a sync or a move. gone: the source may
        be all deleted (rayferry undelete). imports: a map's function, "module:function", which
        must load here."""
        threads, files = _thread_limits()
        out = Preflight(ok=True, cpu_limit=_cpu_limit(), mem_limit=_memory()[1],
                        threads=threads, files=files)
        speeds = [s.speed for name, s in psutil.net_if_stats().items() if s.isup and
                  name != "lo" and s.speed > 0]
        out.nic_bps = max(speeds, default=0) * 1e6 / 8
        probe = f".rayferry-probe-{uuid.uuid4().hex[:12]}"
        s = None
        try:
            s = open_backend(src)
            kind = patiently(s, s.stat_root)
            if kind == "missing" and not gone:
                out.errors.append(f"source not found: {redact(src.uri)}")
            elif kind == "dir":
                patiently(s, s.peek)
                readable(s, samples)
                if (root := local_root(src)) is not None:
                    out.disk_r_bps = read_speed(root)
            if not sees(src):
                out.errors.append("source directory is not shared with this node")
        except Exception as exc:
            out.errors.append(f"source: {type(exc).__name__}: {exc}"[:300])
        if imports and (why := maps.unloadable(imports)):
            out.errors.append(why)
        try:
            if not sees(dst):  # and do not write to whatever is there instead
                out.errors.append("destination directory is not shared with this node")
                return replace(out, ok=False)
            d = open_backend(dst)
            if not write:
                patiently(d, d.stat_root)
                out.case_insensitive = folds_case(local_root(dst))
                return replace(out, ok=not out.errors)
            patiently(d, d.mkdir, "")
            meta, crc = FileMeta(rel=probe, size=1), d.caps.always_crc
            patiently(d, d.write, probe, b"x", {}, meta, False,
                      google_crc32c.value(b"x") if crc else None)
            if deletes and s is not None:
                out.overlaps, doubt = overlap(s, d, probe)
                if doubt:
                    out.errors.append(
                        "source and destination may be one place under two names, and this "
                        f"cannot be checked ({doubt}). Use one name for both, or allow this run "
                        "to list the source's whole bucket")
            upper = probe.upper().replace("PROBE", "Probe")
            out.case_insensitive = upper != probe and patiently(d, d.head, upper) is not None
            if d.caps.multipart:
                upload = patiently(d, d.mpu_start, probe, {}, meta, crc)
                patiently(d, d.mpu_abort, probe, upload)
            if patiently(d, d.delete, {probe: None}):  # allowed to write but not to delete
                out.notes.append(f"could not delete the preflight object {probe} on the "
                                 "destination")
            patiently(d, d.flush)
            root = local_root(dst)
            if root is not None:
                out.free = shutil.disk_usage(root).free
                out.disk_w_bps = write_speed(root)
        except Exception as exc:
            out.errors.append(f"destination: {type(exc).__name__}: {exc}"[:300])
        out.ok = not out.errors
        return out
