"""Every kind of job, on every size of file and shape of cluster, against the simulated hardware.

Each run's utilization is the least time its hardware allows over the time it took. The least
time is that of its busiest resource, its work spread perfectly: every node's card, disk and
cores, each store's bandwidth, and each class of a store's requests a second.

`python -m tests.matrix [name-filter] [--jobs N]` runs them and prints a table.
"""

from __future__ import annotations

import contextlib
import io
import json
import math
import multiprocessing
import random
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import replace

from rayferry.backends.base import GiB, MiB
from rayferry.meta import FileMeta, Op, OpKind
from rayferry.meta import type_key as type_of
from rayferry.packer import CHECK_PIECE, LIMITS
from rayferry.plan import COPY_WHOLE
from rayferry.shards import compact_groups, pack_groups
from tests import sim
from tests.sim import Machine, Scenario, Store, Work, node_id, nvme

KiB = 1024
TARGET = 30.0  # seconds the hardware allows each run, at the least
COPYING = Work()
START = 2.0  # seconds to start: a worker process, and the first requests' round trips

# What preflight's one synced write of 64 MiB measured on an m6id.8xlarge's NVMe disk, which
# writes 1.8 GB/s: where a local disk's estimate starts.
PROBED = 1.16e9
# And its read of 64 MiB of a file, pages dropped: 1.83 GB/s on a disk that read 3.5 GB/s with 8
# readers (December 2026), in proportion to the 2.5 GB/s a machine's disk reads here.
PROBED_R = 1.3e9
CLUSTERS: dict[str, Callable[[], dict[str, Machine]]] = {
    "1x32": lambda: {node_id(0): Machine(probed_disk_w=PROBED, probed_disk_r=PROBED_R)},
    "8x32": lambda: {node_id(i): Machine(probed_disk_w=PROBED, probed_disk_r=PROBED_R)
                      for i in range(8)},
    "1x8": lambda: {node_id(0): Machine(cpus=8, memory=32e9, probed_disk_w=PROBED,
                                    probed_disk_r=PROBED_R)},
}
SIZES: dict[str, list[tuple[float, int, int]]] = {  # (share of files, smallest, largest)
    "tiny": [(1.0, 4 * KiB, 64 * KiB)],
    "small": [(1.0, 64 * KiB, MiB)],
    "medium": [(1.0, MiB, 16 * MiB)],
    "large": [(1.0, 16 * MiB, 256 * MiB)],
    "huge": [(1.0, GiB, 8 * GiB)],
    # As the benchmarks' 50 GB sample: most files tiny, most bytes in a few large ones.
    "mixed": [(0.8456, 4 * KiB, 64 * KiB), (0.1057, 64 * KiB, MiB), (0.0423, MiB, 16 * MiB),
              (0.0063, 16 * MiB, 256 * MiB), (0.00004, 5 * GiB, 5 * GiB + 1)],
}
EXT = {"copy": ".bin", "check": ".bin", "hash": ".bin", "restore": ".bin", "map": ".json",
       "pack": ".jpg", "compact": ".parquet"}


def files(sizes: str, count: int, ext: str, seed: int = 7) -> list[FileMeta]:
    """count files, spread evenly in log scale within each class; at least one in each."""
    rng, out = random.Random(seed), []
    for share, low, high in SIZES[sizes]:
        for _ in range(max(1, round(share * count))):
            size = int(math.exp(rng.uniform(math.log(low), math.log(high))))
            rel = f"d{len(out) % 97:02}/f{len(out):07}{ext}"
            out.append(FileMeta(rel, size, version="v1", type_key=type_of(rel, None)))
    return out


def ops_of(sc: Scenario) -> list[Op]:
    """The ops rayferry's plan makes of the scenario's files, near enough to count requests:
    parts of 128 MiB, where it sizes them as it goes."""
    job, fs = sc.work.job, sc.files
    if sc.purge:
        return [Op(OpKind.DELETE, spent=tuple(fs[i:i + 1000])) for i in range(0, len(fs), 1000)]
    if job in ("pack", "compact"):
        grouped = (pack_groups if job == "pack" else compact_groups)(fs, sc.work.target, "part")
        return [Op(OpKind.MAP, FileMeta(g.rel, sum(m.size for m in g.members)),
                   members=g.members) for g in grouped]
    out: list[Op] = []
    for f in fs:
        if job == "check":
            out += [Op(OpKind.CHECK, f, at, min(at + CHECK_PIECE, f.size))
                    for at in range(0, f.size, CHECK_PIECE)]
        elif job == "hash":
            out.append(Op(OpKind.HASH, f, 0, f.size, algos=sc.work.algos))
        elif job == "restore":
            out.append(Op(OpKind.RESTORE, f))
        elif job == "map":
            out.append(Op(OpKind.MAP, f))
        elif sc.copy and f.size <= COPY_WHOLE:
            out.append(Op(OpKind.COPY, f))
        elif f.size < LIMITS[-1]:
            out.append(Op(OpKind.FILE, f))
        else:
            kind = OpKind.COPY_PART if sc.copy else OpKind.PART
            out += [Op(OpKind.START, f), Op(OpKind.FINALIZE, f)]
            out += [Op(kind, f, at, min(at + 128 * MiB, f.size))
                    for at in range(0, f.size, 128 * MiB)]
    if sc.move:
        out += [Op(OpKind.DELETE, spent=tuple(fs[i:i + 1000])) for i in range(0, len(fs), 1000)]
    return out


def bound(sc: Scenario) -> tuple[float, str]:
    """The least time the hardware allows the run, and the resource that allows no less."""
    world = sim.World(sc.machines, sc.stores, sc.src, sc.dst, work=sc.work)
    piped = not sc.copy and sc.work.job in ("copy", "pack")
    load: dict[str, float] = {}
    cap: dict[str, float] = {}

    def add(name: str, amount: float, most: float) -> None:
        if math.isfinite(most) and amount:
            load[name], cap[name] = load.get(name, 0.0) + amount, most

    nodes = list(sc.machines.values())
    total = {"rx": sum(m.nic for m in nodes), "tx": sum(m.nic for m in nodes),
             "disk_r": sum(m.disk_r for m in nodes), "disk_w": sum(m.disk_w for m in nodes)}
    cores = sum(m.cpus for m in nodes)
    for op in ops_of(sc):
        for req in sim.requests(op, sc.src, sc.dst, piped, sc.work):
            add("cores", world.cpu_of(req), cores)
            sent = [req] if req.side != "p" else sim.halves(req, sc.dst)
            for one in sent:
                if one.side == "f":
                    continue
                store = sc.stores[one.ep]
                n = one.keys if one.side in ("d", "w") else max(1, len(one.parts))
                add(f"{one.ep} {'reads' if one.cls == 'r' else 'writes'}", n,
                    store.reads if one.cls == "r" else store.writes)
                if one.side == "c":
                    add(f"{one.ep} copies", one.size, store.copy_bandwidth)
                elif one.side in ("r", "w"):
                    dim = ("disk_r" if store.local else "rx") if one.side == "r" else (
                        "disk_w" if store.local else "tx")
                    add(f"nodes' {dim}", one.size, total[dim])
                    add(f"{one.ep} {'out' if one.side == 'r' else 'in'}", one.size,
                        store.bandwidth)
    name = max(load, key=lambda k: load[k] / cap[k])
    return load[name] / cap[name], name


def sized(make: Callable[[int], Scenario], target: float = TARGET) -> Scenario:
    """The scenario with as many files as make it take target seconds at the least."""
    sc = make(2000)
    for _ in range(3):
        least, _ = bound(sc)
        if abs(least - target) < 0.1 * target:
            break
        sc = make(max(1, round(len(sc.files) * target / least)))
    return sc


S3, DST, DISK = "s3://src", "s3://dst", "file:///mnt/local_storage/bench"


def label(route: str, sizes: str, cluster: str, work: Work = COPYING,
          spread: bool = False) -> str:
    return f"{route} {sizes} {cluster}" + (" spread" if spread else "") + (
        " heavy" if work.fn_cpu > 1e-8 and work.job == "map" else "")


def scenario(route: str, sizes: str, cluster: str, work: Work = COPYING,
             spread: bool = False) -> Scenario:
    """route: s3>s3 through the nodes, s3=s3 inside the store, s3>disk or disk>s3 a node's own
    disk, move> and move= the moves, delete, check, hash, restore, map, pack or compact.
    spread: keys over ten prefixes, which S3 serves ten times the requests of one."""
    ops = 10 if spread else 1
    s3 = lambda: Store(reads=5500.0 * ops, writes=3500.0 * ops,  # noqa: E731
                       copy_bandwidth=20e9)
    stores = {S3: s3(), DST: s3(), DISK: nvme(), "memory://out": Store()}
    src, dst = (DISK if route == "disk>s3" else S3), (
        DISK if route == "s3>disk" else "memory://out" if route in ("hash", "restore") else DST)

    def make(count: int) -> Scenario:
        return Scenario(label(route, sizes, cluster, work, spread), CLUSTERS[cluster](), stores,
                        src, dst, files(sizes, count, EXT.get(work.job, ".bin")),
                        copy=route in ("s3=s3", "move="), move=route.startswith("move"),
                        purge=route == "delete", work=work)

    sc = sized(make)
    return replace(sc, limit=max(300.0, 10 * bound(sc)[0]))


HEAVY = Work("map", fn_cpu=1 / 20e6)  # a function in Python, 20 MB/s a core: decode, encode
LIGHT = Work("map", fn_cpu=1 / 2e9, fn_out=0.3)  # one that barely touches its bytes: gzip -1
SIX = ("tiny", "small", "medium", "large", "huge", "mixed")


Case = tuple[str, tuple[object, ...], dict[str, object]]


def matrix() -> list[Case]:
    out: list[Case] = []

    def add(*args: object, **kw: object) -> None:
        out.append((label(*args, **kw), args, kw))  # type: ignore[arg-type]

    for size in SIX:
        for cluster in ("1x32", "8x32", "1x8"):
            add("s3>s3", size, cluster)
        for cluster in ("1x32", "8x32"):
            add("s3=s3", size, cluster)
        for cluster in ("1x32", "1x8"):
            add("s3>disk", size, cluster)
        add("disk>s3", size, "1x32")
        add("check", size, "1x32", Work("check"))
        add("hash", size, "1x32", Work("hash", algos=("sha256",)))
    for size in ("tiny", "small"):
        for cluster in ("1x32", "8x32"):
            add("s3>s3", size, cluster, spread=True)
    for size in ("tiny", "mixed"):
        add("move=", size, "1x32")
        add("move>", size, "1x32")
    for cluster in ("1x32", "8x32"):
        add("delete", "tiny", cluster)
    for cluster in ("1x8", "8x32"):
        add("check", "mixed", cluster, Work("check"))
        add("hash", "mixed", cluster, Work("hash", algos=("sha256",)))
    add("restore", "tiny", "1x32", Work("restore"))
    for size in ("small", "medium", "large"):
        for cluster in ("1x32", "8x32"):
            add("map", size, cluster, HEAVY)
    for size in ("small", "large"):
        add("map", size, "1x32", LIGHT)
    for size in ("tiny", "small"):
        add("pack", size, "1x32", Work("pack", fn_cpu=1 / 2e9))
    for size in ("small", "medium"):
        add("compact", size, "1x32", Work("compact", fn_cpu=1 / 300e6, fn_out=0.9))
    return out


def measure(case: Case, seed: int = 1) -> dict[str, object]:
    _, args, kw = case
    sc = scenario(*args, **kw)  # type: ignore[arg-type]
    least, what = bound(sc)
    began = time.perf_counter()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            out = sim.run(sc, tmp, seed=seed)
        seconds, status, throttles = out.seconds, out.summary["status"], out.throttles
        units = out.summary["units"]
    except sim.Overtime as exc:
        seconds, status, throttles, units = math.inf, str(exc), 0, {}
    return {"name": sc.name, "files": len(sc.files), "gb": sum(f.size for f in sc.files) / 1e9,
            "bound_s": least, "binding": what, "seconds": seconds,
            "utilization": least / seconds, "after_start": least / max(seconds - START, least),
            "status": status, "throttles": throttles, "units": units,
            "simulated_in": time.perf_counter() - began}


def shown(case: Case) -> str:
    """The run of a case, second by second, as sim.show prints it."""
    _, args, kw = case
    sc = scenario(*args, **kw)  # type: ignore[arg-type]
    least, what = bound(sc)
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()) as out:
        try:
            record = sim.run(sc, tmp)
            print(f"least {least:.1f} s by {what}: utilization {least / record.seconds:.0%}")
            sim.show(sc, record)
        except sim.Overtime as exc:
            print(f"{sc.name}: {exc}")
    return out.getvalue()


def main(argv: list[str]) -> None:
    jobs = multiprocessing.cpu_count()
    if "--show" in argv:
        argv.remove("--show")
        cases = [c for c in matrix() if any(a == c[0] for a in argv)]
        with multiprocessing.get_context("fork").Pool(len(cases) or 1) as pool:
            for text in pool.imap(shown, cases):
                print(text, flush=True)
        return
    if "--jobs" in argv:
        at = argv.index("--jobs")
        jobs, argv = int(argv[at + 1]), argv[:at] + argv[at + 2:]
    seeds = 1  # --seeds n: each case n times, each in a world of its own chance, and the mean
    if "--seeds" in argv:
        at = argv.index("--seeds")
        seeds, argv = int(argv[at + 1]), argv[:at] + argv[at + 2:]
    cases = [c for c in matrix() if not argv or any(a in c[0] for a in argv)]
    with multiprocessing.get_context("fork").Pool(jobs, maxtasksperchild=1) as pool:
        runs: dict[str, list[dict[str, object]]] = {}
        for row in pool.starmap(measure, [(c, s) for c in cases for s in range(1, seeds + 1)]):
            runs.setdefault(str(row["name"]), []).append(row)
            print("RESULT " + json.dumps(row), flush=True)
    rows = []
    for each in runs.values():
        row = dict(each[0])
        for k in ("seconds", "utilization", "after_start"):
            row[k] = sum(float(r[k]) for r in each) / len(each)  # type: ignore[arg-type]
        rows.append(row)
    rows.sort(key=lambda r: r["utilization"])  # type: ignore[arg-type,return-value]
    print(f"{'scenario':38} {'files':>8} {'GB':>7} {'least':>6} {'took':>7} {'util':>5} "
          f"{'w/o start':>9}  binding")
    for r in rows:
        print(f"{r['name']:38} {r['files']:8} {r['gb']:7.1f} {r['bound_s']:6.1f} "
              f"{r['seconds']:7.1f} {r['utilization']:5.0%} {r['after_start']:9.0%}  "
              f"{r['binding']} {r['status'] if r['status'] != 'complete' else ''}")


if __name__ == "__main__":
    main(sys.argv[1:])
