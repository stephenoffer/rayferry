"""Time copy methods on the same data, measured the same way, in interleaved order.

Methods: the other tools, listed in baselines.py, and rayferry:
  fixed        num_cpus fixed at 1, estimates fixed at priors, no packing (streamed)
  pack         packing but no adaptation (streamed)
  full         rayferry, every byte through the cluster (--server-side never)
  full-server  rayferry, copying inside the store where it can (--server-side auto)

Every run is sampled at 1 Hz with rayferry's node probes (NIC, disk, CPU on every node),
so throughput, time to 90% of steady rate and steadiness come from the same counters for all,
and every run's destination is compared with the source: files missing count as failed.

    python benchmarks/run_bench.py SRC DST --methods naive,raydata,full --repeats 3 \
        --out s3://bucket/rayferry/results/bench-8node.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import statistics
import subprocess
import sys
import threading
import time
from typing import Any

import baselines  # beside this script
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
from baselines import RUNNERS, _on, landed, listing
from ray import cloudpickle
from wipe import wipe

from rayferry.cluster import alive_nodes, start_probe

# method -> (RAYFERRY_ABLATE, --server-side)
RAYFERRY = {"fixed": ("adapt,pack", "never"), "pack": ("adapt", "never"),
            "full": ("", "never"), "full-server": ("", "auto")}


class Sampler:
    """Cluster-wide NIC, disk and CPU rates once a second while a method runs."""

    def __init__(self) -> None:
        self.probes = [start_probe(node_id) for node_id in alive_nodes()]
        self.rows: list[dict[str, float]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> Sampler:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()
        for probe in self.probes:
            ray.kill(probe)

    def _run(self) -> None:
        start, last = time.monotonic(), None
        while not self._stop.wait(1.0):
            now = ray.get([p.counters.remote() for p in self.probes])
            if last is not None:
                row = {"t": time.monotonic() - start}
                for dim in ("rx", "tx", "disk_r", "disk_w", "cpu"):
                    row[dim] = sum((getattr(c, dim) - getattr(p, dim)) / (c.time - p.time)
                                   for c, p in zip(now, last, strict=True) if c.time > p.time)
                self.rows.append(row)
            last = now


def shape(rows: list[dict[str, float]], dim: str) -> dict[str, float]:
    """Steady rate (median of the middle 80%), time to 90% of it, and its variation there."""
    series = [r[dim] for r in rows]
    if len(series) < 10:
        return {}
    middle = series[len(series) // 10: len(series) * 9 // 10]
    steady = statistics.median(middle)
    rolling = [statistics.fmean(series[max(0, i - 4): i + 1]) for i in range(len(series))]
    t90 = next((rows[i]["t"] for i, v in enumerate(rolling) if v >= 0.9 * steady), math.nan)
    mean = statistics.fmean(middle)
    return {f"{dim}_steady": steady, f"{dim}_t90": t90,
            f"{dim}_cv": statistics.pstdev(middle) / mean if mean else 0.0}


def run_rayferry(src: str, dst: str, ablate: str, extra: list[str]) -> dict[str, Any]:
    env = {**os.environ, "RAYFERRY_ABLATE": ablate}
    if src.startswith("gs://anonymous@"):  # pyarrow's way to say it; rayferry takes an option
        src, extra = "gs://" + src.removeprefix("gs://anonymous@"), [*extra, "--src-opt",
                                                                       "anonymous=true"]
    state = f"/tmp/rayferry-bench-state-{time.time_ns()}"
    code = subprocess.run([sys.executable, "-m", "rayferry.cli", "copy", src, dst,
                           "--state-dir", state, "-q", *extra], env=env, check=False,
                          stdout=subprocess.DEVNULL).returncode
    try:  # the state directory's copy: Ray may forward worker output to the same stdout
        with open(f"{state}/summary.json") as f:
            summary = json.load(f)
        return {**summary, "trace": trace(f"{state}/timeline.parquet")}
    except FileNotFoundError:
        raise RuntimeError(f"rayferry exited {code} with no summary") from None
    finally:
        shutil.rmtree(state, ignore_errors=True)


def trace(timeline: str) -> str:
    """Units running and write requests asked for, at about 20 moments of a run."""
    rows = [r for r in pq.read_table(timeline).to_pylist()
            if str(r.get("endpoint") or "").endswith("|w|ops")]
    return " ".join(f"{r['t']:.0f}s:{r['units']}u/{r['used']:.0f}"
                    for r in rows[::max(1, len(rows) // 20)])


KEEP = False  # leave the destination as the last run left it: a sync with nothing to copy
DROP = False  # empty every node's page cache first, so a local source is read from its disk


def drop_caches() -> None:
    cmd = ["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"]
    codes = ray.get([_on(node, subprocess.call, cmd) for node in alive_nodes()])
    if any(codes):
        print(f"could not empty the page cache: exit codes {codes}", flush=True)


def run(method: str, src: str, dst: str, extra: list[str], expected: int) -> dict[str, Any]:
    try:
        return measure(method, src, dst, extra, expected)
    except Exception as exc:  # record it and go on: one bad run must not lose the rest
        return {"method": method, "seconds": math.nan, "files": 0, "bytes": 0, "failed": 0,
                "gbps": math.nan, "error": repr(exc)[:2000]}


def measure(method: str, src: str, dst: str, extra: list[str], expected: int,
            ) -> dict[str, Any]:
    if not KEEP:
        wipe(dst)
    if DROP:
        drop_caches()
    with Sampler() as sampler:
        started = time.monotonic()
        if method in RAYFERRY:
            ablate, server_side = RAYFERRY[method]
            result = run_rayferry(src, dst, ablate, ["--server-side", server_side, *extra])
        else:
            result = RUNNERS[method](src, dst)
        seconds = time.monotonic() - started
    there = landed(dst)  # counted the same way for every method, and outside its time
    row = {"method": method, "seconds": seconds, **there,
           "failed": max(result.get("failed", 0), expected - there["files"]),
           "gbps": there["bytes"] * 8 / seconds / 1e9, "error": ""}
    for dim in ("rx", "tx"):
        row.update(shape(sampler.rows, dim))
    row["timeline"] = sampler.rows
    if method in RAYFERRY:
        row["summary"] = result
    elif "exit" in result:  # a tool that failed part of the copy still shows what landed
        row["exit"] = result["exit"]
    return row


def table(rows: list[dict[str, Any]]) -> str:
    lines = ["| method | runs | seconds (median, range) | Gbit/s | rx t90 s | rx CV "
             "| failed files | errored runs |", "|---|---|---|---|---|---|---|---|"]
    for method in dict.fromkeys(r["method"] for r in rows):
        mine = [r for r in rows if r["method"] == method]
        ok = [r for r in mine if not r["error"]]  # an errored run has no timing to compare

        def med(key: str, rows: list[dict[str, Any]] = ok) -> float:
            return statistics.median([r.get(key, math.nan) for r in rows] or [math.nan])

        secs = [r["seconds"] for r in ok] or [math.nan]
        lines.append(
            f"| {method} | {len(ok)} | {med('seconds'):.0f} ({min(secs):.0f}-{max(secs):.0f})"
            f" | {med('gbps'):.2f} | {med('rx_t90'):.0f} | {med('rx_cv'):.3f}"
            f" | {sum(r['failed'] for r in mine)} | {len(mine) - len(ok)} |")
    return "\n".join(lines)


def save(uri: str, payload: Any) -> None:
    fs, path = pafs.FileSystem.from_uri(uri)
    if isinstance(fs, pafs.LocalFileSystem):
        os.makedirs(os.path.dirname(path), exist_ok=True)
    with fs.open_output_stream(path) as out:
        out.write(json.dumps(payload, indent=1).encode())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--methods", default="naive,fixed,pack,full",
                        help=f"from {', '.join([*RUNNERS, *RAYFERRY])}")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", required=True)
    parser.add_argument("--rayferry-args", default="", help="extra flags for rayferry runs")
    parser.add_argument("--keep", action="store_true",
                        help="don't empty the destination before each run, nor after the last")
    parser.add_argument("--drop-caches", action="store_true",
                        help="empty the page cache on every node before each run")
    parser.add_argument("--timeout", type=float, default=3600.0,
                        help="seconds a command-line tool may run; what landed still counts")
    args = parser.parse_args()
    ray.init(address="auto")
    # Workers on other nodes cannot import modules beside this script: ship their code.
    cloudpickle.register_pickle_by_value(baselines)
    methods, rows = args.methods.split(","), []
    if unknown := set(methods) - {*RUNNERS, *RAYFERRY}:
        parser.error(f"unknown methods: {', '.join(sorted(unknown))}")
    expected = len(listing(args.src))
    baselines.TIMEOUT = args.timeout
    global KEEP, DROP
    KEEP, DROP = args.keep, args.drop_caches
    baselines.install(methods)
    for rep in range(args.repeats):
        for method in methods[rep % len(methods):] + methods[:rep % len(methods)]:
            row = run(method, args.src, args.dst, args.rayferry_args.split(), expected)
            row["repeat"] = rep
            rows.append(row)
            inside = f" ({row['summary']['seconds']:.0f}s in rayferry)" if "summary" in row else ""
            print(f"{method} #{rep}: {row['seconds']:.0f}s{inside} {row['gbps']:.2f} Gbit/s "
                  f"{row['files']} files failed {row['failed']} {row['error']}", flush=True)
            if "summary" in row:
                print(f"  {row['summary'].pop('trace')}", flush=True)
            save(args.out, {"args": vars(args), "runs": rows})
    if not KEEP:
        wipe(args.dst)
    print(table(rows))


if __name__ == "__main__":
    main()
