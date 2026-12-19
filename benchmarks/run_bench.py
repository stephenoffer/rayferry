"""Time copy methods on the same data, measured the same way, in interleaved order.

Methods: the other tools, listed in baselines.py, and rayferry:
  fixed        num_cpus fixed at 1, no packing, and every estimate as it was at the start: what
               operations cost, how long units take, what nodes and stores can do (streamed)
  pack         the same with packing (streamed)
  full         rayferry, every byte through the cluster (--server-side never)
  full-server  rayferry, copying inside the store where it can (--server-side auto)
Any of these as METHOD@DIR runs rayferry from the checkout at DIR instead, on every node, so that
two versions can take turns on the same machines: full,full@/tmp/rayferry-main.

Every run is sampled at 1 Hz with rayferry's node probes (NIC, disk, CPU on every node),
so throughput, time to 90% of steady rate and steadiness come from the same counters for all.

After the clock stops, every copy is compared with its source in the same way: names and sizes,
and with --crc-from every byte. A run counts as complete only if nothing is wrong there and its
command said so too. Partial runs, and those that ran out of time, get rows of their own in the
table: the time of half a copy says nothing next to that of a whole one.

Copies go to a new folder under DST, the only place this script deletes from. It needs
pip install "rayferry[bench]", on every node.

    python benchmarks/run_bench.py SRC DST --methods naive,raydata,full --repeats 3 \
        --out s3://bucket/rayferry/results/bench-8node.json
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from typing import Any

import baselines  # beside this script
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
import verify
from baselines import RUNNERS, TIMED_OUT
from ray import cloudpickle
from ray.exceptions import GetTimeoutError, RayError
from verify import check, compare, listing
from wipe import own_folder, wipe

from rayferry.cluster import alive_nodes, start_probe

# method -> (RAYFERRY_ABLATE, --server-side)
RAYFERRY = {"fixed": ("adapt,pack", "never"), "pack": ("adapt", "never"),
            "full": ("", "never"), "full-server": ("", "auto")}
ENDS = ("complete", "partial", "timed out", "error")


class Sampler:
    """Cluster-wide NIC, disk and CPU rates once a second while a method runs. Each row says how
    many nodes it covers: one that is gone, or too busy to answer, is left out of it."""

    def __init__(self) -> None:
        self.probes = {node_id: start_probe(node_id) for node_id in alive_nodes()}
        self.rows: list[dict[str, float]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> Sampler:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()
        for probe in self.probes.values():
            ray.kill(probe)

    def _counters(self) -> dict[str, Any]:
        refs = {node: probe.counters.remote() for node, probe in self.probes.items()}
        ready = set(ray.wait(list(refs.values()), num_returns=len(refs), timeout=5)[0])
        out = {}
        for node, ref in refs.items():
            if ref in ready:
                with contextlib.suppress(RayError):
                    out[node] = ray.get(ref)
        return out

    def _run(self) -> None:
        start, last = time.monotonic(), dict[str, Any]()
        while not self._stop.wait(1.0):
            now = self._counters()
            both = [(now[n], last[n]) for n in now if n in last and now[n].time > last[n].time]
            if last:
                self.rows.append({"t": time.monotonic() - start, "nodes": len(both), **{
                    dim: sum((getattr(c, dim) - getattr(p, dim)) / (c.time - p.time)
                             for c, p in both) for dim in ("rx", "tx", "disk_r", "disk_w", "cpu")}})
            last = now


def shape(rows: list[dict[str, float]], dim: str) -> dict[str, float]:
    """Steady rate (median of the middle 80%), time to 90% of it, and its variation there."""
    most = max((r["nodes"] for r in rows), default=0)
    rows = [r for r in rows if r["nodes"] == most]  # a sum over fewer nodes looks like a drop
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


def run_rayferry(src: str, dst: str, ablate: str, extra: list[str],
                 checkout: str = "") -> dict[str, Any]:
    if src.startswith("gs://anonymous@"):  # pyarrow's way to say it; rayferry takes an option
        src, extra = "gs://" + src.removeprefix("gs://anonymous@"), [*extra, "--src-opt",
                                                                       "anonymous=true"]
    state = f"/tmp/rayferry-bench-state-{uuid.uuid4().hex}"
    env = {**os.environ, "RAYFERRY_ABLATE": ablate}
    if checkout:  # outside the job's environment, the CLI ships its own code to its workers
        env["PYTHONPATH"] = checkout
        env.pop("RAY_JOB_CONFIG_JSON_ENV_VAR", None)
    code = baselines.run_command(
        [sys.executable, "-m", "rayferry.cli", "copy", src, dst, "--state-dir", state, "-q",
         *extra], env, cwd=checkout or None)
    try:  # the state directory's copy: Ray may forward worker output to the same stdout
        with open(f"{state}/summary.json") as f:
            summary = json.load(f)
        return {"exit": code, "summary": summary, "trace": trace(f"{state}/timeline.parquet")}
    except FileNotFoundError:
        if code == TIMED_OUT:  # and then it did not stop in time to write one
            return {"exit": code}
        raise RuntimeError(f"rayferry exited {code} with no summary") from None
    finally:
        shutil.rmtree(state, ignore_errors=True)


def trace(timeline: str) -> str:
    """Units running and write requests asked for, at about 20 moments of a run."""
    rows = [r for r in pq.read_table(timeline).to_pylist()
            if str(r.get("endpoint") or "").endswith("|w|ops")]
    return " ".join(f"{r['t']:.0f}s:{r['units']}u/{r['used']:.0f}"
                    for r in rows[::max(1, len(rows) // 20)])


KEEP = False  # leave the copy for the next run: a sync with nothing to copy
DROP = False  # empty every node's page cache first, so a local source is read from its disk


def drop_caches() -> None:
    cmd = ["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"]
    codes = ray.get([baselines._on(node, subprocess.call, cmd) for node in alive_nodes()])
    if any(codes):
        print(f"could not empty the page cache: exit codes {codes}", flush=True)


def start(method: str, src: str, dst: str, extra: list[str]) -> dict[str, Any]:
    """Run a method to its end: its exit code, or the error it ended in, and what it reports."""
    try:
        name, _, checkout = method.partition("@")
        if name in RAYFERRY:
            ablate, server_side = RAYFERRY[name]
            return run_rayferry(src, dst, ablate, ["--server-side", server_side, *extra],
                                checkout)
        return RUNNERS[method](src, dst)
    except GetTimeoutError:
        return {"exit": TIMED_OUT}
    except Exception as exc:  # what landed is still counted
        return {"error": repr(exc)[:2000]}


def judge(result: dict[str, Any], expected: dict[str, int], there: dict[str, int],
          wrong: dict[str, list[str]]) -> dict[str, Any]:
    """How a run ended, going by its command and by what is at the destination, whatever the
    tool says of it."""
    bad = {key for keys in wrong.values() for key in keys}
    code = result.get("exit", 0)
    ended = "timed out" if code == TIMED_OUT else "error" if result.get("error") else (
        "partial" if code or bad else "complete")
    return {"ended": ended, "exit": code, "error": result.get("error", ""),
            "files": len(there), "bytes": sum(there.values()),
            "right_bytes": sum(size for key, size in expected.items() if key not in bad),
            "missing_bytes": sum(size for key, size in expected.items() if key in bad),
            "wrong": {what: len(keys) for what, keys in wrong.items()},
            "wrong_files": len(bad), "examples": {k: v[:5] for k, v in wrong.items() if v}}


def run(method: str, *args: Any) -> dict[str, Any]:
    try:
        return measure(method, *args)
    except Exception as exc:  # record it and go on: one bad run must not lose the rest
        unknown = dict.fromkeys(("seconds", "gbps", "wrong_files", "missing_bytes"), math.nan)
        return {"method": method, "ended": "error", "error": f"not measured: {exc!r}"[:2000],
                "files": 0, **unknown}


def measure(method: str, src: str, dst: str, extra: list[str], expected: dict[str, int],
            crc_from: str = "") -> dict[str, Any]:
    if not KEEP:
        wipe(dst)
    if DROP:
        drop_caches()
    with Sampler() as sampler:
        started = time.monotonic()
        result = start(method, src, dst, extra)
        seconds = time.monotonic() - started
    if method in RUNNERS and (result.get("error") or result.get("exit") == TIMED_OUT):
        baselines.stop_tools()  # or it goes on writing while the copy is checked
    started = time.monotonic()
    there = listing(dst)
    wrong = compare(expected, there)
    if crc_from:
        wrong["wrong crc32c"] = check(crc_from, dst)[2]["wrong crc32c"]
    row = {"method": method, "seconds": seconds, **judge(result, expected, there, wrong),
           "checked_seconds": time.monotonic() - started}
    row["gbps"] = row["right_bytes"] * 8 / seconds / 1e9
    for dim in ("rx", "tx"):
        row.update(shape(sampler.rows, dim))
    return {**row, "timeline": sampler.rows,
            **{k: v for k, v in result.items() if k in ("summary", "trace")}}


def table(rows: list[dict[str, Any]]) -> str:
    lines = ["| method | ended | runs | seconds (median, range) | Gbit/s | rx t90 s | rx CV "
             "| wrong files | missing GB |", "|---|---|---|---|---|---|---|---|---|"]
    for method in dict.fromkeys(r["method"] for r in rows):
        for ended in ENDS:
            mine = [r for r in rows if (r["method"], r["ended"]) == (method, ended)]
            if not mine:
                continue

            def med(key: str, rows: list[dict[str, Any]] = mine) -> float:
                return statistics.median(r.get(key, math.nan) for r in rows)

            secs = [r["seconds"] for r in mine]
            lines.append(
                f"| {method} | {ended} | {len(mine)} | {med('seconds'):.0f} "
                f"({min(secs):.0f}-{max(secs):.0f}) | {med('gbps'):.2f} | {med('rx_t90'):.0f}"
                f" | {med('rx_cv'):.3f} | {med('wrong_files'):.0f}"
                f" | {med('missing_bytes') / 1e9:.1f} |")
    return "\n".join(lines)


def commit_of(path: str) -> str:
    with contextlib.suppress(OSError, subprocess.CalledProcessError):  # no git, or no checkout
        return subprocess.run(
            ["git", "describe", "--always", "--dirty", "--abbrev=40"], text=True, check=True,
            cwd=path, capture_output=True).stdout.strip()
    return ""


def made_with(methods: Sequence[str] = ()) -> dict[str, Any]:
    """What it takes to repeat these runs, or to tell why others differ."""
    versions = {"python": platform.python_version()}
    for package in ("rayferry", "ray", "pyarrow", "pandas", "boto3", "google-crc32c"):
        with contextlib.suppress(PackageNotFoundError):
            versions[package] = version(package)
    checkouts = {m: commit_of(m.partition("@")[2]) for m in methods if "@" in m}
    return {"when": datetime.now(UTC).isoformat(),
            "commit": commit_of(os.path.dirname(os.path.abspath(__file__))),
            "checkouts": checkouts,
            "versions": versions, "nodes": baselines.machines(),
            "tools": {**{name: url for name, (url, _) in baselines.RELEASES.items()},
                      "awscli": baselines.AWSCLI, "s3p": baselines.S3P[0]}}


def strict(value: Any) -> Any:
    """The same with null for what could not be measured: JSON has no NaN."""
    if isinstance(value, dict):
        return {k: strict(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [strict(v) for v in value]
    return None if isinstance(value, float) and not math.isfinite(value) else value


def save(uri: str, payload: Any) -> None:
    fs, path = pafs.FileSystem.from_uri(uri)
    if isinstance(fs, pafs.LocalFileSystem):
        os.makedirs(os.path.dirname(path), exist_ok=True)
    with fs.open_output_stream(path) as out:
        out.write(json.dumps(strict(payload), indent=1, allow_nan=False).encode())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst", help="the copies go to a new folder here")
    parser.add_argument("--methods", default="naive,fixed,pack,full",
                        help=f"from {', '.join([*RUNNERS, *RAYFERRY])}")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", required=True)
    parser.add_argument("--rayferry-args", default="", help="extra flags for rayferry runs")
    parser.add_argument("--keep", action="store_true",
                        help="don't empty the destination between runs, as for a sync that "
                             "finds nothing to copy")
    parser.add_argument("--drop-caches", action="store_true",
                        help="empty the page cache on every node before each run")
    parser.add_argument("--timeout", type=float, default=3600.0,
                        help="seconds a method may run; what landed still counts")
    parser.add_argument("--crc-from", default="", metavar="SOURCE",
                        help="read every copy back, too, and compare its CRC32C with this "
                             ".manifest.parquet or copy of the source: for results to publish")
    args = parser.parse_args()
    methods, rows = args.methods.split(","), []
    if unknown := {m for m in methods
                   if m not in RUNNERS and m.partition("@")[0] not in RAYFERRY}:
        parser.error(f"unknown methods: {', '.join(sorted(unknown))}")
    dst = own_folder(args.src, args.dst)
    ray.init(address="auto")
    # Workers on other nodes cannot import modules beside this script: ship their code.
    cloudpickle.register_pickle_by_value(baselines)
    cloudpickle.register_pickle_by_value(verify)
    if not (expected := listing(args.src)):
        parser.error(f"{args.src} has no files")
    baselines.TIMEOUT = args.timeout
    global KEEP, DROP
    KEEP, DROP = args.keep, args.drop_caches
    baselines.install(methods)
    made = made_with(methods)
    try:
        for rep in range(args.repeats):
            for method in methods[rep % len(methods):] + methods[:rep % len(methods)]:
                row = run(method, args.src, dst, args.rayferry_args.split(), expected,
                          args.crc_from)
                row["repeat"] = rep
                rows.append(row)
                inside = (f" ({row['summary']['seconds']:.0f}s in rayferry)"
                          if "summary" in row else "")
                print(f"{method} #{rep}: {row['ended']}, {row['seconds']:.0f}s{inside} "
                      f"{row['gbps']:.2f} Gbit/s, {row['files']} files, {row['wrong_files']} "
                      f"wrong, {row['missing_bytes'] / 1e9:.1f} GB missing {row['error']}",
                      flush=True)
                if "trace" in row:
                    print(f"  {row.pop('trace')}", flush=True)
                save(args.out, {"args": vars(args), "made_with": made, "runs": rows})
    finally:
        wipe(dst)
    print(table(rows))


if __name__ == "__main__":
    main()
