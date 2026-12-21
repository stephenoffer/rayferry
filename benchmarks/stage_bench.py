"""Race rayferry stage against s5cmd on every node: each node gets every file of SRC that
--include picks, on its own disk at DST. A run counts once every node has all of it; then each
node's copy is counted, file for file and byte for byte, and removed.

    python benchmarks/stage_bench.py s3://b/data/full /mnt/local_storage/staged \
        --include 'large/0000/0[0-4]*' --repeats 2 --out s3://b/results/x.json

rayferry runs `rayferry stage`: a copy on each node, by that node alone. s5cmd runs on every
node at once with the same list of files, 256 workers each (its default).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import subprocess
import sys
import time
import uuid
from typing import Any

import baselines
import pyarrow.fs as pafs
import ray
from baselines import _on, _s5cmd_commands
from map_bench import objects
from ray import cloudpickle

from rayferry.cluster import alive_nodes


def held(root: str) -> tuple[int, int]:
    """Files and bytes under root on this node."""
    files = size = 0
    for dirpath, _, names in os.walk(root):
        for name in names:
            files += 1
            size += os.path.getsize(os.path.join(dirpath, name))
    return files, size


def wipe(root: str) -> None:
    shutil.rmtree(root, ignore_errors=True)


def every_node(fn: Any, *args: Any) -> list[Any]:
    return ray.get([_on(i, fn, *args) for i in alive_nodes()])


def rayferry_stage(src: str, dst: str, include: str, _: dict[str, int]) -> tuple[int, Any]:
    """In a process of its own, as a user would run it."""
    out = subprocess.run([sys.executable, "-m", "rayferry.cli", "stage", src, dst, "--include",
                          include, "--state-dir", f"/tmp/rayferry-stage-{uuid.uuid4().hex}",
                          "--json-progress", "-q"], capture_output=True, text=True)
    lines = [json.loads(line) for line in out.stdout.splitlines() if line.startswith("{")]
    summary: dict[str, Any] = lines[-1] if lines else {"stderr": out.stderr[-2000:]}
    summary["nodes"] = {ip: {k: r.get(k) for k in ("status", "seconds", "files", "error")}
                        for ip, r in summary.get("nodes", {}).items()}  # each node's own time
    return out.returncode, summary


def s5cmd_everywhere(src: str, dst: str, _: str, found: dict[str, int]) -> tuple[int, Any]:
    lines = [f'cp "{src.rstrip("/")}/{rel}" "{dst.rstrip("/")}/{rel}"' for rel in sorted(found)]
    codes = every_node(_s5cmd_commands, lines)
    return max(codes, key=abs, default=0), {}


METHODS = {"rayferry": rayferry_stage, "s5cmd": s5cmd_everywhere}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst", help="a directory on each node's own disk")
    parser.add_argument("--include", required=True)
    parser.add_argument("--methods", default="rayferry,s5cmd")
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    ray.init(address="auto", logging_level=logging.ERROR, log_to_driver=False)
    cloudpickle.register_pickle_by_value(baselines)  # workers cannot import this folder
    found = objects(args.src, args.include)
    want = (len(found), sum(found.values()))
    nodes = len(alive_nodes())
    print(f"{want[0]:,} files, {want[1] / 1e9:,.1f} GB, onto each of {nodes} nodes", flush=True)
    rows = []
    for repeat in range(args.repeats):
        for method in args.methods.split(","):
            every_node(wipe, args.dst)
            begun = time.monotonic()
            code, summary = METHODS[method](args.src, args.dst, args.include, found)
            seconds = time.monotonic() - begun
            got = every_node(held, args.dst)
            every_node(wipe, args.dst)
            short = sum(1 for g in got if g != want)
            rows.append({"method": method, "repeat": repeat, "exit": code,
                         "seconds": round(seconds, 1), "nodes": nodes, "nodes_short": short,
                         "gb_per_s_per_node": round(want[1] / 1e9 / seconds, 2),
                         "summary": summary})
            print(json.dumps(rows[-1]), flush=True)
    for method in args.methods.split(","):
        times = sorted(r["seconds"] for r in rows if r["method"] == method)
        print(f"| {method} | {len(times)} | {times[len(times) // 2]:.0f} ({times[0]:.0f}-"
              f"{times[-1]:.0f}) | {max(r['nodes_short'] for r in rows if r['method'] == method)} "
              "nodes short at most |", flush=True)
    fs, path = pafs.FileSystem.from_uri(args.out)
    with fs.open_output_stream(path) as f:
        f.write(json.dumps(rows, indent=1).encode())


if __name__ == "__main__":
    main()
