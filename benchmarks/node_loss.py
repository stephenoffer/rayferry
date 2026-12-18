"""What a copy loses when a machine dies under it.

Each method copies SRC to DST on every node. After --kill-after seconds everything of it on
one node is killed, with that node's raylet, as when a spot instance is reclaimed. Recorded:
how the command ended, what is missing from the destination then, and, if anything is, how
long the same command takes to complete the copy when run again on the nodes left. A run that
ended before its node was lost says so, and shows nothing. The node this script runs on is never
the one that is lost, and copies go to a new folder under DST, which is deleted at the end.

    python benchmarks/node_loss.py SRC DST --methods juicefs-nodes,msc-nodes,full \\
        --kill-after 30 --out s3://bucket/rayferry/results/node-loss.json
"""

from __future__ import annotations

import argparse
import math
import subprocess
import threading
import time
from collections.abc import Callable
from typing import Any

import baselines  # beside this script
import ray
from baselines import TIMED_OUT
from ray import cloudpickle
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
from run_bench import made_with, save, start
from verify import compare, listing
from wipe import own_folder, wipe

from rayferry.cluster import alive_nodes


@ray.remote(num_cpus=0, max_retries=0)
def die() -> None:
    subprocess.run(["pkill", "-9", "-x", "juicefs"], check=False)
    subprocess.run(["pkill", "-9", "-f", "raylet"], check=False)


def wait_until(ready: Callable[[], bool], timeout: float = 900.0) -> bool:
    give_up = time.monotonic() + timeout
    while not (done := ready()) and time.monotonic() < give_up:
        time.sleep(5)
    return done


def attempt(method: str, src: str, dst: str) -> tuple[float, str]:
    """Seconds the command took, and how it ended."""
    started = time.monotonic()
    result = start(method, src, dst, [])
    code = result.get("exit", 0)
    return time.monotonic() - started, result.get("error", "")[:300] or (
        "timed out" if code == TIMED_OUT else f"exit {code}" if code else "ok")


def missing(expected: dict[str, int], dst: str) -> tuple[int, int]:
    wrong = compare(expected, listing(dst))
    lost = wrong["missing"] + wrong["wrong size"]
    return len(lost), sum(expected[rel] for rel in lost)


def lose_a_node(method: str, src: str, dst: str, after: float,
                expected: dict[str, int]) -> dict[str, Any]:
    wipe(dst)
    baselines.install([method])  # the replacement node has no tools yet
    victim = baselines.disposable()[-1]
    pinned = NodeAffinitySchedulingStrategy(victim, soft=False)
    killer = threading.Timer(after, lambda: die.options(scheduling_strategy=pinned).remote())
    killer.start()
    nodes = len(alive_nodes())
    seconds, ended = attempt(method, src, dst)
    killer.cancel()
    # Ray notices later; that is not counted.
    lost = seconds >= after and wait_until(lambda: victim not in alive_nodes())
    if not lost:
        ended += ", but no node was lost before that"
    files, size = missing(expected, dst)
    row = {"method": method, "nodes": nodes, "lost": lost, "seconds": seconds, "ended": ended,
           "missing_files": files, "missing_bytes": size, "rerun_seconds": 0.0, "rerun": ""}
    if files:
        row["rerun_seconds"], row["rerun"] = attempt(method, src, dst)
        row["still_missing"] = missing(expected, dst)[0]
    return row


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--methods", default="juicefs-nodes,msc-nodes,full")
    parser.add_argument("--kill-after", type=float, default=30.0)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=1800.0,
                        help="seconds a method may run")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    dst = own_folder(args.src, args.dst)
    ray.init(address="auto")
    cloudpickle.register_pickle_by_value(baselines)  # workers cannot import this folder
    baselines.TIMEOUT = args.timeout
    if not baselines.disposable():
        parser.error("needs a node to lose besides the one this runs on and the first")
    nodes, expected, rows = len(alive_nodes()), listing(args.src), []
    made = made_with()
    try:
        for rep in range(args.repeats):
            for method in args.methods.split(","):
                wait_until(lambda: len(alive_nodes()) >= nodes)  # the lost node's replacement
                row = {**lose_a_node(method, args.src, dst, args.kill_after, expected),
                       "repeat": rep}
                rows.append(row)
                complete = math.nan if row.get("still_missing") else (
                    row["seconds"] + row["rerun_seconds"])
                lost = f"{row['missing_files']} files, {row['missing_bytes'] / 1e9:.1f} GB"
                print(f"{method} #{rep}: {row['seconds']:.0f}s, {row['nodes']} nodes, "
                      f"{row['ended']}; missing {lost}; re-run {row['rerun_seconds']:.0f}s "
                      f"{row['rerun']}; complete after {complete:.0f}s", flush=True)
                save(args.out, {"args": vars(args), "made_with": made, "runs": rows})
    finally:
        wipe(dst)


if __name__ == "__main__":
    main()
