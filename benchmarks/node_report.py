"""Summary of a run's timeline: what each node delivered and what rayferry learned, and
each endpoint's estimate against what the running units asked of it.

    python benchmarks/node_report.py STATE_DIR/timeline.parquet
"""

from __future__ import annotations

import argparse
import statistics
import urllib.request
from typing import Any

import pyarrow.parquet as pq
import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry.cluster import alive_nodes


@ray.remote(num_cpus=0)
def instance_type() -> str:
    """EC2 instance type from the metadata service (IMDSv2), or '?' elsewhere."""
    try:
        put = urllib.request.Request("http://169.254.169.254/latest/api/token", method="PUT",
                                     headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
        token = urllib.request.urlopen(put, timeout=2).read().decode()
        get = urllib.request.Request("http://169.254.169.254/latest/meta-data/instance-type",
                                     headers={"X-aws-ec2-metadata-token": token})
        return urllib.request.urlopen(get, timeout=2).read().decode()
    except OSError:
        return "?"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("timeline")
    args = parser.parse_args()
    ray.init(address="auto")
    nodes = alive_nodes()
    types = dict(zip(
        (nid[:12] for nid in nodes),
        ray.get([instance_type.options(scheduling_strategy=NodeAffinitySchedulingStrategy(
            nid, soft=False)).remote() for nid in nodes]), strict=True))
    cpus = {nid[:12]: info.cpu for nid, info in nodes.items()}
    table = pq.read_table(args.timeline).to_pylist()
    rows = [r for r in table if r.get("node")]
    # Medians over the half of its samples in which each node received most: a mixed copy can
    # end in minutes of tiny files that leave the network idle.
    print("| node | instance | CPUs | rx GB/s | learned rx cap GB/s | CPUs used | num_cpus held "
          "| units | num_cpus per GB/s |")
    print("|---|---|---|---|---|---|---|---|---|")
    for node in sorted({r["node"] for r in rows}):
        mine = sorted((r for r in rows if r["node"] == node and r["running"]),
                      key=lambda r: r.get("use_rx") or 0.0)
        busy = mine[len(mine) // 2:]
        if not busy:
            continue
        rx, cap, used, held, units = (statistics.median(r.get(k) or 0.0 for r in busy) for k in (
            "use_rx", "cap_rx", "use_cpu", "num_cpus", "running"))
        print(f"| {node} | {types.get(node, '?')} | {cpus.get(node, 0):.0f} | {rx / 1e9:.2f} "
              f"| {cap / 1e9:.2f} | {used:.1f} | {held:.1f} | {units:.0f} "
              f"| {held / rx * 1e9 if rx else float('nan'):.1f} |")
    endpoints(table)


def endpoints(table: list[dict[str, Any]]) -> None:
    """Each endpoint's estimate against what running units asked of it, over the run."""
    print("\n| endpoint | t s | estimate | asked of it | units |\n|---|---|---|---|---|")
    for key in sorted({r["endpoint"] for r in table if r.get("endpoint")}):
        mine = sorted((r for r in table if r.get("endpoint") == key), key=lambda r: r["t"])
        for r in mine[::max(1, len(mine) // 12)]:  # about a dozen points across the run
            print(f"| {key} | {r['t']:.0f} | {r['cap']:.4g} | {r.get('used', 0.0):.4g} "
                  f"| {r.get('units', 0)} |")


if __name__ == "__main__":
    main()
