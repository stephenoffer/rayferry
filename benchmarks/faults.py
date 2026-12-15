"""Copy under injected faults, resume after the driver is killed, then check the result.

Faults, while rayferry copies SRC to DST:
  * at 30 s the raylet on one worker is killed (the node is lost, as with spot reclaim);
  * from 60 s to 150 s another worker drops 10% of packets with 100 ms delay (tc netem);
  * once half the bytes are copied the rayferry driver is killed with SIGKILL.
The same command then runs again and must finish the copy by resuming.

    python benchmarks/faults.py s3://bucket/data/full s3://bucket/runs/faults
"""

from __future__ import annotations

import argparse
import json
import signal
import subprocess
import sys
import threading
import time
from typing import Any

import boto3
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry.cluster import alive_nodes

NETEM = "loss 10% delay 100ms"


def on_node(node_id: str) -> Any:
    return NodeAffinitySchedulingStrategy(node_id, soft=False)


@ray.remote(num_cpus=0, max_retries=0)
def kill_raylet() -> None:
    subprocess.run(["pkill", "-9", "-f", "raylet"], check=False)


@ray.remote(num_cpus=0, max_retries=0)
def degrade(seconds: float) -> str:
    route = subprocess.run(["ip", "route", "get", "1.1.1.1"], capture_output=True, text=True,
                           check=True).stdout.split()
    dev = route[route.index("dev") + 1]
    add = subprocess.run(["sudo", "tc", "qdisc", "add", "dev", dev, "root", "netem",
                          *NETEM.split()], capture_output=True, text=True, check=False)
    if add.returncode:
        return f"tc failed on {dev}: {add.stderr.strip()}"
    time.sleep(seconds)
    subprocess.run(["sudo", "tc", "qdisc", "del", "dev", dev, "root"], check=False)
    return f"netem {NETEM} on {dev} for {seconds:.0f}s"


def log(start: float, what: str) -> None:
    print(f"[faults {time.monotonic() - start:6.0f}s] {what}", flush=True)


def first_run(cmd: list[str], start: float, total: int) -> dict[str, Any]:
    """Run rayferry with faults injected; kill it once half of total bytes are copied."""
    proc = subprocess.Popen([*cmd, "--json-progress"], stdout=subprocess.PIPE, text=True)
    workers = list(alive_nodes())
    events: dict[str, Any] = {}

    def inject() -> None:
        time.sleep(30)
        if len(workers) >= 2:
            log(start, f"killing raylet on {workers[0][:8]}")
            kill_raylet.options(scheduling_strategy=on_node(workers[0])).remote()
            events["raylet_killed_at"] = time.monotonic() - start
        time.sleep(30)
        log(start, f"degrading network on {workers[-1][:8]}")
        events["netem_at"] = time.monotonic() - start
        events["netem"] = ray.get(degrade.options(
            scheduling_strategy=on_node(workers[-1])).remote(90.0))
        log(start, events["netem"])

    threading.Thread(target=inject, daemon=True).start()
    assert proc.stdout is not None
    last: dict[str, Any] = {}
    for line in proc.stdout:
        try:
            p = json.loads(line)
        except ValueError:  # the indented final summary: the run ended before half
            continue
        last = p
        if p["bytes"] >= total / 2:
            log(start, f"killing the driver at {p['bytes'] / 1e9:.0f} GB")
            proc.send_signal(signal.SIGKILL)
            events["driver_killed_at"] = time.monotonic() - start
            events["driver_killed_bytes"] = p["bytes"]
            break
    proc.wait()
    events["first_progress"] = last
    return events


def open_uploads(dst: str) -> int:
    if not dst.startswith("s3://"):
        return 0
    bucket, _, prefix = dst[5:].partition("/")
    pages = boto3.client("s3").get_paginator("list_multipart_uploads")
    return sum(len(p.get("Uploads", [])) for p in pages.paginate(Bucket=bucket, Prefix=prefix))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--out", required=True, help="where to write the event record (JSON)")
    args = parser.parse_args()
    ray.init(address="auto")
    state = "/tmp/rayferry-faults-state"
    cmd = [sys.executable, "-m", "rayferry.cli", "copy", args.src, args.dst,
           "--server-side", "never", "--verify", "checksum", "--state-dir", state]
    fs, path = pafs.FileSystem.from_uri(args.src.rstrip("/") + ".manifest.parquet")
    with fs.open_input_file(path) as f:
        total = sum(pq.read_table(f, columns=["size"])["size"].to_pylist())
    start = time.monotonic()
    events = first_run(cmd, start, total)
    log(start, "resuming")
    second = subprocess.run(cmd, stdout=subprocess.PIPE, text=True, check=False)
    events["resume_summary"] = json.loads(second.stdout) if second.stdout.strip() else None
    events["resume_exit"] = second.returncode
    events["open_uploads_after"] = open_uploads(args.dst)
    events["seconds"] = time.monotonic() - start
    print(json.dumps(events, indent=1, default=str))
    fs, path = pafs.FileSystem.from_uri(args.out)
    with fs.open_output_stream(path) as out:
        out.write(json.dumps(events, indent=1, default=str).encode())
    return 0 if second.returncode == 0 and events["open_uploads_after"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
