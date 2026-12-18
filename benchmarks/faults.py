"""Copy under injected faults, resume after the driver is killed, then check every byte.

Faults, while rayferry copies SRC to a new folder under DST:
  * at 30 s the raylet on one worker is killed (the node is lost, as with spot reclaim);
  * from 60 s to 150 s another worker drops 10% of packets with 100 ms delay (tc netem);
  * once half the bytes are copied the rayferry driver is killed with SIGKILL.
The same command then runs again and must finish the copy by resuming. The result is compared
with the manifest that gen_dataset.py wrote beside SRC: names, sizes and CRC32C.

Exit code 0: every fault happened and the copy is right. 1: it is not, or an upload was left
open. 2: the copy is right, but a fault did not happen, so this shows nothing. A right copy is
deleted at the end; any other is left for a look. It takes three nodes: the one this script runs
on and the first are never broken.

    python benchmarks/faults.py s3://bucket/data/full s3://bucket/runs/faults \
        --out s3://bucket/results/faults.json
"""

from __future__ import annotations

import argparse
import json
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from typing import Any

import boto3
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
import verify  # beside this script
from baselines import disposable
from ray import cloudpickle
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
from run_bench import made_with, save
from wipe import own_folder, wipe

from rayferry.cluster import alive_nodes

NETEM = "loss 10% delay 100ms"
FAULTS = ("node_lost_at", "network_degraded_at", "driver_killed_at")


def on_node(node_id: str) -> Any:
    return NodeAffinitySchedulingStrategy(node_id, soft=False)


@ray.remote(num_cpus=0, max_retries=0)
def kill_raylet() -> None:
    subprocess.run(["pkill", "-9", "-f", "raylet"], check=False)


@ray.remote(num_cpus=0, max_retries=0)
def degrade(seconds: float) -> str:
    """Returns the fault as the kernel describes it; raises if it was not there."""
    def tc(*args: str) -> str:
        return subprocess.run(["sudo", "tc", "qdisc", *args], capture_output=True, text=True,
                              check=True).stdout

    route = subprocess.run(["ip", "route", "get", "1.1.1.1"], capture_output=True, text=True,
                           check=True).stdout.split()
    dev = route[route.index("dev") + 1]
    tc("add", "dev", dev, "root", "netem", *NETEM.split())
    try:
        shown = tc("show", "dev", dev).strip()
        time.sleep(seconds)
    finally:
        tc("del", "dev", dev, "root")
    if "netem" not in shown:
        raise RuntimeError(f"tc added nothing to {dev}: {shown}")
    return shown


def log(start: float, what: str) -> None:
    print(f"[faults {time.monotonic() - start:6.0f}s] {what}", flush=True)


def inject(victims: list[str], start: float, over: threading.Event,
           events: dict[str, Any]) -> None:
    """Lose one node and degrade another. Only what is seen to have happened is recorded, and
    nothing new starts once the copy is over."""
    try:
        if over.wait(30):
            return
        log(start, f"killing raylet on {victims[0][:8]}")
        killed = time.monotonic() - start
        kill_raylet.options(scheduling_strategy=on_node(victims[0])).remote()
        if over.wait(30):
            return
        log(start, f"degrading network on {victims[1][:8]}")
        degraded = time.monotonic() - start
        ref = degrade.options(scheduling_strategy=on_node(victims[1])).remote(90.0)
        while victims[0] in alive_nodes():  # until Ray has noticed
            if over.wait(1):
                break
        else:
            events["node_lost_at"] = killed
        events["netem"] = ray.get(ref, timeout=600)  # to its end: it must be off for the check
        events["network_degraded_at"] = degraded
        log(start, events["netem"])
    except Exception as exc:
        events["injector_error"] = repr(exc)[:2000]
        log(start, events["injector_error"])


def first_run(cmd: list[str], start: float, total: int, events: dict[str, Any]) -> None:
    """Run rayferry, and kill it once half of total bytes are copied."""
    proc = subprocess.Popen([*cmd, "--json-progress"], stdout=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    for line in proc.stdout:
        p = json.loads(line)
        if p["event"] != "progress":  # the summary: the run ended before half
            continue
        events["first_progress"] = p
        if p["bytes"] >= total / 2:
            log(start, f"killing the driver at {p['bytes'] / 1e9:.0f} GB")
            proc.send_signal(signal.SIGKILL)
            events["driver_killed_at"] = time.monotonic() - start
            break
    events["first_exit"] = proc.wait()


def open_uploads(dst: str) -> int:
    if not dst.startswith("s3://"):
        return 0
    bucket, _, prefix = dst[5:].partition("/")
    pages = boto3.client("s3").get_paginator("list_multipart_uploads")
    return sum(len(p.get("Uploads", []))
               for p in pages.paginate(Bucket=bucket, Prefix=f"{prefix}/"))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("src", help="a set that gen_dataset.py wrote")
    parser.add_argument("dst", help="the copy goes to a new folder here")
    parser.add_argument("--out", required=True, help="where to write the event record (JSON)")
    args = parser.parse_args()
    dst = own_folder(args.src, args.dst)
    ray.init(address="auto")
    cloudpickle.register_pickle_by_value(verify)  # workers cannot import this folder
    if len(victims := disposable()[-2:]) < 2:
        parser.error("needs two nodes to break besides the one this runs on and the first")
    state = f"/tmp/rayferry-faults-{uuid.uuid4().hex}"
    cmd = [sys.executable, "-m", "rayferry.cli", "copy", args.src, dst,
           "--server-side", "never", "--verify", "checksum", "--state-dir", state]
    manifest = args.src.rstrip("/") + ".manifest.parquet"
    fs, path = pafs.FileSystem.from_uri(manifest)
    with fs.open_input_file(path) as f:
        total = sum(pq.read_table(f, columns=["size"])["size"].to_pylist())

    start, over = time.monotonic(), threading.Event()
    events: dict[str, Any] = {"made_with": made_with(), "copy": dst, "state": state}
    injector = threading.Thread(target=inject, args=(victims, start, over, events))
    injector.start()
    try:
        first_run(cmd, start, total, events)
        log(start, "resuming")
        second = subprocess.run(cmd, stdout=subprocess.PIPE, text=True, check=False)
    finally:
        over.set()
        events["seconds"] = time.monotonic() - start
        injector.join()
    events["resume_exit"] = second.returncode
    resumed = json.loads(second.stdout) if second.stdout.strip() else {}
    events["resume_summary"] = resumed
    # What the second run sent that the first had, as far as it had told.
    events["repeated_bytes"] = max(0, events.get("first_progress", {}).get("bytes", 0)
                                   + resumed.get("bytes", 0) - total)
    events["open_uploads_after"] = open_uploads(dst)
    log(start, "checking every byte")
    expected, have, wrong = verify.check(manifest, dst)
    events |= {"files_expected": expected, "files": have,
               "wrong": {what: len(keys) for what, keys in wrong.items()},
               "examples": {what: keys[:5] for what, keys in wrong.items() if keys},
               "did_not_happen": [fault for fault in FAULTS if fault not in events]}
    right = not (second.returncode or events["open_uploads_after"] or any(wrong.values()))
    print(json.dumps(events, indent=1, default=str))
    save(args.out, events)
    if not right:
        log(start, f"the copy is left at {dst}, and the run's state at {state}")
        return 1
    wipe(dst)
    shutil.rmtree(state, ignore_errors=True)
    return 2 if events["did_not_happen"] else 0


if __name__ == "__main__":
    sys.exit(main())
