"""Race deleting: rayferry delete against s5cmd rm and rclone delete, each on its own copy.

    python benchmarks/delete_bench.py s3://bucket/data/full s3://bucket/runs/del \
        --include 'tiny/00*' --repeats 2 --methods rayferry,s5cmd,rclone --out results.json

Before each run, rayferry copies what --include selects of SRC to a new folder under DST (inside
S3, untimed). The method then deletes that folder, timed, and the run counts what is left: a
tool that gives up on throttled requests leaves objects behind.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any

import baselines
import pyarrow.fs as pafs
import ray
from run_bench import made_with, save
from wipe import own_folder, wipe


def count(uri: str) -> int:
    fs, root = pafs.FileSystem.from_uri(uri)
    return sum(1 for f in fs.get_file_info(pafs.FileSelector(root, recursive=True,
                                                             allow_not_found=True))
               if f.type == pafs.FileType.File)


def rayferry(uri: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "delete", uri, "-q",
            "--state-dir", f"/tmp/rayferry-delete-{uuid.uuid4().hex}"]


def s5cmd(uri: str) -> list[str]:
    return [baselines.tool("s5cmd"), "--numworkers", "256", "rm", uri.rstrip("/") + "/*"]


def rclone(uri: str) -> list[str]:
    return [baselines.tool("rclone"), "delete", baselines._rclone_target(uri), "--fast-list",
            *baselines.RCLONE]


METHODS = {"rayferry": rayferry, "s5cmd": s5cmd, "rclone": rclone}


def run(method: str, src: str, dst: str, include: str) -> dict[str, Any]:
    folder = own_folder(src, dst)
    setup = subprocess.run([sys.executable, "-m", "rayferry.cli", "copy", src, folder, "-q",
                            "--include", include], capture_output=True, text=True)
    if setup.returncode:
        raise RuntimeError(f"could not make the copy to delete: {setup.stderr[-2000:]}")
    made = count(folder)
    env = {**os.environ, "RCLONE_S3_PROVIDER": "AWS", "RCLONE_S3_ENV_AUTH": "true",
           "RCLONE_S3_REGION": os.environ.get("AWS_REGION", "us-east-1")}
    begun = time.monotonic()
    code = baselines.run_command(METHODS[method](folder), env)
    seconds = time.monotonic() - begun
    left = count(folder)
    if left:
        wipe(folder)
    return {"method": method, "exit": code, "seconds": round(seconds, 1), "objects": made,
            "left": left, "per_s": round((made - left) / seconds) if seconds else None}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst", help="each copy to delete goes to a new folder here")
    parser.add_argument("--include", required=True, help="what of SRC to copy, then delete")
    parser.add_argument("--methods", default=",".join(METHODS))
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=1800.0)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    methods = args.methods.split(",")
    if unknown := set(methods) - METHODS.keys():
        parser.error(f"unknown methods: {', '.join(sorted(unknown))}")
    ray.init(address="auto")
    baselines.TIMEOUT = args.timeout
    baselines.install(methods)
    rows = []
    for rep in range(args.repeats):  # each method first in turn
        for method in methods[rep % len(methods):] + methods[:rep % len(methods)]:
            row = {**run(method, args.src, args.dst, args.include), "repeat": rep}
            print(json.dumps(row), flush=True)
            rows.append(row)
    save(args.out, {"src": args.src, "include": args.include, "runs": rows,
                    "made_with": made_with(["full"])})
    print("| method | runs | seconds (median, range) | objects a second | left |")
    print("|---|---|---|---|---|")
    for method in methods:
        mine = [r for r in rows if r["method"] == method]
        secs = sorted(r["seconds"] for r in mine)
        print(f"| {method} | {len(mine)} | {secs[len(secs) // 2]:.0f} ({secs[0]:.0f}-"
              f"{secs[-1]:.0f}) | {sorted(r['per_s'] or 0 for r in mine)[len(mine) // 2]:,} | "
              f"{max(r['left'] for r in mine):,} |")


if __name__ == "__main__":
    main()
