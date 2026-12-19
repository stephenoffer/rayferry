"""Race rayferry's bulk commands against the usual tools, inside S3.

    python benchmarks/command_bench.py delete s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'tiny/00*' --repeats 2 --methods rayferry,s5cmd,rclone --out results.json
    python benchmarks/command_bench.py check s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'large/0000/00*' --methods rayferry,rclone --out results.json

delete: before each run, rayferry copies what --include selects of SRC to a new folder under
DST (inside S3, untimed). The method then deletes that folder, timed, and the run counts what is
left: a tool that gives up on throttled requests leaves objects behind.

check: rayferry copies what --include selects to a folder, and that folder to another, once
(untimed). Each run then reads both folders whole and compares every file's bytes: rayferry
check --checksum against rclone check --download. Both should find them alike (exit 0).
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
from ray import cloudpickle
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


def rayferry_check(a: str, b: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "check", a, b, "--checksum", "-q",
            "--state-dir", f"/tmp/rayferry-check-{uuid.uuid4().hex}"]


def rclone_check(a: str, b: str) -> list[str]:
    return [baselines.tool("rclone"), "check", baselines._rclone_target(a),
            baselines._rclone_target(b), "--download", *baselines.RCLONE]


METHODS = {"delete": {"rayferry": rayferry, "s5cmd": s5cmd, "rclone": rclone},
           "check": {"rayferry": rayferry_check, "rclone": rclone_check}}
ENV = {**os.environ, "RCLONE_S3_PROVIDER": "AWS", "RCLONE_S3_ENV_AUTH": "true",
       "RCLONE_S3_REGION": os.environ.get("AWS_REGION", "us-east-1")}


def copy(src: str, dst: str, *args: str) -> str:
    """A new folder under dst with what rayferry copies of src there, untimed."""
    folder = own_folder(src, dst)
    done = subprocess.run([sys.executable, "-m", "rayferry.cli", "copy", src, folder, "-q", *args],
                          capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"could not make the copy: {done.stderr[-2000:]}")
    return folder


def timed(cmd: list[str]) -> tuple[int, float]:
    begun = time.monotonic()
    return baselines.run_command(cmd, ENV), round(time.monotonic() - begun, 1)


def deleted(method: str, src: str, dst: str, include: str) -> dict[str, Any]:
    folder = copy(src, dst, "--include", include)
    made = count(folder)
    code, seconds = timed(METHODS["delete"][method](folder))
    left = count(folder)
    if left:
        wipe(folder)
    return {"method": method, "exit": code, "seconds": seconds, "objects": made,
            "left": left, "per_s": round((made - left) / seconds) if seconds else None}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=METHODS)
    parser.add_argument("src")
    parser.add_argument("dst", help="each copy goes to a new folder here")
    parser.add_argument("--include", required=True, help="what of SRC to copy, then race on")
    parser.add_argument("--methods", default="rayferry,rclone")
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=1800.0)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    methods, known = args.methods.split(","), METHODS[args.command]
    if unknown := set(methods) - known.keys():
        parser.error(f"unknown methods: {', '.join(sorted(unknown))}")
    ray.init(address="auto")
    cloudpickle.register_pickle_by_value(baselines)  # workers cannot import it from here
    baselines.TIMEOUT = args.timeout
    baselines.install(methods)
    pair, made = None, 0
    if args.command == "check":
        first = copy(args.src, args.dst, "--include", args.include)
        pair = (first, copy(first, args.dst))
        made = count(first)
    rows = []
    try:
        for rep in range(args.repeats):  # each method first in turn
            for method in methods[rep % len(methods):] + methods[:rep % len(methods)]:
                if pair:
                    code, seconds = timed(known[method](*pair))
                    row = {"method": method, "exit": code, "seconds": seconds, "objects": made,
                           "left": 0, "per_s": round(made / seconds) if seconds else None}
                else:
                    row = deleted(method, args.src, args.dst, args.include)
                print(json.dumps({**row, "repeat": rep}), flush=True)
                rows.append({**row, "repeat": rep})
    finally:
        for folder in pair or ():
            wipe(folder)
    save(args.out, {"command": args.command, "src": args.src, "include": args.include,
                    "runs": rows, "made_with": made_with(["full"])})
    print("| method | runs | seconds (median, range) | objects a second | left | exit |")
    print("|---|---|---|---|---|---|")
    for method in methods:
        mine = [r for r in rows if r["method"] == method]
        secs = sorted(r["seconds"] for r in mine)
        print(f"| {method} | {len(mine)} | {secs[len(secs) // 2]:.0f} ({secs[0]:.0f}-"
              f"{secs[-1]:.0f}) | {sorted(r['per_s'] or 0 for r in mine)[len(mine) // 2]:,} | "
              f"{max(r['left'] for r in mine):,} | {max(r['exit'] for r in mine)} |")


if __name__ == "__main__":
    main()
