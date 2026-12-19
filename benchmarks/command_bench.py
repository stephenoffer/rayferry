"""Race rayferry's bulk commands against the usual tools, inside S3.

    python benchmarks/command_bench.py delete s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'tiny/00*' --repeats 2 --methods rayferry,s5cmd,rclone --out results.json
    python benchmarks/command_bench.py check s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'large/0000/0000*' --methods rayferry,rclone --out results.json
    python benchmarks/command_bench.py rewrite s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'tiny/00*' --methods rayferry,rclone --out results.json
    python benchmarks/command_bench.py map s3://bucket/data/full s3://bucket/runs/cmd \
        --include 'tiny/00*' --methods rayferry,raydata --out results.json

delete: before each run, rayferry copies what --include selects of SRC to a new folder under
DST (inside S3, untimed). The method then deletes that folder, timed, and the run counts what is
left: a tool that gives up on throttled requests leaves objects behind.

check: rayferry copies what --include selects to a folder, and that folder to another, once
(untimed). Each run then reads both folders whole and compares every file's bytes: rayferry
check --checksum against rclone check --download. Both should find them alike (exit 0).

hash: one such copy, read whole by each run for the SHA-256 of every file: rayferry hash --algo
sha256 against rclone hashsum sha256 --download.

rewrite: a fresh copy before each run, as for delete. The method moves every object of that
folder to the STANDARD_IA storage class with a copy onto itself: rayferry rewrite --set
storage_class=STANDARD_IA against rclone settier. The run counts the objects still in another
class. Each run's objects cost a month of STANDARD_IA storage, at least 128 KiB each.

map: each run gzips every file --include selects of SRC into a new folder under DST, each to an
object of its own (benchmarks/map_bench.py): rayferry map with the function, against Ray Data's
read_binary_files and a map_batches that writes. The run counts the files left without one.

convert: each run converts every file --include selects of SRC into a new folder under DST
(benchmarks/convert_bench.py), --to parquet (JSON Lines) or webp (JPEG): rayferry convert against
Ray Data. To Parquet the run counts the rows written, from the files' footers, and a run that
wrote fewer than the most any run wrote has the difference left; to WebP, the images without an
output are left.

    python benchmarks/command_bench.py convert s3://in/jsonl s3://bucket/runs/cmd \
        --include '0000*' --to parquet --methods rayferry,raydata --out results.json
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any

import baselines
import boto3
import pyarrow.dataset as pads
import pyarrow.fs as pafs
import ray
from map_bench import objects
from ray import cloudpickle
from run_bench import made_with, save
from wipe import own_folder, wipe


def count(uri: str) -> int:
    fs, root = pafs.FileSystem.from_uri(uri)
    return sum(1 for f in fs.get_file_info(pafs.FileSelector(root, recursive=True,
                                                             allow_not_found=True))
               if f.type == pafs.FileType.File)


EXTRA: list[str] = []  # more arguments for rayferry, from --rayferry-args


def rayferry(uri: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "delete", uri, "-q",
            "--state-dir", f"/tmp/rayferry-delete-{uuid.uuid4().hex}", *EXTRA]


def s5cmd(uri: str) -> list[str]:
    return [baselines.tool("s5cmd"), "--numworkers", "256", "rm", uri.rstrip("/") + "/*"]


def rclone(uri: str) -> list[str]:
    return [baselines.tool("rclone"), "delete", baselines._rclone_target(uri), "--fast-list",
            *baselines.RCLONE]


def rayferry_check(a: str, b: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "check", a, b, "--checksum", "-q",
            "--state-dir", f"/tmp/rayferry-check-{uuid.uuid4().hex}", *EXTRA]


def rclone_check(a: str, b: str) -> list[str]:
    return [baselines.tool("rclone"), "check", baselines._rclone_target(a),
            baselines._rclone_target(b), "--download", *baselines.RCLONE]


def rayferry_hash(uri: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "hash", uri, "--algo", "sha256", "-q",
            "--state-dir", f"/tmp/rayferry-hash-{uuid.uuid4().hex}", *EXTRA]


def rclone_hashsum(uri: str) -> list[str]:
    return [baselines.tool("rclone"), "hashsum", "sha256", baselines._rclone_target(uri),
            "--download", *baselines.RCLONE]


CLASS = "STANDARD_IA"


def rayferry_rewrite(uri: str) -> list[str]:
    return [sys.executable, "-m", "rayferry.cli", "rewrite", uri, "--set",
            f"storage_class={CLASS}", "-q", "--state-dir",
            f"/tmp/rayferry-rewrite-{uuid.uuid4().hex}", *EXTRA]


def rclone_settier(uri: str) -> list[str]:
    return [baselines.tool("rclone"), "settier", CLASS, baselines._rclone_target(uri),
            *baselines.RCLONE]


def not_rewritten(uri: str) -> int:
    """Objects under uri in a storage class other than CLASS."""
    bucket, _, prefix = uri.removeprefix("s3://").partition("/")
    pages = boto3.client("s3").get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix.rstrip("/") + "/")
    return sum(o.get("StorageClass", "STANDARD") != CLASS
               for page in pages for o in page.get("Contents", []))


MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "map_bench.py")
CONVERT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "convert_bench.py")
GROUPS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pack_bench.py")
TO = ["parquet"]  # what convert makes, from --to


def rayferry_map(src: str, out: str, include: str) -> list[str]:
    return [sys.executable, MAP, "rayferry", src, out, "--include", include, "--state-dir",
            f"/tmp/rayferry-map-{uuid.uuid4().hex}"]


def raydata_map(src: str, out: str, include: str) -> list[str]:
    return [sys.executable, MAP, "raydata", src, out, "--include", include]


def rayferry_convert(src: str, out: str, include: str) -> list[str]:
    return [sys.executable, CONVERT, "rayferry", TO[0], src, out, "--include", include,
            "--state-dir", f"/tmp/rayferry-convert-{uuid.uuid4().hex}"]


def raydata_convert(src: str, out: str, include: str) -> list[str]:
    return [sys.executable, CONVERT, "raydata", TO[0], src, out, "--include", include]


def grouped(method: str, what: str) -> Any:
    def cmd(src: str, out: str, include: str) -> list[str]:
        extra = ["--state-dir", f"/tmp/rayferry-{what}-{uuid.uuid4().hex}"] if (
            method == "rayferry") else []
        return [sys.executable, GROUPS, method, what, src, out, "--include", include, *extra]
    return cmd


def bytes_in(uri: str) -> int:
    fs, root = pafs.FileSystem.from_uri(uri)
    return sum(f.size or 0 for f in fs.get_file_info(pafs.FileSelector(
        root, recursive=True, allow_not_found=True)) if f.type == pafs.FileType.File)


def rows_in(uri: str) -> int:
    """The rows of every Parquet file under uri, from their footers."""
    fs, root = pafs.FileSystem.from_uri(uri)
    try:
        return pads.dataset(root, filesystem=fs, format="parquet").count_rows()
    except FileNotFoundError:  # a run that failed before writing any
        return 0


METHODS = {"delete": {"rayferry": rayferry, "s5cmd": s5cmd, "rclone": rclone},
           "check": {"rayferry": rayferry_check, "rclone": rclone_check},
           "hash": {"rayferry": rayferry_hash, "rclone": rclone_hashsum},
           "rewrite": {"rayferry": rayferry_rewrite, "rclone": rclone_settier},
           "map": {"rayferry": rayferry_map, "raydata": raydata_map},
           "convert": {"rayferry": rayferry_convert, "raydata": raydata_convert},
           "pack": {m: grouped(m, "pack") for m in ("rayferry", "raydata")},
           "compact": {m: grouped(m, "compact") for m in ("rayferry", "raydata")}}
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


def timed(cmd: list[str]) -> tuple[int, float, dict[str, Any]]:
    """Run cmd: its exit code, seconds and, for rayferry, what its summary says of the time."""
    begun = time.monotonic()
    code, seconds = baselines.run_command(cmd, ENV), round(time.monotonic() - begun, 1)
    summary: dict[str, Any] = {}
    if "--state-dir" in cmd:
        with contextlib.suppress(OSError):
            with open(os.path.join(cmd[cmd.index("--state-dir") + 1], "summary.json")) as f:
                s = json.load(f)
            summary = {k: s.get(k) for k in ("status", "seconds", "phases", "units",
                                              "first_problems")}
    return code, seconds, summary


def fresh(command: str, method: str, src: str, dst: str, include: str) -> dict[str, Any]:
    """A delete or a rewrite of a new copy: left is what the method did not do."""
    folder = copy(src, dst, "--include", include)
    made = count(folder)
    code, seconds, summary = timed(METHODS[command][method](folder))
    left = count(folder) if command == "delete" else not_rewritten(folder)
    if command == "rewrite" or left:
        wipe(folder)
    return {"method": method, "exit": code, "seconds": seconds, "objects": made,
            "left": left, "per_s": round((made - left) / seconds) if seconds else None,
            "summary": summary}


def mapped(command: str, method: str, src: str, dst: str, include: str, made: int,
           size: int) -> dict[str, Any]:
    """A function or conversion over what include selects, into a new folder: left is what has
    no output; to Parquet, the rows written instead."""
    out = own_folder(src, dst)
    tables = command == "compact" or (command == "convert" and TO[0] == "parquet")
    try:
        code, seconds, summary = timed(METHODS[command][method](src, out, include))
        outputs, wrote = count(out), bytes_in(out)
        got = rows_in(out) if tables else outputs
    finally:
        wipe(out)
    if tables:
        left = 0  # rows short of the most any run wrote, once all have run
    elif command == "pack":  # shards hold all their files' bytes: fewer is some lost
        left = 0 if wrote >= size else made
    else:
        left = made - got
    return {"method": method, "exit": code, "seconds": seconds, "objects": made, "left": left,
            "rows": got if tables else None, "outputs": outputs, "bytes_out": wrote,
            "per_s": round((made - left) / seconds) if seconds else None,
            "gb_per_s": round(size / seconds / 1e9, 2) if seconds else None, "summary": summary}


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
    parser.add_argument("--rayferry-args", default="", help="more arguments for rayferry: -v")
    parser.add_argument("--to", choices=("parquet", "webp"), default="parquet",
                        help="convert: what to make")
    args = parser.parse_args()
    EXTRA[:] = args.rayferry_args.split()
    TO[0] = args.to
    methods, known = args.methods.split(","), METHODS[args.command]
    if unknown := set(methods) - known.keys():
        parser.error(f"unknown methods: {', '.join(sorted(unknown))}")
    ray.init(address="auto")
    cloudpickle.register_pickle_by_value(baselines)  # workers cannot import it from here
    baselines.TIMEOUT = args.timeout
    baselines.install(methods)
    pair, made, size = None, 0, 0
    if args.command in ("check", "hash"):
        first = copy(args.src, args.dst, "--include", args.include)
        pair = (first, copy(first, args.dst)) if args.command == "check" else (first,)
        made = count(first)
    elif args.command in ("map", "convert", "pack", "compact"):
        sizes = objects(args.src, args.include)
        made, size = len(sizes), sum(sizes.values())
    rows = []
    try:
        for rep in range(args.repeats):  # each method first in turn
            for method in methods[rep % len(methods):] + methods[:rep % len(methods)]:
                if pair:
                    code, seconds, summary = timed(known[method](*pair))
                    row = {"method": method, "exit": code, "seconds": seconds, "objects": made,
                           "left": 0, "per_s": round(made / seconds) if seconds else None,
                           "summary": summary}
                elif args.command in ("map", "convert", "pack", "compact"):
                    row = mapped(args.command, method, args.src, args.dst, args.include, made,
                                 size)
                else:
                    row = fresh(args.command, method, args.src, args.dst, args.include)
                print(json.dumps({**row, "repeat": rep}), flush=True)
                rows.append({**row, "repeat": rep})
    finally:
        for folder in pair or ():
            wipe(folder)
    if most := max((r.get("rows") or 0 for r in rows), default=0):
        for r in rows:  # to Parquet: the rows a run wrote short of the most any run wrote
            r["left"] = most - (r["rows"] or 0)
    save(args.out, {"command": args.command, "src": args.src, "include": args.include,
                    "to": args.to if args.command == "convert" else None, "bytes": size,
                    "runs": rows, "made_with": made_with(["full"])})
    print("| method | runs | seconds (median, range) | objects a second | GB a second | left "
          "| exit |")
    print("|---|---|---|---|---|---|---|")
    for method in methods:
        mine = [r for r in rows if r["method"] == method]
        secs = sorted(r["seconds"] for r in mine)
        gbs = sorted(r.get("gb_per_s") or 0 for r in mine)[len(mine) // 2]
        print(f"| {method} | {len(mine)} | {secs[len(secs) // 2]:.0f} ({secs[0]:.0f}-"
              f"{secs[-1]:.0f}) | {sorted(r['per_s'] or 0 for r in mine)[len(mine) // 2]:,} | "
              f"{gbs} | {max(r['left'] for r in mine):,} | {max(r['exit'] for r in mine)} |")


if __name__ == "__main__":
    main()
