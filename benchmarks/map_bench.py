"""One run of a function over files, for command_bench.py: gzip every file under SRC that
--include selects into OUT, each to its own object named rel + ".gz".

    python benchmarks/map_bench.py rayferry s3://b/data/full s3://b/runs/x --include 'tiny/00*' \
        --state-dir /tmp/state
    python benchmarks/map_bench.py raydata s3://b/data/full s3://b/runs/x --include 'tiny/00*'

rayferry: rayferry.map with the function, shipped to the nodes. raydata: the files listed (as
--include selects them, a * crossing folders), read with read_binary_files, and each compressed
and written by map_batches through pyarrow's S3 filesystem, the way one would write a file per
row with Ray Data. Both list inside the time.
"""

from __future__ import annotations

import argparse
import fnmatch
import gzip
import os
import re
from typing import Any

import boto3
import pyarrow.fs as pafs
import ray
from baselines import stored_bytes

import rayferry


def gzip_it(data: bytes, meta: Any) -> bytes:
    return gzip.compress(data, compresslevel=6, mtime=0)


def objects(src: str, pattern: str) -> dict[str, int]:
    """Every rel path under src that pattern matches, as rayferry's --include matches, and its
    size."""
    bucket, _, prefix = src.removeprefix("s3://").partition("/")
    prefix = prefix.rstrip("/") + "/"
    fixed = re.split(r"[*?\[]", pattern, maxsplit=1)[0]  # the start of every match: list that
    pages = boto3.client("s3").get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix + fixed)
    found = (o for page in pages for o in page.get("Contents", []))
    return {o["Key"][len(prefix):]: o["Size"] for o in found
            if fnmatch.fnmatchcase(o["Key"][len(prefix):], pattern)}


def listed(src: str, pattern: str) -> list[str]:
    return list(objects(src, pattern))


def raydata(src: str, out: str, pattern: str) -> int:
    rels = listed(src, pattern)
    root = src.removeprefix("s3://").rstrip("/") + "/"
    target = out.removeprefix("s3://").rstrip("/")
    region = os.environ.get("AWS_REGION", "us-west-2")

    def write(batch: dict[str, Any]) -> dict[str, Any]:
        # Retried with backoff, as rayferry retries a throttle; and written as given, not
        # gzipped again for its name.
        fs = pafs.S3FileSystem(region=region, retry_strategy=pafs.AwsStandardS3RetryStrategy(
            max_attempts=10))
        for path, data in zip(batch["path"], batch["bytes"], strict=True):
            with fs.open_output_stream(f"{target}/{path.removeprefix(root)}.gz",
                                       compression=None) as f:
                f.write(gzip_it(data, None))
        return {"n": [len(batch["path"])]}

    # The bytes as stored: read_binary_files would gunzip the files named .gz.
    ds = ray.data.read_datasource(stored_bytes(
        [f"{src.rstrip('/')}/{rel}" for rel in rels], include_paths=True))
    return sum(int(n) for n in ds.map_batches(write, batch_size=16).to_pandas()["n"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("method", choices=("rayferry", "raydata"))
    parser.add_argument("src")
    parser.add_argument("out")
    parser.add_argument("--include", required=True)
    parser.add_argument("--state-dir")
    args = parser.parse_args()
    if args.method == "rayferry":
        s = rayferry.map(args.src, args.out, fn=gzip_it, suffix=".gz", include=[args.include],
                         state_dir=args.state_dir)
        raise SystemExit(0 if s["status"] == "complete" else 1)
    ray.init(address="auto")
    print(f"wrote {raydata(args.src, args.out, args.include):,} files")


if __name__ == "__main__":
    main()
