"""One run of a conversion, for command_bench.py: every file under SRC that --include selects,
converted into OUT.

    python benchmarks/convert_bench.py rayferry parquet s3://b/jsonl s3://b/runs/x \
        --include '0000*' --state-dir /tmp/state
    python benchmarks/convert_bench.py raydata webp s3://ray-example-data/imagenet/test \
        s3://b/runs/x --include '*'

parquet: JSON Lines to Parquet, with each tool's default compression (snappy). rayferry convert
--to parquet, which converts a file over 256 MiB in parts side by side, against Ray Data's
read_json then write_parquet, the way one converts tables with it.

webp: JPEG to WebP at quality 80, at most 512 pixels a side. rayferry convert --to webp against
Ray Data's read_binary_files and a map_batches that converts each image with the same function
and writes it to an object of its own (read_images decodes to arrays, and writes no image files).
Both list inside the time.
"""

from __future__ import annotations

import argparse
import os
from typing import Any

import pyarrow.fs as pafs
import ray
from map_bench import listed

import rayferry
from rayferry.formats import convert
from rayferry.maps import out_name
from rayferry.meta import FileMeta

IMAGE = {"max_side": "512", "level": "80"}


def raydata_parquet(src: str, out: str, pattern: str) -> None:
    ds = ray.data.read_json([f"{src.rstrip('/')}/{rel}" for rel in listed(src, pattern)])
    ds.write_parquet(out)


def raydata_webp(src: str, out: str, pattern: str) -> int:
    rels = listed(src, pattern)
    root = src.removeprefix("s3://").rstrip("/") + "/"
    target = out.removeprefix("s3://").rstrip("/")
    region = os.environ.get("AWS_REGION", "us-west-2")

    def write(batch: dict[str, Any]) -> dict[str, Any]:
        # Retried with backoff, as rayferry retries a throttle: S3 slows down 100,000 new keys.
        fs = pafs.S3FileSystem(region=region, retry_strategy=pafs.AwsStandardS3RetryStrategy(
            max_attempts=10))
        for path, data in zip(batch["path"], batch["bytes"], strict=True):
            rel = path.removeprefix(root)
            with fs.open_output_stream(f"{target}/{out_name(rel, '.webp', 'ext')}") as f:
                f.write(convert(data, FileMeta(rel, len(data)), "webp", **IMAGE))
        return {"n": [len(batch["path"])]}

    ds = ray.data.read_binary_files([f"{src.rstrip('/')}/{rel}" for rel in rels],
                                    include_paths=True)
    return sum(int(n) for n in ds.map_batches(write, batch_size=16).to_pandas()["n"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("method", choices=("rayferry", "raydata"))
    parser.add_argument("to", choices=("parquet", "webp"))
    parser.add_argument("src")
    parser.add_argument("out")
    parser.add_argument("--include", required=True)
    parser.add_argument("--state-dir")
    args = parser.parse_args()
    if args.method == "rayferry":
        kw: dict[str, Any] = {"max_side": 512, "level": 80} if args.to == "webp" else {}
        s = rayferry.convert(args.src, args.out, to=args.to, include=[args.include],
                             state_dir=args.state_dir, **kw)
        raise SystemExit(0 if s["status"] == "complete" else 1)
    ray.init(address="auto")
    if args.to == "parquet":
        raydata_parquet(args.src, args.out, args.include)
    else:
        print(f"wrote {raydata_webp(args.src, args.out, args.include):,} files")


if __name__ == "__main__":
    main()
