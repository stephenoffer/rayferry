"""Size up candidate source datasets: objects, bytes, size spread and bucket region.

Lists each prefix with boto3 (anonymously for s3://anonymous@bucket/...), for at most
--seconds per prefix, and prints how its files fall into rayferry's size classes.

    python benchmarks/survey.py s3://ray-benchmark-data/tpch/parquet/sf1000/ ...
"""

from __future__ import annotations

import argparse
import statistics
import time
from bisect import bisect_right

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

LIMITS = [64 << 10, 1 << 20, 16 << 20, 256 << 20]  # rayferry's size classes
NAMES = ["<64K", "<1M", "<16M", "<256M", ">=256M"]


def region_of(bucket: str) -> str:
    """The bucket's region; S3 names it in a header even when it refuses the request."""
    try:
        meta = boto3.client("s3").head_bucket(Bucket=bucket)["ResponseMetadata"]
    except ClientError as exc:
        meta = exc.response.get("ResponseMetadata", {})
    return meta.get("HTTPHeaders", {}).get("x-amz-bucket-region", "")


def survey(uri: str, seconds: float) -> None:
    anonymous = uri.startswith("s3://anonymous@")
    bucket, _, prefix = uri.removeprefix("s3://").removeprefix("anonymous@").partition("/")
    region = region_of(bucket)
    config = Config(signature_version=UNSIGNED) if anonymous else None
    s3 = boto3.client("s3", region_name=region or None, config=config)
    sizes: list[int] = []
    started, complete = time.monotonic(), True
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            sizes += [obj["Size"] for obj in page.get("Contents", [])]
            if time.monotonic() - started > seconds:
                complete = False
                break
    except ClientError as exc:
        print(f"{uri}\n  region {region or '?'}: {exc.response['Error']['Code']}\n", flush=True)
        return
    if not sizes:
        print(f"{uri}\n  region {region or '?'}: empty\n", flush=True)
        return
    q = statistics.quantiles(sizes, n=10) if len(sizes) > 1 else [sizes[0]] * 9
    count, total = [0] * len(NAMES), [0] * len(NAMES)
    for size in sizes:
        i = bisect_right(LIMITS, size)
        count[i], total[i] = count[i] + 1, total[i] + size
    print(f"{uri}\n  region {region or '?'}, {'all' if complete else 'first'} {len(sizes):,} "
          f"objects, {sum(sizes) / 1e9:,.1f} GB, size p10 {q[0] / 1e6:.2f} MB, p50 "
          f"{q[4] / 1e6:.2f} MB, p90 {q[8] / 1e6:.2f} MB, max {max(sizes) / 1e9:.2f} GB")
    print("  " + ", ".join(f"{name} {n:,} files {b / 1e9:,.1f} GB"
                           for name, n, b in zip(NAMES, count, total, strict=True)) + "\n",
          flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("uris", nargs="+")
    parser.add_argument("--seconds", type=float, default=240.0, help="listing time per prefix")
    args = parser.parse_args()
    for uri in args.uris:
        survey(uri, args.seconds)


if __name__ == "__main__":
    main()
