"""Delete everything under a URI, such as a benchmark copy of a million objects.

    python benchmarks/wipe.py s3://bucket/prefix
"""

from __future__ import annotations

import shutil
import sys
from concurrent.futures import ThreadPoolExecutor

import boto3
import pyarrow.fs as pafs
from botocore.config import Config

PASSES = 5  # a DeleteObjects call can succeed while failing some of its keys


def wipe(uri: str) -> None:
    if uri.startswith("s3://"):  # pyarrow gives up when S3 throttles deletes
        bucket, _, prefix = uri.removeprefix("s3://").partition("/")
        _wipe_s3(bucket, prefix)
        return
    fs, path = pafs.FileSystem.from_uri(uri)
    if isinstance(fs, pafs.LocalFileSystem):
        shutil.rmtree(path, ignore_errors=True)
    else:
        fs.delete_dir_contents(path, missing_dir_ok=True)


def _wipe_s3(bucket: str, prefix: str) -> None:
    if not prefix.strip("/"):
        raise ValueError(f"s3://{bucket}: refusing to delete a whole bucket")
    # Adaptive retries slow down when S3 throttles, instead of giving up.
    s3 = boto3.client("s3", config=Config(retries={"mode": "adaptive", "max_attempts": 20},
                                          max_pool_connections=8))
    prefix = prefix.strip("/") + "/"  # never a sibling that shares the name's start
    for _ in range(PASSES):
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        with ThreadPoolExecutor(8) as pool:
            batches = [pool.submit(s3.delete_objects, Bucket=bucket, Delete={
                "Objects": [{"Key": o["Key"]} for o in page["Contents"]], "Quiet": True})
                for page in pages if page.get("Contents")]
            for batch in batches:
                batch.result()
        if not batches:
            return
    raise RuntimeError(f"s3://{bucket}/{prefix}: objects left after {PASSES} passes")


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        wipe(arg)
