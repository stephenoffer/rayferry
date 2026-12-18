"""Delete everything under a URI, such as a benchmark copy of a million objects, with the parts
of uploads that a tool stopped halfway left open: S3 bills for them but does not list them.

    python benchmarks/wipe.py s3://bucket/prefix
"""

from __future__ import annotations

import contextlib
import os
import shutil
import sys
import uuid
from collections.abc import Container
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import boto3
import pyarrow.fs as pafs
from botocore.config import Config
from botocore.exceptions import ClientError

PASSES = 5  # a DeleteObjects call can succeed while failing some of its keys


def own_folder(src: str, dst: str) -> str:
    """A new folder under dst for one script to fill and wipe, so it can delete nothing else."""
    if f"{dst.rstrip('/')}/".startswith(f"{src.rstrip('/')}/"):
        raise ValueError(f"{dst} is inside the source, so the copies would be copied too")
    return f"{dst.rstrip('/')}/run-{uuid.uuid4().hex[:12]}"


def wipe(uri: str) -> None:
    if uri.startswith("s3://"):  # pyarrow gives up when S3 throttles deletes
        bucket, _, prefix = uri.removeprefix("s3://").partition("/")
        _wipe_s3(bucket, prefix)
        return
    if uri.startswith("gs://"):  # pyarrow deletes one object at a time: minutes per 10,000
        bucket, _, prefix = uri.removeprefix("gs://").partition("/")
        _wipe_gcs(bucket, prefix)
        return
    fs, path = pafs.FileSystem.from_uri(uri)
    if not path.strip("/"):
        raise ValueError(f"{uri}: refusing to delete all of it")
    if isinstance(fs, pafs.LocalFileSystem):
        if os.path.exists(path):
            shutil.rmtree(path)  # an error stops the benchmark: the next copy would find files
    else:
        fs.delete_dir_contents(path, missing_dir_ok=True)


def _wipe_s3(bucket: str, prefix: str) -> None:
    if not prefix.strip("/"):
        raise ValueError(f"s3://{bucket}: refusing to delete a whole bucket")
    # Adaptive retries slow down when S3 throttles, instead of giving up.
    s3 = boto3.client("s3", config=Config(retries={"mode": "adaptive", "max_attempts": 20},
                                          max_pool_connections=32))
    prefix = prefix.strip("/") + "/"  # never a sibling that shares the name's start
    abort_uploads(s3, bucket, prefix)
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


def _wipe_gcs(bucket: str, prefix: str) -> None:
    from google.cloud import storage  # only where a Google Cloud bucket is wiped

    if not prefix.strip("/"):
        raise ValueError(f"gs://{bucket}: refusing to delete a whole bucket")
    prefix = prefix.strip("/") + "/"

    def drop(names: list[str]) -> None:
        client = storage.Client()  # a batch belongs to its client: one each, for the threads
        for i in range(0, len(names), 100):  # the most one batch request takes
            with client.batch(raise_exception=False):
                for name in names[i:i + 100]:
                    client.bucket(bucket).blob(name).delete()

    for _ in range(PASSES):
        names = [b.name for b in storage.Client().list_blobs(bucket, prefix=prefix)]
        if not names:
            return
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(drop, [names[i:i + 1000] for i in range(0, len(names), 1000)]))
    raise RuntimeError(f"gs://{bucket}/{prefix}: objects left after {PASSES} passes")


def abort_uploads(s3: Any, bucket: str, prefix: str, keys: Container[str] | None = None) -> None:
    """Abort the uploads open under prefix, or only those of these keys, where the role may list
    them (one test cloud's may not, and nothing copied depends on it)."""
    def abort(upload: dict[str, Any]) -> None:
        with contextlib.suppress(s3.exceptions.NoSuchUpload):  # it ended by itself
            s3.abort_multipart_upload(Bucket=bucket, Key=upload["Key"],
                                      UploadId=upload["UploadId"])

    aborted = 0
    try:
        with ThreadPoolExecutor(32) as pool:
            for page in s3.get_paginator("list_multipart_uploads").paginate(Bucket=bucket,
                                                                             Prefix=prefix):
                aborted += len(list(pool.map(abort, [
                    u for u in page.get("Uploads", []) if keys is None or u["Key"] in keys])))
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "AccessDenied":
            raise
        print(f"cannot list open uploads under s3://{bucket}/{prefix}", flush=True)
    if aborted:
        print(f"aborted {aborted} open uploads under s3://{bucket}/{prefix}", flush=True)


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        wipe(arg)
