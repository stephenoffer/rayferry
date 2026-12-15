"""Write a mixed-size test dataset with Ray, and a CRC32C manifest of every file in it.

Uses pyarrow's filesystems, not rayferry, so the data and the manifest do not depend on the
code under test. Content is a fixed random block read at a per-file offset: cheap to make,
different in every file, and the same on every run, so a rerun skips files an earlier run
wrote (same key and size) and only computes their checksums.

    python benchmarks/gen_dataset.py s3://bucket/rayferry/data/full --scale 1.0
"""

from __future__ import annotations

import argparse
import hashlib
import io
import math
import random
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import boto3
import google_crc32c
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
from botocore.exceptions import ClientError

KiB, MiB, GiB = 1 << 10, 1 << 20, 1 << 30
BLOCK = 64 * MiB
CHUNK = 8 * MiB
SMALL_BATCH = 2000
TYPES = [  # extension, content type: every type class rayferry's model keys on
    ("txt", "text/plain"), ("json", "application/json"), ("jpg", "image/jpeg"),
    ("png", "image/png"), ("mp4", "video/mp4"), ("wav", "audio/wav"),
    ("tar.gz", "application/gzip"), ("parquet", "application/vnd.apache.parquet"),
    ("bin", "application/octet-stream"),
]


@dataclass(frozen=True)
class Group:
    name: str
    count: int  # at scale 1.0
    lo: int
    hi: int


MIX = [
    Group("tiny", 1_000_000, 1 * KiB, 64 * KiB),
    Group("small", 50_000, 1 * MiB, 8 * MiB),
    Group("large", 2_000, 64 * MiB, 256 * MiB),
    Group("huge", 40, 2 * GiB, 20 * GiB),
    Group("giant", 2, 50 * GiB, 50 * GiB),
]

_block: bytes | None = None


def block() -> bytes:
    """BLOCK random bytes, stored twice so any window of up to BLOCK bytes is contiguous."""
    global _block
    if _block is None:
        data = random.Random(1234).randbytes(BLOCK)
        _block = data + data  # bytes, not a memoryview: google_crc32c accepts only bytes
    return _block


def files_of(group: Group, scale: float, max_size: int) -> list[tuple[str, int, str]]:
    """At least one file of every group that fits under max_size, sizes capped there."""
    if group.lo > max_size:
        return []
    rng = random.Random(group.name)
    out = []
    for i in range(math.ceil(group.count * scale)):
        ext, ctype = TYPES[i % len(TYPES)]
        size = rng.randint(group.lo, min(group.hi, max_size))
        out.append((f"{group.name}/{i // 1000:04d}/{i:07d}.{ext}", size, ctype))
    return out


def offset_of(key: str) -> int:
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest()) % BLOCK


def filesystem(uri: str) -> tuple[pafs.FileSystem, str]:
    """On S3, with the AWS SDK's backoff and more attempts: pyarrow's default retries a
    throttled CompleteMultipartUpload almost at once, and a failed file is uploaded again."""
    fs, root = pafs.FileSystem.from_uri(uri)
    if isinstance(fs, pafs.S3FileSystem):
        fs = pafs.S3FileSystem(region=fs.region,
                               retry_strategy=pafs.AwsStandardS3RetryStrategy(max_attempts=12))
    return fs, root


def abort_leftovers(fs: pafs.FileSystem, uri: str) -> None:
    """Uploads a killed run left open are invisible but billed: abort those under uri, where
    the role may list them (one test cloud's may not; the data does not depend on it)."""
    if not isinstance(fs, pafs.S3FileSystem):
        return
    bucket, _, prefix = uri.removeprefix("s3://").partition("/")
    s3 = boto3.client("s3", region_name=fs.region)
    aborted = 0
    try:
        for page in s3.get_paginator("list_multipart_uploads").paginate(Bucket=bucket,
                                                                         Prefix=prefix + "/"):
            for upload in page.get("Uploads", []):
                s3.abort_multipart_upload(Bucket=bucket, Key=upload["Key"],
                                          UploadId=upload["UploadId"])
                aborted += 1
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "AccessDenied":
            raise
        print(f"cannot list open uploads under {uri}: {exc}"[:300], flush=True)
    print(f"aborted {aborted} open uploads left by an earlier run", flush=True)


def pieces(key: str, size: int) -> Iterator[bytes]:
    data, start = block(), offset_of(key)
    for done in range(0, size, CHUNK):
        at = (start + done) % BLOCK
        yield data[at:at + min(CHUNK, size - done)]


def write_one(fs: pafs.FileSystem, root: str, key: str, size: int, ctype: str,
              exists: bool) -> int:
    """Write one file in CHUNK-sized pieces, unless an earlier run did, and return its CRC32C."""
    crc = google_crc32c.Checksum()
    if exists:
        for piece in pieces(key, size):
            crc.update(piece)
        return int.from_bytes(crc.digest())
    # compression=None: pyarrow would otherwise gzip anything named *.gz on the way out
    with fs.open_output_stream(f"{root}/{key}", compression=None,
                               metadata={"Content-Type": ctype}) as out:
        for piece in pieces(key, size):
            crc.update(piece)
            out.write(piece)
    return int.from_bytes(crc.digest())


def write_patiently(fs: pafs.FileSystem, root: str, key: str, size: int, ctype: str,
                    exists: bool) -> int:
    """A fresh prefix answers a burst of writes with SlowDown until S3 splits it: back off."""
    for attempt in range(12):
        try:
            return write_one(fs, root, key, size, ctype, exists)
        except OSError:
            if attempt == 11:
                raise
            time.sleep(random.random() * min(30.0, 0.5 * 2**attempt))
    raise AssertionError("unreachable")


@ray.remote(num_cpus=1, max_retries=5, retry_exceptions=True)
def write_batch(root_uri: str, batch: list[tuple[str, int, str, bool]], threads: int) -> pa.Table:
    fs, root = filesystem(root_uri)
    with ThreadPoolExecutor(threads) as pool:
        crcs = list(pool.map(lambda f: write_patiently(fs, root, *f), batch))
    return pa.table({"key": [f[0] for f in batch], "size": [f[1] for f in batch],
                     "crc32c": pa.array(crcs, pa.uint32())})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("root", help="where to write, e.g. s3://bucket/rayferry/data/full")
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--max-gib", type=float, default=50.0, help="largest file size")
    args = parser.parse_args()
    ray.init(address="auto")
    root = args.root.rstrip("/")
    started, pending = time.time(), []
    fs, base = filesystem(root)
    abort_leftovers(fs, root)
    found = fs.get_file_info(pafs.FileSelector(base, recursive=True, allow_not_found=True))
    existing = {i.path[len(base) + 1:]: i.size for i in found if i.type == pafs.FileType.File}
    print(f"{len(existing)} files already there", flush=True)
    for group in MIX:
        files = [(key, size, ctype, existing.get(key) == size)
                 for key, size, ctype in files_of(group, args.scale, int(args.max_gib * GiB))]
        if group.hi <= 8 * MiB:  # many files per task; few such tasks at once (num_cpus=4)
            for i in range(0, len(files), SMALL_BATCH):
                pending.append(write_batch.options(num_cpus=4).remote(
                    root, files[i:i + SMALL_BATCH], 8))
        else:  # one file per task: pyarrow uploads its parts in the background
            pending += [write_batch.remote(root, [f], 1) for f in files]
    tables = []
    while pending:
        ready, pending = ray.wait(pending, num_returns=min(len(pending), 50), timeout=30)
        tables += ray.get(ready)
        print(f"{time.time() - started:7.0f}s  tasks left {len(pending)}", flush=True)
    manifest = pa.concat_tables(tables).sort_by("key")
    fs, path = filesystem(root + ".manifest.parquet")
    sink = io.BytesIO()
    pq.write_table(manifest, sink)
    with fs.open_output_stream(path) as out:
        out.write(sink.getvalue())
    total = sum(manifest["size"].to_pylist())
    print(f"wrote {manifest.num_rows} files, {total / 1e9:.1f} GB in {time.time() - started:.0f}s"
          f" (manifest {root}.manifest.parquet)")


if __name__ == "__main__":
    main()
