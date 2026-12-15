"""Awkward keys and sizes on real S3, round-tripped S3 -> local disk -> S3 and S3 -> S3.

Needs RAYFERRY_TEST_S3=s3://bucket/prefix on real S3; CI does not
collect this directory. Fixtures are written with boto3, not rayferry.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest

from rayferry import transfer
from rayferry.backends.base import MiB

LONG = "/".join(["k" * 200] * 4) + "/" + "x" * 150  # ~960 bytes, no component over 255
OVERLONG = "y" * 300  # one 300-byte component: fine as a key, too long for a file name
SIZES = {f"sizes/{n}": n for n in (0, 1, 5 * MiB - 1, 5 * MiB, 5 * MiB + 1,
                                   16 * MiB, 256 * MiB - 1, 256 * MiB, 256 * MiB + 1)}
ODD = {f"odd/{name}": 100 for name in (
    "spaces in name.txt", "plus+sign", "percent%20literal", "hash#tag", "question?mark",
    "ünïcödé ✓ 文件", "emoji 🚀.bin", "trailing.dot.", "-leading-dash", "a=b&c=d",
)}


@pytest.fixture(scope="module")
def bucket() -> Iterator[tuple[Any, str, str]]:
    bucket_name, _, base = os.environ["RAYFERRY_TEST_S3"][len("s3://"):].partition("/")
    prefix = f"{base}/edges-{uuid.uuid4().hex[:8]}".lstrip("/")
    s3 = boto3.client("s3")
    yield s3, bucket_name, prefix
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket_name, Prefix=prefix)
    keys = [{"Key": o["Key"]} for p in pages for o in p.get("Contents", [])]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=bucket_name, Delete={"Objects": keys[i:i + 1000]})


def body(key: str, size: int) -> bytes:
    seed = key.encode() * (size // max(1, len(key)) + 1)
    return seed[:size]


@pytest.fixture(scope="module")
def source(bucket: tuple[Any, str, str]) -> tuple[str, dict[str, bytes]]:
    s3, name, prefix = bucket
    objects = {**{k: body(k, n) for k, n in {**SIZES, **ODD}.items()},
               LONG: b"long key", "conflict": b"file", "conflict/inside": b"under the prefix",
               "markers/empty-dir/": b"", "markers/full/": b"", "markers/full/f": b"f",
               f"names/{OVERLONG}": b"overlong"}
    for key, data in objects.items():
        s3.put_object(Bucket=name, Key=f"{prefix}/src/{key}", Body=data)
    return f"s3://{name}/{prefix}/src", objects


def read_back(s3: Any, bucket: str, prefix: str) -> dict[str, bytes]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/")
    keys = [o["Key"] for p in pages for o in p.get("Contents", [])]
    return {k[len(prefix) + 1:]: s3.get_object(Bucket=bucket, Key=k)["Body"].read() for k in keys}


def test_s3_to_s3_streamed_is_exact(bucket: tuple[Any, str, str],
                                    source: tuple[str, dict[str, bytes]]) -> None:
    s3, name, prefix = bucket
    src, objects = source
    summary = transfer(src, f"s3://{name}/{prefix}/s3", server_side="never", verify="checksum")
    assert summary["failed"] == 0 and summary["special"] == 0, summary
    assert read_back(s3, name, f"{prefix}/s3") == objects


def test_s3_to_local_to_s3(bucket: tuple[Any, str, str], source: tuple[str, dict[str, bytes]],
                           tmp_path: Path) -> None:
    s3, name, prefix = bucket
    src, objects = source
    local = tmp_path / "local"
    down = transfer(src, str(local), verify="checksum")
    assert down["failed"] == 0, down
    # Reported, not written: a key that is also a prefix, and a name longer than 255 bytes.
    assert down["special"] == 2, down
    assert not (local / "conflict").is_file() and (local / "conflict" / "inside").is_file()
    assert not (local / "names" / OVERLONG).exists()
    assert (local / "markers" / "empty-dir").is_dir()
    expected = {k: v for k, v in objects.items()
                if not k.endswith("/") and k not in ("conflict", f"names/{OVERLONG}")}
    on_disk = {str(p.relative_to(local)): p.read_bytes() for p in local.rglob("*") if p.is_file()}
    assert on_disk == expected
    up = transfer(str(local), f"s3://{name}/{prefix}/back", verify="checksum")
    assert up["failed"] == 0 and up["special"] == 0, up
    assert read_back(s3, name, f"{prefix}/back") == expected
