"""Behaviour only real GCS shows: decompressive transcoding of gzip-encoded objects.

Needs RAYFERRY_TEST_GCS=gs://bucket/prefix on real GCS (the emulator does not transcode), so
CI does not collect this directory.
"""

from __future__ import annotations

import gzip
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from google.cloud import storage

from rayferry import transfer


@pytest.fixture
def prefix() -> Iterator[tuple[Any, str]]:
    bucket_name, _, base = os.environ["RAYFERRY_TEST_GCS"][len("gs://"):].partition("/")
    bucket = storage.Client().bucket(bucket_name)
    prefix = f"{base}/gzip-{uuid.uuid4().hex[:8]}".lstrip("/")
    yield bucket, prefix
    for blob in bucket.list_blobs(prefix=prefix):
        blob.delete()


def test_gzip_encoded_objects_are_copied_byte_exact(prefix: tuple[Any, str],
                                                    tmp_path: Path) -> None:
    bucket, root = prefix
    raw = gzip.compress(b'{"key": "value"}\n' * 5000)
    blob = bucket.blob(f"{root}/src/data.json.gz")
    blob.content_encoding = "gzip"
    blob.upload_from_string(raw, content_type="application/json")
    src, name = f"gs://{bucket.name}/{root}/src", "data.json.gz"
    for server_side in ("never", "auto"):
        dst = f"gs://{bucket.name}/{root}/dst-{server_side}"
        summary = transfer(src, dst, server_side=server_side, verify="checksum")
        assert summary["failed"] == 0, summary
        out = bucket.get_blob(f"{root}/dst-{server_side}/{name}")
        assert out.content_encoding == "gzip"
        assert out.content_type == "application/json"
        assert out.download_as_bytes(raw_download=True) == raw
    summary = transfer(src, str(tmp_path / "local"), verify="checksum")
    assert summary["failed"] == 0, summary
    assert (tmp_path / "local" / name).read_bytes() == raw
