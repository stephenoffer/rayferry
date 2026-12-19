"""rayferry restore on real S3: archived objects are asked for, the rest left alone.

Needs RAYFERRY_TEST_S3=s3://bucket/prefix, on AWS: it is run by hand, not in CI. A bulk
restore takes hours, so a second run finds the same objects on their way.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest

from rayferry import restore

pytestmark = pytest.mark.skipif("RAYFERRY_TEST_S3" not in os.environ,
                                reason="needs RAYFERRY_TEST_S3")


def test_restore_asks_for_archived_objects_only() -> None:
    bucket, _, base = os.environ["RAYFERRY_TEST_S3"][len("s3://"):].partition("/")
    prefix = f"{base}/restore-{uuid.uuid4().hex[:8]}".lstrip("/")
    s3 = boto3.client("s3")
    try:
        for key in ("cold/a", "cold/b"):
            s3.put_object(Bucket=bucket, Key=f"{prefix}/{key}", Body=b"x", StorageClass="GLACIER")
        s3.put_object(Bucket=bucket, Key=f"{prefix}/warm", Body=b"y")
        uri = f"s3://{bucket}/{prefix}"
        dry = restore(uri, dry_run=True)
        assert (dry["files_planned"], dry["same"]) == (2, 1)
        assert "Restore" not in s3.head_object(Bucket=bucket, Key=f"{prefix}/cold/a")
        done = restore(uri, days=1, tier="bulk")
        assert (done["restoring"], done["same"], done["failed"]) == (2, 1, 0)
        head = s3.head_object(Bucket=bucket, Key=f"{prefix}/cold/a")
        assert 'ongoing-request="true"' in head["Restore"]
        again = restore(uri, days=1)
        assert (again["already_restoring"], again["restoring"], again["failed"]) == (2, 0, 0)
    finally:
        listed = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
        for obj in listed:
            s3.delete_object(Bucket=bucket, Key=obj["Key"])
