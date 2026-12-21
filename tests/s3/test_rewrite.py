"""rayferry rewrite on real S3: objects change class in place and keep their metadata.

Needs RAYFERRY_TEST_S3=s3://bucket/prefix, on AWS: it is run by hand, not in CI.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest

from rayferry import rewrite

pytestmark = pytest.mark.skipif("RAYFERRY_TEST_S3" not in os.environ,
                                reason="needs RAYFERRY_TEST_S3")


def test_rewrite_changes_the_class_in_place_and_keeps_the_rest() -> None:
    bucket, _, base = os.environ["RAYFERRY_TEST_S3"][len("s3://"):].partition("/")
    prefix = f"{base}/rewrite-{uuid.uuid4().hex[:8]}".lstrip("/")
    s3 = boto3.client("s3")
    try:
        s3.put_object(Bucket=bucket, Key=f"{prefix}/a.txt", Body=b"alpha",
                      ContentType="text/plain", Metadata={"owner": "me"})
        s3.put_object(Bucket=bucket, Key=f"{prefix}/b.bin", Body=b"b" * 1000)
        s3.put_object(Bucket=bucket, Key=f"{prefix}/keep/c", Body=b"c")
        uri = f"s3://{bucket}/{prefix}"
        dry = rewrite(uri, options={"storage_class": "STANDARD_IA"}, exclude=["keep/*"],
                      dry_run=True)
        assert dry["files_planned"] == 2
        assert "StorageClass" not in s3.head_object(Bucket=bucket, Key=f"{prefix}/a.txt")
        done = rewrite(uri, options={"storage_class": "STANDARD_IA"}, exclude=["keep/*"])
        assert (done["files"], done["failed"]) == (2, 0)
        a = s3.head_object(Bucket=bucket, Key=f"{prefix}/a.txt")
        assert (a["StorageClass"], a["ContentType"], a["Metadata"]) == (
            "STANDARD_IA", "text/plain", {"owner": "me"})
        assert s3.get_object(Bucket=bucket, Key=f"{prefix}/a.txt")["Body"].read() == b"alpha"
        assert "StorageClass" not in s3.head_object(Bucket=bucket, Key=f"{prefix}/keep/c")
        again = rewrite(uri, options={"storage_class": "STANDARD_IA"}, exclude=["keep/*"])
        assert (again["files"], again["same"]) == (0, 2)
    finally:
        listed = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
        for obj in listed:
            s3.delete_object(Bucket=bucket, Key=obj["Key"])
