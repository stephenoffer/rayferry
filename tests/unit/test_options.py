"""Store options: a mistake in one must stop the run, not be ignored."""

import re
from pathlib import Path
from typing import Any

import pytest

from rayferry.backends import azure, gcs, open_backend, s3
from rayferry.meta import Spec

STORES = Path(__file__).parents[2] / "docs" / "stores.md"


@pytest.mark.parametrize(("title", "module"), [
    ("S3", s3), ("Google Cloud Storage", gcs), ("Azure Blob Storage", azure)])
def test_every_option_is_documented_and_every_documented_option_exists(
        title: str, module: Any) -> None:
    section = STORES.read_text().split(f"\n## {title}\n")[1].split("\n## ")[0]
    names = {n for row in re.findall(r"^\| (`.*?) \|", section, re.M)
             for n in re.findall(r"`(\w+)`", row)}
    assert names == module.OPTIONS


@pytest.mark.parametrize("uri", ["s3://b/p", "gs://b/p", "az://c/p", "/tmp/x"])
def test_a_mistyped_option_is_refused(uri: str) -> None:
    """`--dst-opt ssse=aws:kms` was ignored, and every object was written unencrypted."""
    with pytest.raises(ValueError, match="no option ssse"):
        open_backend(Spec(uri, (("ssse", "aws:kms"),)))


@pytest.mark.parametrize(("uri", "name"), [
    ("s3://b/p", "sse_c_key_env"), ("az://c/p", "account_key_env"),
    ("sftp://host/p", "password_env")])
def test_a_secret_missing_on_a_node_is_refused(
        uri: str, name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A node without the variable for a customer key wrote its objects without the key."""
    monkeypatch.delenv("NOT_SET_HERE", raising=False)
    with pytest.raises(ValueError, match="NOT_SET_HERE"):
        open_backend(Spec(uri, ((name, "NOT_SET_HERE"),)))


def test_switches_take_true_or_false(monkeypatch: pytest.MonkeyPatch) -> None:
    """`fips=yes` read as false and used the ordinary endpoint."""
    with pytest.raises(ValueError, match="fips must be true or false"):
        s3.S3(Spec("s3://b", (("fips", "yes"), ("region", "us-east-1"))))
    assert s3.S3(Spec("s3://b", (("requester_pays", "True"), ("region", "us-east-1")))).read_kw
