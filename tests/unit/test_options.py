"""Store options: a mistake in one must stop the run, not be ignored."""

import re
import sys
from pathlib import Path
from typing import Any

import pytest

from rayferry import _filters, cluster, transfer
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


@pytest.mark.parametrize(("kw", "says"), [
    ({"overwrite": "no"}, "overwrite must be"), ({"verify": "md5"}, "verify must be"),
    ({"server_side": "off"}, "server_side must be auto, never or always, not 'off'"),
    ({"symlinks": "keep"}, "symlinks must be"),
    ({"max_gbps": 0}, "max_gbps must be a finite number, more than 0, not 0"),
    ({"max_gbps": float("nan")}, "max_gbps"), ({"max_cpus": 0.5}, "max_cpus"),
    ({"max_cpus": float("inf")}, "max_cpus"), ({"max_connections": 0}, "max_connections"),
    ({"max_delete": -1, "mirror": True}, "max_delete"), ({"max_delete": 5}, "needs mirror"),
    ({"min_size": -1}, "min_size"), ({"max_age": float("nan")}, "max_age"),
    ({"min_size": 2, "max_size": 1}, "min_size is more than"),
    ({"min_age": 2, "max_age": 1}, "min_age is more than"),
    ({"mirror": True, "move": True}, "mirror applies to a copy"),
    ({"files_from": "list.txt"}, "files_from takes the paths"),
    ({"src_options": {"ssse": "x"}}, "no option ssse"),
    ({"dst_options": {"ssse": "x"}}, "no option ssse")])
def test_a_choice_that_makes_no_sense_is_refused_before_ray_starts(
        kw: dict[str, Any], says: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """server_side="off" copied inside the store, and max_gbps=0 put no limit at all."""
    monkeypatch.setattr(cluster, "connect", lambda: pytest.fail("looked for a cluster"))
    with pytest.raises(ValueError, match=re.escape(says)):
        transfer(str(tmp_path), str(tmp_path / "to"), **kw)
    assert list(tmp_path.iterdir()) == []


def test_names_and_patterns_are_taken_as_they_are() -> None:
    """include="*.csv" was five patterns of a letter each, one of them "*"."""
    f = _filters("*.csv", ["a", "b"], 0, None, None, None, [" a ", "./#b", "/c/d", ""])
    assert (f["include"], f["exclude"]) == (("*.csv",), ("a", "b"))
    assert f["files"] == {" a ", "#b", "c/d"}


@pytest.mark.parametrize(("uri", "package", "extra"), [
    ("s3://none/p", "boto3", "s3"), ("gs://none/p", "google.auth", "gcs"),
    ("az://none/p", "azure.storage.blob", "azure")])
def test_a_store_whose_packages_are_missing_says_what_to_install(
        uri: str, package: str, extra: str, monkeypatch: pytest.MonkeyPatch) -> None:
    module = {"gcs": "gcs", "s3": "s3", "azure": "azure"}[extra]
    monkeypatch.delitem(sys.modules, f"rayferry.backends.{module}")
    monkeypatch.setitem(sys.modules, package, None)
    with pytest.raises(ModuleNotFoundError, match=re.escape(f"pip install 'rayferry[{extra}]'")):
        open_backend.__wrapped__(Spec(uri))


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
