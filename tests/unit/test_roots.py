"""Two URIs for one place are recognized, and so is one root inside another."""

import os
from pathlib import Path

import pytest

from rayferry.backends import open_backend
from rayferry.meta import Spec
from rayferry.roots import within


def inside(child: str, parent: str, **options: str) -> str | None:
    opts = tuple(sorted(options.items()))
    return within(open_backend(Spec(child, opts)), open_backend(Spec(parent)))


def test_directories_are_compared_by_identity(tmp_path: Path) -> None:
    (tmp_path / "data" / "sub").mkdir(parents=True)
    os.symlink(tmp_path / "data", tmp_path / "alias")
    data = str(tmp_path / "data")
    for same in (data, f"file://{data}", f"{tmp_path}/alias", f"{data}/sub/.."):
        assert inside(same, data) == ""
    assert inside(f"{tmp_path}/alias/sub/new/er", data) == "sub/new/er"  # not made yet
    assert inside(data, "/") == os.path.realpath(data).lstrip("/")
    assert inside(f"{data}-2", data) is None and inside(str(tmp_path), data) is None
    upper = str(tmp_path / "DATA")
    assert inside(f"{upper}/x", data) == ("x" if os.path.exists(upper) else None)


@pytest.mark.parametrize(("child", "parent", "rel"), [
    ("s3a://b/a/x/", "s3://b/a", "x"), ("s3://b/a", "s3://b/a/", ""), ("s3://b/a", "s3://b", "a"),
    ("s3://b/ab", "s3://b/a", None), ("s3://c/a", "s3://b/a", None), ("/b/a", "s3://b/a", None),
    ("s3://anonymous@b/a", "s3://b/a", ""), ("memory://a/b", "memory://a", "b"),
])
def test_object_stores_are_compared_by_bucket_and_prefix(child: str, parent: str,
                                                         rel: str | None) -> None:
    assert inside(child, parent) == rel


def test_one_bucket_name_on_two_services_is_two_places(monkeypatch: pytest.MonkeyPatch) -> None:
    aws = "https://s3.us-west-2.amazonaws.com"
    assert inside("s3://b/a", "s3://b/a", endpoint_url="http://minio:9000") is None
    assert inside("s3://b/a", "s3://b/a", endpoint_url=aws) == ""
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://minio:9000")
    here = Spec("s3://b/a", (("region", "eu-west-1"),))  # not the client cached above
    assert within(open_backend(here), open_backend(
        Spec("s3://b/a", (("endpoint_url", "http://minio:9000"),)))) == ""
