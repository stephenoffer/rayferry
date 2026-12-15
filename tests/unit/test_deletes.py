"""A delete names the version that was copied; anything newer stays."""

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from botocore.stub import Stubber

from rayferry.backends import open_backend
from rayferry.backends.base import CHANGED
from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.posixfs import Posix
from rayferry.backends.s3 import S3
from rayferry.meta import Spec


@pytest.fixture
def disk(tmp_path: Path) -> tuple[Posix, Path, str]:
    (tmp_path / "f").write_text("old")
    posix = Posix(Spec(str(tmp_path)))
    meta = posix.head("f")
    assert meta is not None and meta.version is not None
    return posix, tmp_path / "f", meta.version


def swap(path: Path, text: str) -> None:
    new = path.with_name("incoming")
    new.write_text(text)
    os.replace(new, path)


def names(root: Path) -> list[str]:
    return sorted(p.name for p in root.iterdir())


def test_a_file_replaced_in_the_last_instant_goes_back(disk: Any,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Between the check and the unlink someone can rename a new file into place. An unlink
    would take that one; taking it aside first shows which file it was."""
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        swap(path, "new")
        rename(a, b)

    monkeypatch.setattr(os, "rename", race)
    assert posix.delete({"f": version}) == {"f": CHANGED}
    assert path.read_text() == "new" and names(path.parent) == ["f"]


def test_a_link_to_nothing_put_there_in_that_instant_goes_back(
        disk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        path.unlink()
        path.symlink_to("nowhere")
        rename(a, b)

    monkeypatch.setattr(os, "rename", race)
    assert posix.delete({"f": version}) == {"f": CHANGED}
    assert os.readlink(path) == "nowhere" and names(path.parent) == ["f"]


def test_two_replacements_in_that_instant_are_both_kept(disk: Any,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        swap(path, "second")
        rename(a, b)
        swap(path, "third")

    monkeypatch.setattr(os, "rename", race)
    why = posix.delete({"f": version})["f"]
    assert why.startswith(CHANGED) and path.read_text() == "third"
    [aside] = [p for p in path.parent.iterdir() if p.name != "f"]
    assert aside.read_text() == "second" and str(aside) in why


def test_a_link_goes_and_its_target_stays(tmp_path: Path) -> None:
    (tmp_path / "out").write_text("x")
    (tmp_path / "d").mkdir()
    os.symlink("../out", tmp_path / "d" / "l")
    posix = Posix(Spec(str(tmp_path / "d")))
    meta = posix.head("l")
    assert meta is not None
    assert posix.delete({"l": meta.version}) == {}
    assert names(tmp_path / "d") == [] and (tmp_path / "out").exists()


def test_the_longest_name_a_disk_allows_can_be_written_and_deleted(tmp_path: Path) -> None:
    """Temporary names were made from the file's own, and had no room left."""
    posix, rel = Posix(Spec(str(tmp_path))), "n" * 255
    (tmp_path / rel).write_text("x")
    meta = posix.head(rel)
    assert meta is not None
    posix.write(rel, b"y", {}, meta, False, None)
    upload = posix.mpu_start(rel, {}, meta, False)
    posix.mpu_abort(rel, upload)
    meta = posix.head(rel)
    assert meta is not None and posix.delete({rel: meta.version}) == {}
    assert names(tmp_path) == []


def test_aborting_an_upload_of_version_0_1_removes_its_file(tmp_path: Path) -> None:
    (tmp_path / ".big.rayferry-u1.tmp").write_text("x")
    Posix(Spec(str(tmp_path))).mpu_abort("big", "u1")
    assert names(tmp_path) == []


def s3(**options: str) -> S3:
    opts = {"region": "us-east-1", **options}
    return S3(Spec("s3://b/p", tuple(sorted(opts.items()))))


@pytest.fixture(autouse=True)
def keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


def test_s3_is_sent_the_etag_of_each_object() -> None:
    """The local test servers ignore it, so check what is asked of the real one."""
    store = s3()
    with Stubber(store.client) as stub:
        stub.add_response("delete_objects", {"Errors": [
            {"Key": "p/b", "Code": "PreconditionFailed", "Message": "no match"},
            {"Key": "p/c", "Code": "AccessDenied", "Message": "held"}]}, {
                "Bucket": "b", "Delete": {"Quiet": True, "Objects": [
                    {"Key": "p/a", "ETag": '"1"'}, {"Key": "p/b", "ETag": '"2"'},
                    {"Key": "p/c", "ETag": '"3"'}, {"Key": "p/any"}]}})
        kept = store.delete({"a": '"1"', "b": '"2"', "c": '"3"', "any": None})
    assert kept == {"b": CHANGED, "c": "AccessDenied: held"}


@pytest.mark.parametrize(("conditional", "sent"), [
    ("true", {"Key": "p/a", "ETag": '"1"'}), ("false", {"Key": "p/a"})])
def test_other_s3_servers_are_looked_at_first(conditional: str, sent: dict[str, str]) -> None:
    """They may ignore the ETag, or refuse a request that has one (conditional=false)."""
    store = s3(endpoint_url="http://minio:9000", conditional=conditional, max_pool="1")
    current = {"a": '"1"', "b": '"9"'}
    store.head = lambda rel: None if rel == "c" else store._meta(  # type: ignore[method-assign]
        rel, {"ETag": current[rel], "Size": 1, "LastModified": datetime.now(UTC)})
    with Stubber(store.client) as stub:
        stub.add_response("delete_objects", {}, {"Bucket": "b", "Delete": {
            "Quiet": True, "Objects": [sent, {**sent, "Key": "p/c"}]}})
        assert store.delete({"a": '"1"', "b": '"1"', "c": '"1"'}) == {"b": CHANGED}


def test_fsspec_stores_look_before_and_after_where_renaming_is_one_step(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "f").write_text("old")
    store = open_backend(Spec(f"local://{tmp_path}"))
    assert isinstance(store, Fsspec)
    monkeypatch.setattr("rayferry.backends.fsspec_._RENAMES", {"local"})
    meta = store.head("f")
    assert meta is not None and meta.version is not None
    move = store.fs.mv

    def race(a: str, b: str, **kw: Any) -> None:
        if Path(a).name == "f":
            swap(tmp_path / "f", "newer")
        move(a, b, **kw)

    monkeypatch.setattr(store.fs, "mv", race)
    assert CHANGED in store.delete({"f": meta.version})["f"]
    assert (tmp_path / "f").read_text() == "newer" and names(tmp_path) == ["f"]
    monkeypatch.setattr(store.fs, "mv", move)
    meta = store.head("f")
    assert meta is not None and store.delete({"f": meta.version}) == {}
    assert names(tmp_path) == []
