"""Two URIs for one place are recognized, and so is one root inside another."""

import os
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from rayferry import _roots
from rayferry.backends import open_backend
from rayferry.cluster import Markers
from rayferry.meta import FileMeta, Op, OpKind, Spec, Unit
from rayferry.probe import NodeProbe, folds_case
from rayferry.roots import RootLost, confirm, may_be_one, sees, within
from rayferry.scan import ScanConfig, Work, scan_task
from rayferry.worker import run_unit


def inside(child: str, parent: str, **options: str) -> str | None:
    opts = tuple(sorted(options.items()))
    return within(open_backend(Spec(child, opts)), open_backend(Spec(parent)))


ARN = "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/mine"


@pytest.mark.parametrize(("a", "b", "unsure"), [
    ((ARN, ""), ("s3://bucket", "a"), True),
    ((ARN, "a"), ("s3://bucket", "a/b"), True),
    ((ARN, "a"), ("s3://bucket", "ab"), False),  # apart, whichever bucket it is
    (("s3://bucket", ""), ("s3://mine-abc123-s3alias", ""), True),
    ((ARN, ""), (ARN.replace("mine", "other"), ""), True),
    *(((f"s3://mine{end}", ""), ("s3://bucket", ""), True)
      for end in ("--use1-az4--xa-s3", "--op-s3", "--ol-s3", ".mrap")),
    ((ARN, "a"), (ARN, ""), False),  # within() compares these
    (("s3://bucket", ""), ("s3://other", ""), False),
    (("s3://minio:9000/b", "a"), ("s3://10.0.0.5:9000/b", ""), True),
    (("s3://minio:9000/b", "a"), ("s3://minio:9000/c", ""), False),
    ((ARN, ""), ("gs://bucket", ""), False),
    (("az://acct/c", "a"), ("az://files.corp.example/c", ""), True),
    (("az://acct/c", "a"), ("az://other/c", ""), False),
])
def test_one_bucket_can_have_two_names(
        a: tuple[str, str], b: tuple[str, str], unsure: bool) -> None:
    """Nothing in an access point's name tells which bucket it is, so a sync could delete its
    own source. Two access points, and two host names of one server, went unnoticed."""
    one, two = (cast(Any, SimpleNamespace(endpoint=e, prefix=p)) for e, p in (a, b))
    assert may_be_one(one, two) is may_be_one(two, one) is unsure


def test_a_signed_web_address_is_refused_for_one_file() -> None:
    """Its signature became part of the copy's name, and so of the manifest and the logs."""
    for uri in ("https://h/x?sig=s3cret", "simplecache::https://h/x?sig=a/s3cret"):
        with pytest.raises(ValueError, match="came with a query") as refused:
            _roots(uri, "s3://b/to", "file")
        assert "s3cret" not in str(refused.value)
    assert _roots("s3://b/a/what?", "s3://b/to", "file").single == "what?"


def test_a_single_file_goes_into_a_folder_or_becomes_the_name_given() -> None:
    """A folder that had the file's own name was taken for the file, which then failed. And a
    bucket with that name lost it."""
    assert _roots("/a/f", "/b/f", "file").dst == "/b"
    assert _roots("/a/f", "/b/f", "file", folder=True).dst == "/b/f"
    assert _roots("/a/f", "/b", "file").dst == _roots("/a/f", "/b", "file", True).dst == "/b"
    assert _roots("/a/data", "s3://data", "file").dst == "s3://data"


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


def body(remote: Any) -> Any:
    """A Ray task or actor class as plain Python: here this process is the node."""
    return getattr(remote, "_function", None) or remote.__ray_metadata__.modified_class


@pytest.fixture
def unmounted(tmp_path: Path) -> tuple[Spec, Spec, Path]:
    """Roots as the driver saw them, and then the source's mount gone from this node."""
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    (src / "a").write_text("a")
    markers = Markers()
    specs = markers.stamp(Spec(str(src))), markers.stamp(Spec(str(dst)))
    confirm(*specs)
    src.rename(tmp_path / "elsewhere")
    src.mkdir()  # what a mount point looks like without its filesystem
    return *specs, dst


def test_a_node_without_the_mount_gets_no_work(unmounted: tuple[Spec, Spec, Path]) -> None:
    src, dst, root = unmounted
    before = sorted(root.iterdir())
    for pair, side in (((src, dst), "source"), ((dst, src), "destination")):
        found = body(NodeProbe).preflight(None, *pair, True)
        assert not found.ok and f"{side} directory is not shared" in found.errors[0]
    assert not list(Path(src.uri).iterdir())  # no probe object written to the wrong place
    assert sorted(root.iterdir()) == before


def test_a_task_that_loses_the_mount_reports_nothing(unmounted: tuple[Spec, Spec, Path]) -> None:
    """An unmounted source lists as empty, and each file in it as deleted: a scan would say
    there was nothing to copy, and a unit that its files had vanished. A probe that lists the
    first page checks as a task does."""
    src, dst, _ = unmounted
    for scan in (body(scan_task), lambda *args: body(NodeProbe).scan(None, *args)):
        with pytest.raises(RootLost):
            scan(src, dst, Work(dirs=("",)), ScanConfig("always", 0))
    unit = Unit(1, 0, [Op(OpKind.FILE, FileMeta("a", 1))], 1, src, dst, False, False,
                float("inf"), 1.0)
    with pytest.raises(RootLost):
        body(run_unit)(unit, None)


def test_a_mount_lost_during_a_unit_is_noticed_at_its_end(
        unmounted: tuple[Spec, Spec, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    src, dst, _ = unmounted
    looks = iter([True, True, False])  # both at the start, then the source at the end
    monkeypatch.setattr("rayferry.roots.sees", lambda spec: next(looks))
    unit = Unit(1, 0, [Op(OpKind.FILE, FileMeta("a", 1))], 1, src, dst, False, False,
                float("inf"), 1.0)
    with pytest.raises(RootLost):
        body(run_unit)(unit, None)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read and write anything")
def test_a_read_only_source_is_recognized_by_its_entries(tmp_path: Path) -> None:
    src, other = tmp_path / "src", tmp_path / "other"
    for root in (src, other):
        root.mkdir()
        for i in range(5):
            (root / f"f{i}").write_text("x" * i)
            os.utime(root / f"f{i}", (1e9, 1e9 if root == src else 2e9))
    src.chmod(0o555)
    try:
        spec = Markers().stamp(Spec(str(src)))
    finally:
        src.chmod(0o755)
    assert spec.seen is not None and len(spec.seen.entries) == 5 and sees(spec)
    (src / "f0").write_text("a live directory changes")
    (src / "f1").unlink()
    assert sees(spec)
    assert not sees(replace(spec, uri=str(other)))  # the same names, but not the same files
    assert not sees(replace(spec, uri=str(tmp_path / "missing")))


def test_case_folding_is_found_without_writing(tmp_path: Path) -> None:
    root = tmp_path / "Data"
    root.mkdir()
    (root / "probe").write_text("")
    real = (root / "PROBE").exists()
    assert folds_case(str(root)) == folds_case(f"{root}/not/made/yet") == real
    assert not folds_case(None)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read and write anything")
def test_an_empty_root_is_recognized_only_while_it_is_empty(tmp_path: Path) -> None:
    (tmp_path / "src").mkdir(mode=0o555)
    spec = Markers().stamp(Spec(str(tmp_path / "src")))
    assert sees(spec)
    (tmp_path / "src").chmod(0o755)
    (tmp_path / "src" / "a").write_text("a")
    assert not sees(spec)


def test_one_directory_mounted_twice_is_one_place(tmp_path: Path,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    """Two mounts of one share differ in device number; the marker shows through both."""
    (tmp_path / "data").mkdir()
    os.symlink(tmp_path / "data", tmp_path / "mount2")
    markers = Markers()
    markers.stamp(Spec(str(tmp_path / "data")))
    with pytest.raises(ValueError, match="same place"):
        markers.stamp(Spec(str(tmp_path / "mount2")))
    markers.close()
    assert not list((tmp_path / "data").iterdir())


def test_a_file_server_away_for_a_moment_is_waited_for(tmp_path: Path,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    spec, waits = Markers().stamp(Spec(str(tmp_path))), []
    answers: list[Any] = [OSError(70, "Stale file handle"), True]

    def look(_: Spec) -> bool:
        if isinstance(answer := answers.pop(0), OSError):
            raise answer
        return answer

    monkeypatch.setattr("rayferry.roots.sees", look)
    monkeypatch.setattr("rayferry.roots.time.sleep", waits.append)
    confirm(spec)
    assert waits == [1.0]
    answers[:] = [OSError(70, "Stale file handle")] * 4
    with pytest.raises(RootLost, match="Stale"):
        confirm(spec)
