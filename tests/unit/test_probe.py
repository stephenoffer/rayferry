"""What a node measures, and what it checks before it gets any work."""

from copy import copy
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from botocore.exceptions import NoCredentialsError

from rayferry import _samples, probe, worker
from rayferry.backends import open_backend
from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.s3 import S3
from rayferry.cluster import Node
from rayferry.meta import Classified, FileMeta, Kind, Spec, Stats
from rayferry.probe import counted, overlap, readable
from rayferry.scan import ScanConfig


def interface(root: Path, name: str, card: bool = False, master: str = "",
              lower: tuple[str, ...] = ()) -> None:
    (root / name).mkdir()
    if card:
        (root / name / "device").mkdir()
    if master:
        (root / name / "master").symlink_to(f"../{master}")
    for below in lower:
        (root / name / f"lower_{below}").symlink_to(f"../{below}")


def test_each_byte_is_counted_on_one_interface(tmp_path: Path,
                                               monkeypatch: pytest.MonkeyPatch) -> None:
    """On a node whose VLAN runs over a bridge, 524 MB sent were counted as 1,575: the estimate
    of its network was three times what it had."""
    monkeypatch.setattr(probe, "SYS_NET", str(tmp_path))
    interface(tmp_path, "eth0", card=True, master="bond0")
    interface(tmp_path, "eth1", card=True, master="bond0")
    interface(tmp_path, "bond0", lower=("eth0", "eth1"))
    interface(tmp_path, "bond0.5", lower=("bond0",))
    interface(tmp_path, "br0", lower=("bond0.5",))
    assert counted(["lo", "eth0", "eth1", "bond0", "bond0.5", "br0"]) == {"eth0", "eth1"}


def test_azures_fast_path_is_counted_with_its_interface(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Both are cards, and eth0 counts what goes over the other."""
    monkeypatch.setattr(probe, "SYS_NET", str(tmp_path))
    interface(tmp_path, "eth0", card=True, lower=("enP1s1",))
    interface(tmp_path, "enP1s1", card=True, master="eth0")
    assert counted(["lo", "eth0", "enP1s1"]) == {"eth0"}


def test_without_cards_the_lowest_interfaces_count(tmp_path: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(probe, "SYS_NET", str(tmp_path))
    interface(tmp_path, "eth0")  # a container's end of a pair
    assert counted(["lo", "eth0"]) == {"eth0"}
    interface(tmp_path, "br0", lower=("eth0",))
    assert counted(["lo", "eth0", "br0"]) == {"eth0"}
    monkeypatch.setattr(probe, "SYS_NET", str(tmp_path / "nothing"))  # not Linux
    assert counted(["lo", "en0"]) == {"en0"}


def node() -> Node:
    return Node(id="n", cpu=8, ray_mem=1e9, probe=None, res={}, limit=8)


def test_traffic_the_counters_miss_is_taken_from_the_units() -> None:
    """RDMA, and filesystems mounted outside the container, left the counters at zero: each
    estimate looked unused, and the node did half of what it could."""
    n = node()
    n.rates, n.carried = {"rx": 1e6, "tx": 9e8}, {"rx": 1e9, "tx": 1e9}
    seen = n.measured(1.0)
    assert seen["rx"] == 1e9 and seen["tx"] == 9e8  # the kernel's number, where it saw most
    assert n.measured(1.0)["rx"] == 5e8 and n.carried == {}  # units report in bursts: a mean


def test_a_path_that_always_loses_packets_is_not_congested() -> None:
    n = node()
    for loss in (0.03, 0.031, 0.029):
        n.rates["retrans"] = loss
        n.losses.append(loss)
        assert not n.losing
    n.rates["retrans"] = 0.08
    n.losses.append(0.08)
    assert n.losing


def store(*denied: str, gone: str = "") -> Any:
    def read(rel: str, *_: Any) -> tuple[bytes, dict[str, str]]:
        if rel in denied:
            raise PermissionError("AccessDenied")
        if rel == gone:
            raise FileNotFoundError(rel)
        return b"x", {}

    def classify(exc: BaseException) -> Classified:
        return Classified(Kind.NOT_FOUND if isinstance(exc, FileNotFoundError) else Kind.PERMANENT)

    return cast(Any, SimpleNamespace(read=read, head=lambda rel: None, classify=classify))


def test_a_source_that_can_only_be_listed_fails_preflight() -> None:
    """Every one of 300 files failed by itself, after preflight had passed."""
    files = [FileMeta(rel, 1) for rel in "abc"]
    with pytest.raises(PermissionError, match=r"listed but not read.*AccessDenied"):
        readable(store("a", "b", "c"), files)
    readable(store("a", "b"), files)  # some can be: the others are reported one by one
    readable(store("a", gone="b"), files)
    readable(store(), [])


def test_what_a_run_asks_about_a_file_is_tried_too() -> None:
    """With tags=true and no right to read tags, every file would fail by itself."""
    s = store()

    def head(rel: str) -> None:
        raise PermissionError("GetObjectTagging")

    s.head = head
    with pytest.raises(PermissionError, match="GetObjectTagging"):
        readable(s, [FileMeta("a", 1)])


POINT = "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/mine"


@pytest.mark.parametrize(("src", "dst", "holds", "seen", "doubt"), [
    ("s3://b/to/a", f"{POINT}/to", "to/new", True, ""),
    ("s3://b/to", f"{POINT}/to/a", "to/a/new", True, ""),
    ("s3://b/to/a", f"{POINT}/to", "to/a/new", False, ""),  # cannot be what was written
    ("s3://b/to/a", f"{POINT}/to", None, False, "403"),
    ("s3://b/to/a", f"{POINT}.mrap/to", "", False, "lags"),
    ("s3://b/a", "s3://other", "new", True, ""),  # whatever the names say
    ("s3://b/a", "s3://other", None, False, ""),  # they say no, so a refusal is no doubt
    ("s3://b/a", f"{POINT}/c", None, False, ""),  # apart in any bucket: not even asked
    ("s3://b/a", "s3://b", "new", False, ""),  # the driver knows
    ("s3://b/x/a", "DIR", "x/new", True, ""),  # the bucket is mounted there
    ("s3://b/x/a", "DIR", None, False, ""),
])
def test_what_is_written_to_the_destination_shows_whether_it_is_the_source(
        src: str, dst: str, holds: str | None, seen: bool, doubt: str, tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The run only warned that it could not tell, and then a sync deleted its own source."""
    def head(self: S3, rel: str) -> FileMeta | None:
        if holds is None:
            raise PermissionError("403")
        return FileMeta(rel, 1) if self.key(rel) == holds else None

    monkeypatch.setattr(S3, "head", head)
    region = (("region", "us-east-1"),)
    source = open_backend(Spec(src, region))
    target = open_backend(Spec(str(tmp_path)) if dst == "DIR" else Spec(dst, region))
    before = source.prefix
    found, why = overlap(source, target, "new")
    assert found is seen and doubt in why and bool(why) is bool(doubt)
    assert source.prefix == before  # backends are shared


def test_a_directory_can_be_a_bucket_that_is_mounted_there(tmp_path: Path) -> None:
    """sync /mnt/bucket/a s3://bucket deleted what it had just copied from."""
    (tmp_path / "bucket" / "a").mkdir(parents=True)
    src = open_backend(Spec(str(tmp_path / "bucket" / "a")))
    dst = open_backend(Spec("s3://bucket", (("region", "us-east-1"),)))
    assert overlap(src, dst, "new") == (False, "")
    (tmp_path / "bucket" / "new").write_text("x")
    assert overlap(src, dst, "new") == (True, "")
    (tmp_path / "data").symlink_to(tmp_path / "bucket" / "a")  # above the link, nothing is there
    assert overlap(open_backend(Spec(str(tmp_path / "data"))), dst, "new") == (True, "")


def test_a_destination_below_the_source_is_found_by_the_end_of_its_path(tmp_path: Path) -> None:
    """sync /mnt/bucket s3://bucket/to/backup: only the directories above the source were
    searched."""
    below = tmp_path / "bucket" / "to" / "backup"
    below.mkdir(parents=True)
    src = open_backend(Spec(str(tmp_path / "bucket")))
    dst = open_backend(Spec("s3://bucket/to/backup", (("region", "us-east-1"),)))
    assert overlap(src, dst, "new") == (False, "")
    (below / "new").write_text("x")
    assert overlap(src, dst, "new") == (True, "")


@pytest.mark.parametrize(("errors", "seen"), [(1, True), (99, False)])
def test_one_passing_error_is_not_a_no(errors: int, seen: bool,
                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """The store was asked once, and anything it answered but the object let the sync go on."""
    left = [errors]

    def head(self: S3, rel: str) -> FileMeta | None:
        left[0] -= 1
        if left[0] >= 0:
            raise ConnectionError("reset")
        return FileMeta(rel, 1)

    monkeypatch.setattr(S3, "head", head)
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    region = (("region", "us-east-1"),)
    found, why = overlap(open_backend(Spec("s3://b/a", region)),
                         open_backend(Spec("s3://other", region)), "new")
    assert found is seen and ("reset" in why) is not seen


def test_a_destination_that_is_a_link_is_searched_for_by_where_it_leads(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "bucket" / "x" / "a").mkdir(parents=True)
    (tmp_path / "backup").symlink_to(tmp_path / "bucket" / "x" / "a")
    monkeypatch.setattr(S3, "head", lambda self, rel: self.key(rel) == "x/a/new" or None)
    src = open_backend(Spec("s3://bucket/x", (("region", "us-east-1"),)))
    assert overlap(src, open_backend(Spec(str(tmp_path / "backup"))), "new") == (True, "")


def test_credentials_for_the_source_alone_do_not_refuse_the_run(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A token limited to one folder is refused above it, as if it had expired. That counted as
    doubt, so no sync from there to a disk could start."""
    asked: list[str] = []

    def head(self: S3, rel: str) -> None:
        asked.append(self.prefix)
        if self.prefix != "x/y/a":
            raise NoCredentialsError

    monkeypatch.setattr(S3, "head", head)
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    region = (("region", "us-east-1"),)
    src = open_backend(Spec("s3://b/x/y/a", region))
    assert overlap(src, open_backend(Spec(str(tmp_path))), "new") == (False, "")
    assert set(asked) == {"x/y/a", "x/y"}  # and it does not wait at each one further up
    assert overlap(src, open_backend(Spec(f"{POINT}/x", region)), "new")[1]  # here it matters


@pytest.mark.parametrize(("root", "to", "asked"), [
    ("/up/a", "", ["/up/a/new", "/up/new", "/new"]),
    ("https://h/up/a", "", ["https://h/up/a/new", "https://h/up/new", "https://h/new"]),
    ("bucket/a", "", ["bucket/a/new", "bucket/new", "/new"]),
    ("data:/a", "", ["data:/a/new", "data:/new", "/new"]),
    ("a//b", "", ["a//b/new", "a/new", "/new"]),
    ("", "/to/b", ["/new", "/b/new", "/to/b/new"]),  # sftp://host/ has no root of its own
])
def test_each_store_is_searched_by_the_paths_it_uses(root: str, to: str, asked: list[str],
                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """Every path was asked for from "/", which is no path in a web or a bucket store."""
    paths: list[str] = []
    monkeypatch.setattr(Fsspec, "head", lambda self, rel: paths.append(self.path(rel)))
    src = copy(open_backend(Spec("memory://up/a")))
    vars(src).update(root=root, prefix=root)
    dst = open_backend(Spec(f"s3://b{to}", (("region", "us-east-1"),)))
    assert overlap(src, dst, "new") == (False, "")
    assert paths == asked


def test_samples_are_files_the_run_would_copy_from_all_over_the_page() -> None:
    page = [FileMeta(f"f{i:03}", 1) for i in range(100)]
    page += [FileMeta("z/", 0), FileMeta("zz", 5, special="archived"), FileMeta("zzz.log", 5)]
    src = cast(Any, SimpleNamespace(peek=lambda: page))
    cfg = ScanConfig("always", 0, exclude=("*.log", "f00*"))
    assert [f.rel for f in _samples(src, cfg)] == ["f010", "f055", "f099"]
    assert _samples(src, ScanConfig("always", 0, include=("none",))) == ()
    one = cast(Any, SimpleNamespace(head=lambda rel: FileMeta(rel, 3)))
    assert [f.rel for f in _samples(one, ScanConfig("always", 0, single="only"))] == ["only"]


def test_a_probe_hands_on_what_its_units_told_it_once() -> None:
    """Units tell their node's probe what they finish as they go, for the dispatcher to hear
    with the node's counters: from all of them at once, and not again at its next look."""
    p = cast(Any, probe.NodeProbe).__ray_metadata__.modified_class()
    key, one, two = ("s3://src", "r", "binary||"), Stats(), Stats()
    one.add(4096, 0.03, 0.001)
    two.add(8192, 0.05, 0.002)
    p.heard({key: one}, {})
    p.heard({key: two}, {("s3://src", "r"): 2.0})
    p.heard({}, {("s3://src", "r"): 30.0})  # an earlier throttle, told later
    c = p.counters()
    assert (c.stats[key].n, c.stats[key].s) == (2, 12288)
    assert 2.0 <= c.throttles[("s3://src", "r")] < 3.0  # the latest
    again = p.counters()
    assert again.stats == {} and again.throttles == {}
    p.heard({}, {}, 7)  # unit 7 has run a map's function on all its files
    p.heard({}, {}, 9)
    assert p.counters().ran == (7, 9) and p.counters().ran == ()
