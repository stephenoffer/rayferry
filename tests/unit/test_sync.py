"""What a sync may delete: names that were looked for at the source and not found there."""

import math
import os
import unicodedata
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ray.exceptions import NodeDiedError, RayTaskError

from rayferry import sync, worker
from rayferry.backends import open_backend
from rayferry.backends.base import CHANGED, UNVERSIONED
from rayferry.cluster import Markers
from rayferry.ledger import Ledger
from rayferry.listing import WIDE
from rayferry.meta import STILL_THERE, FileMeta, Op, OpKind, Outcome, Spec
from rayferry.roots import RootLost
from rayferry.scan import ScanConfig, Work, from_table, parent
from rayferry.state import State
from rayferry.sync import lacking
from rayferry.worker import Ctx, Meter, Pace, TokenBucket

CFG = ScanConfig("if-different", 0)
FOLD = replace(CFG, case_insensitive=True)


class Keys:
    """An object store: sorted keys, pages of at most `page` of them."""

    def __init__(self, *keys: str, page: int = 1 << 30, special: str = "") -> None:
        self.keys, self.page, self.special, self.heads = sorted(keys), page, special, 0
        self.caps, self.spec = SimpleNamespace(seekable=True), Spec("s3://b/p")

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        found = [k for k in self.keys if k > lo and (hi is None or k <= hi)]
        n = min(limit, self.page)
        return [FileMeta(k, 1, special=self.special) for k in found[:n]], len(found) > n

    def head(self, rel: str) -> FileMeta | None:
        self.heads += 1
        return FileMeta(rel, 1) if rel in self.keys else None

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        top = f"{rel_dir}/" if rel_dir else ""
        below = [k for k in self.keys if k.startswith(top)]
        return ([FileMeta(k, 1) for k in below if "/" not in k[len(top):]],
                sorted({top + k[len(top):].split("/")[0] for k in below if "/" in k[len(top):]}))


def gone(src: Any, *rels: str, cfg: ScanConfig = CFG) -> list[str]:
    return sorted(lacking(cast(Any, src), sorted(rels), cfg.case_insensitive)[0])


names = st.lists(st.text("ab/", min_size=1, max_size=5), max_size=30, unique=True)


@given(names, names, st.integers(1, 8))
@settings(max_examples=300, deadline=None)
def test_a_key_is_lacking_exactly_when_the_store_has_none(there: list[str], asked: list[str],
                                                          page: int) -> None:
    assert gone(Keys(*there, page=page), *asked) == sorted(set(asked) - set(there))


def test_a_dense_source_is_not_listed_to_look_up_a_few_names() -> None:
    src = Keys(*(f"k{i:05d}" for i in range(5000)))
    assert gone(src, "k00000", "k02500", "k04999", "k99999") == ["k99999"]
    assert src.heads <= 4


def test_an_archived_object_is_still_there() -> None:
    """Its restored copy at the destination was deleted: an object that cannot be copied
    counted as one the source lacks."""
    assert gone(Keys("photo.raw", special="archived"), "photo.raw") == []


def test_names_that_differ_in_case_are_one_file_on_some_disks() -> None:
    """S3's "Docs/Readme" copied over a Mac's "docs/README" keeps the old name there. S3 has
    no "docs/README", so the sync then deleted the file it had just written."""
    accent = unicodedata.normalize("NFC", "Docs/café")
    src = Keys("Docs/Readme", accent, "Docs/sub/x", "plain")
    asked = ["docs/README", unicodedata.normalize("NFD", accent), "DOCS/SUB/X", "docs/other",
             "docs/sub", "PLAIN/x", "none/x"]
    assert gone(src, *asked) == sorted(asked)
    assert gone(src, *asked, cfg=FOLD) == ["PLAIN/x", "docs/other", "docs/sub", "none/x"]


def posix(root: Path, cfg: ScanConfig, *rels: str) -> tuple[list[str], dict[str, str]]:
    from rayferry.backends import open_backend

    found, unsure = lacking(open_backend(Spec(str(root))), sorted(rels), cfg.case_insensitive)
    return sorted(found), unsure


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read and write anything")
@pytest.mark.parametrize("cfg", [CFG, FOLD], ids=["exact", "folded"])
def test_what_counts_as_there_in_a_directory_tree(tmp_path: Path, cfg: ScanConfig) -> None:
    (tmp_path / "dir" / "sub").mkdir(parents=True)
    (tmp_path / "file").write_text("x")
    os.mkfifo(tmp_path / "pipe")
    os.symlink("file", tmp_path / "link")
    os.symlink("nowhere", tmp_path / "broken")
    os.symlink("dir", tmp_path / "dirlink")
    (tmp_path / "private").mkdir()
    (tmp_path / "private").chmod(0)
    try:
        there = ["file", "pipe", "link", "broken", "dirlink"]
        unknown = ["dirlink/a", "private/a", "private/b/c"]
        missing = ["a//b", "dir", "dir/sub/a", "file/a", "n" * 300, "no", "no/a/b", "/file"]
        found, unsure = posix(tmp_path, cfg, *there, *unknown, *missing)
        assert found == sorted(missing)
        assert set(unsure) == {"dirlink", "private"}
    finally:
        (tmp_path / "private").chmod(0o755)


@pytest.fixture
def roots(tmp_path: Path) -> tuple[Path, Path, tuple[Spec, Spec, ScanConfig]]:
    src, dst = tmp_path / "src", tmp_path / "dst"
    for root, rels in ((src, ("a", "d/b")), (dst, ("a", "d/b", "old", "d/old", "gone/x"))):
        for rel in rels:
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(rel)
    markers = Markers()
    return src, dst, (markers.stamp(Spec(str(src))), markers.stamp(Spec(str(dst))), CFG)


def compare(args: tuple[Spec, Spec, ScanConfig]) -> Any:
    return cast(Any, sync._compare)._function(*args, Work(dirs=("",)))


def test_a_sync_stops_if_its_source_turns_up_at_the_destination(
        roots: tuple[Path, Path, tuple[Spec, Spec, ScanConfig]]) -> None:
    """A mount that remembers what it listed can hide the object that preflight looks for. The
    driver's marker is in the source, so the destination must not have it below its root."""
    _, dst, args = roots
    assert args[0].seen
    assert not compare(args)[1].nested  # at its root it has its own, of the same name
    (dst / "gone" / args[0].seen.mark).write_text("")
    table, found = compare(args)
    assert found.nested and not found.count and not table.num_rows
    # A list of files narrows what is copied, not where the marker is looked for.
    few = replace(CFG, files=frozenset({"old"}), folders=frozenset())
    assert compare((*args[:2], few))[1].nested


def test_a_destination_folder_listed_in_parts_gives_the_same_files_to_delete(
        roots: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    src, dst, args = roots
    for i in range(40):
        (dst / f"f{i:02d}").write_text("x")
        if i % 3:
            (src / f"f{i:02d}").write_text("x")
    monkeypatch.setattr("rayferry.scan.SPLIT", 4)
    monkeypatch.setattr("rayferry.backends.posixfs.SAMPLED", 2)
    todo, gone, tasks = [Work(dirs=("",))], list[str](), 0
    while todo:
        table, found = cast(Any, sync._compare)._function(*args, todo.pop())
        assert found.count == table.num_rows and not found.nested and not found.unsure
        gone, todo, tasks = gone + table["rel"].to_pylist(), todo + found.work, tasks + 1
    assert tasks > 3 and sorted(gone) == sorted(
        ["old", "d/old", "gone/x", *(f"f{i:02d}" for i in range(0, 40, 3))])


def delete(args: tuple[Spec, Spec, ScanConfig], table: Any) -> tuple[list[str], dict[str, str]]:
    """What a unit does with a mirror's delete of these files: those that went, sorted, and
    why the others stayed, unless the source has them."""
    src, dst, cfg = args
    files = from_table(table)
    x = Ctx(cast(Any, SimpleNamespace(fold=cfg.case_insensitive)), open_backend(src),
            open_backend(dst), Meter(), Pace(math.inf))
    r = worker._execute(0, Op(OpKind.DELETE, spent=tuple(files), mirror=True), x,
                        TokenBucket(100.0, 1))
    kept = dict(r.kept)
    return (sorted(f.rel for f in files if f.rel not in kept),
            {rel: why for rel, why in kept.items() if why != STILL_THERE})


def test_each_name_is_looked_up_again_before_it_is_deleted(roots: Any) -> None:
    src, dst, args = roots
    table, found = compare(args)
    assert sorted(table["rel"].to_pylist()) == ["d/old", "gone/x", "old"] and found.count == 3
    (src / "old").write_text("it came back")
    assert delete(args, table) == (["d/old", "gone/x"], {})
    assert (dst / "old").exists() and not (dst / "d" / "old").exists()


def test_a_file_changed_at_the_destination_since_it_was_listed_stays(roots: Any) -> None:
    _, dst, args = roots
    table, _ = compare(args)
    (dst / "old").write_text("someone's new work")
    gone, kept = delete(args, table)
    assert gone == ["d/old", "gone/x"] and list(kept) == ["old"] and CHANGED in kept["old"]
    assert (dst / "old").read_text() == "someone's new work"


@pytest.mark.parametrize("how", ["emptied", "unmounted"])
def test_nothing_is_deleted_once_the_source_is_gone(roots: Any, tmp_path: Path, how: str) -> None:
    src, dst, args = roots
    table, _ = compare(args)
    for rel in ("a", "d"):
        (src / rel).rename(tmp_path / rel)
    if how == "unmounted":
        src.rename(tmp_path / "elsewhere")
        src.mkdir()
    for step in (lambda: compare(args), lambda: delete(args, table)):
        with pytest.raises(RootLost):
            step()
    s, d, _ = args
    unit = cast(Any, SimpleNamespace(fold=False, no_clobber=False))
    stop = worker.threading.Event()
    r = worker._run_op(0, Op(OpKind.DELETE, spent=tuple(from_table(table)), mirror=True),
                       Ctx(unit, open_backend(s), open_backend(d), Meter(), Pace(math.inf)),
                       TokenBucket(100.0, 1), stop)
    assert r.outcome is Outcome.RETRY and stop.is_set()  # the unit's other ops stop too
    assert (dst / "old").exists() and (dst / "a").exists()


def test_filters_and_reserved_places_bound_what_a_sync_deletes(roots: Any) -> None:
    _, dst, (src, to, cfg) = roots
    (dst / "state").mkdir()
    (dst / "state" / "run.json").write_text("{}")
    (dst / "folder").mkdir()
    for kw, want in (({"reserved": ("state",)}, {"old", "d/old", "gone/x"}),
                     ({"reserved": ("state", "d")}, {"old", "gone/x"}),
                     ({"exclude": ("*/*",)}, {"old"}), ({"min_size": 6}, {"gone/x"}),
                     ({"files": frozenset({"old", "a"})}, {"old"})):
        table, _ = compare((src, to, replace(cfg, **kw)))
        assert set(table["rel"].to_pylist()) == want, kw


class FakeRay:
    """Runs a task where it is sent: `answers` maps a node to what happens there."""

    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers, self.sent, self.cancelled = answers, [], []

    def wait(self, refs: list[Any], num_returns: int, timeout: float,
             ) -> tuple[list[Any], list[Any]]:
        return refs[:1], refs[1:]

    def get(self, ref: tuple[int, str]) -> Any:
        if isinstance(answer := self.answers[ref[1]], Exception):
            raise answer
        return answer

    def cancel(self, ref: Any) -> None:
        self.cancelled.append(ref)

    def options(self, scheduling_strategy: Any, max_retries: int) -> Any:
        def remote(*_: Any) -> list[Any]:
            assert max_retries == 0 and not scheduling_strategy.soft
            self.sent.append(scheduling_strategy.node_id)
            return ["table", (len(self.sent), scheduling_strategy.node_id)]

        return SimpleNamespace(remote=remote)


N1, N2 = "1" * 56, "2" * 56


def mirrored(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answers: dict[str, Any]) -> Any:
    ray = FakeRay(answers)
    monkeypatch.setattr(sync, "ray", ray)
    monkeypatch.setattr(sync, "_compare", ray)
    ledger = Ledger(State(Spec(str(tmp_path / "state")), "a", "b", {}))
    ledger.selected = 1
    nodes = {n: SimpleNamespace(id=n, alive=True) for n in answers}

    def lost(node: Any, exc: Any) -> bool:
        node.alive = not isinstance(exc, (NodeDiedError, RootLost))
        return not node.alive

    store = SimpleNamespace(spec=None, caps=SimpleNamespace(seekable=False))
    sync.mirror(SimpleNamespace(ledger=ledger, nodes=nodes, lost=lost, src=store, dst=store,
                                max_cpus=None, tell=lambda: None,
                                cfg=CFG, plan=SimpleNamespace(empty=lambda: True)), None)
    return ray, ledger


def test_a_node_that_is_lost_hands_its_work_to_another(monkeypatch: pytest.MonkeyPatch,
                                                       tmp_path: Path) -> None:
    ray, ledger = mirrored(monkeypatch, tmp_path, {N1: NodeDiedError("n1"), N2: sync.Found()})
    assert ray.sent == [N1, N2] and not ledger.counts["failed"]


@pytest.mark.parametrize("error", [
    RayTaskError("f", "tb", RootLost("no mount")).as_instanceof_cause(),
    RayTaskError("f", "tb", PermissionError("no")).as_instanceof_cause()])
def test_a_scan_that_fails_everywhere_deletes_nothing_and_says_so(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, error: Exception) -> None:
    _, ledger = mirrored(monkeypatch, tmp_path, {N1: error, N2: error})
    assert ledger.counts["failed"] == 1 and ledger.counts["removed"] == 0
    assert "stopped after deleting 0 files" in ledger.failures.first[0]["detail"]


def test_a_sync_into_its_own_source_says_why_it_deleted_nothing(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Each node that saw it was given up, and the reason said that no usable nodes were left."""
    ray, ledger = mirrored(monkeypatch, tmp_path, {N1: sync.Found(count=1, nested=True)})
    assert ray.sent == [N1] and ledger.counts["removed"] == 0
    assert "the source is inside the destination" in ledger.failures.first[0]["detail"]


def test_half_a_cpu_is_not_enough_for_another_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a limit, a node runs as many scans as the run's own listing does while nothing
    waits: nothing else runs meanwhile."""
    ray = FakeRay({N1: "", N2: ""})
    monkeypatch.setattr(sync, "ray", ray)
    nodes = {n: SimpleNamespace(id=n, alive=True) for n in (N1, N2)}
    for max_cpus, at_once in ((1.5, 1), (2, 2), (None, 2 * WIDE)):
        ray.sent.clear()
        disp = SimpleNamespace(nodes=nodes, max_cpus=max_cpus, tell=lambda: None)
        next(sync._everywhere(disp, ray, list(range(2 * WIDE + 1)), ()))
        assert len(ray.sent) == at_once


def test_parent() -> None:
    assert (parent("a/b/c"), parent("a")) == ("a/b", "")


def test_a_mirror_sends_its_deletes_through_the_dispatcher(monkeypatch: pytest.MonkeyPatch,
                                                         tmp_path: Path) -> None:
    """In batches of what the store deletes at once, each kept to the version listed: the
    plan counts what went. What has no version is not deleted, and says why."""
    files = [FileMeta(f"f{i}", 1, version="v") for i in range(5)] + [FileMeta("loose", 1)]
    monkeypatch.setattr(sync, "ray", SimpleNamespace(get=lambda ref: ref))
    monkeypatch.setattr(sync, "from_table", lambda table: table)
    ledger = Ledger(State(Spec(str(tmp_path / "state")), "a", "b", {}))
    meta: list[Op] = []
    runs: list[int] = []
    disp = SimpleNamespace(
        ledger=ledger, dst=SimpleNamespace(caps=SimpleNamespace(delete_batch=2)),
        listing=SimpleNamespace(unseen={"f1", "other"}), stopping="",
        plan=SimpleNamespace(queues=SimpleNamespace(meta=meta)),
        run=lambda work: runs.append(len(meta)))
    sync._delete(disp, [files[:3], files[3:]])
    assert runs == [3] and all(op.mirror and op.kind is OpKind.DELETE for op in meta)
    assert [[f.rel for f in op.spent] for op in meta] == [["f0", "f1"], ["f2", "f3"], ["f4"]]
    assert disp.listing.unseen == {"other"}
    assert [(f["rel"], f["detail"]) for f in ledger.failures.first] == [
        ("loose", f"at the destination: {UNVERSIONED}")]


def test_a_mirror_that_stops_says_how_far_it_got(monkeypatch: pytest.MonkeyPatch,
                                                tmp_path: Path) -> None:
    monkeypatch.setattr(sync, "ray", SimpleNamespace(get=lambda ref: ref))
    monkeypatch.setattr(sync, "from_table", lambda table: table)
    monkeypatch.setattr(sync, "HELD", 1)
    ledger = Ledger(State(Spec(str(tmp_path / "state")), "a", "b", {}))
    disp = SimpleNamespace(ledger=ledger, dst=SimpleNamespace(caps=SimpleNamespace(
        delete_batch=10)), listing=SimpleNamespace(unseen=set()), stopping="",
        plan=SimpleNamespace(queues=SimpleNamespace(meta=[])))

    def run(work: list[Any]) -> None:
        ledger.counts["removed"] += 1
        disp.stopping = "no usable nodes: the last one finds nothing at /src any more"

    disp.run = run
    sync._delete(disp, [[FileMeta("a", 1, version="v")], [FileMeta("b", 1, version="v")]])
    assert len(disp.plan.queues.meta) == 1  # the second batch was never sent
    assert "stopped after deleting 1 files: no usable nodes" in ledger.failures.first[0]["detail"]
