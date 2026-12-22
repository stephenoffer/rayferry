"""rayferry delete: what it lists, when it refuses, and how its deletes are sent."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from rayferry import cli, scan, sync
from rayferry.cluster import Markers
from rayferry.ledger import Ledger
from rayferry.meta import AGAIN, FileMeta, Op, OpKind, OpResult, Outcome, Spec
from rayferry.plan import MAX_LOSSES, Plan
from rayferry.scan import ScanConfig, Work, scan_task, to_table
from rayferry.state import State

CFG = ScanConfig("if-different", 0, purge=True)


def tree(tmp_path: Path) -> Spec:
    """Three files, one of them in logs, and a link out of the root, with the driver's marker."""
    root, outside = tmp_path / "data", tmp_path / "outside"
    for rel in ("a", "keep/b", "logs/x.log"):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(rel)
    outside.mkdir()
    (outside / "o").write_text("not under the root")
    (root / "linked").symlink_to(outside)
    return Markers().stamp(Spec(str(root), (("symlinks", "skip"),)))


def test_a_listing_to_delete_keeps_what_the_filters_select_and_follows_no_link(
        tmp_path: Path) -> None:
    """A link stays, recorded as a copy records it: one that held data would make the run
    partial, and a link holds none."""
    table, found = cast(Any, sync._listed)._function(
        tree(tmp_path), replace(CFG, exclude=("logs/*",)), Work(dirs=("",)))
    assert sorted(table["rel"].to_pylist()) == ["a", "keep/b"] and found.count == 2
    assert found.unsure == {"linked": "symlink"}


def test_a_runs_own_listing_takes_what_a_delete_lists(tmp_path: Path) -> None:
    """Without --max-delete, files are deleted as the run lists them, by the listing copies
    have: the same files, and the same left alone."""
    table, info = cast(Any, scan_task)._function(
        tree(tmp_path), Spec("memory://rayferry-delete"), Work(dirs=("",)),
        replace(CFG, exclude=("logs/*",)))
    assert sorted([*table["rel"].to_pylist(), *(f.rel for f in info.large)]) == ["a", "keep/b"]
    assert info.special == [("linked", "symlink")]


def test_an_archived_object_is_deleted_as_any_other_and_a_fifo_stays() -> None:
    """A copy leaves an archived object for restore to make readable; a delete takes it. A
    folder that cannot be read is left, and what the filters leave out is not said."""
    out = scan._Collector()
    out.decide([FileMeta("cold", 5, version="v", special="archived"),
                FileMeta("pipe", 0, special="fifo"),
                FileMeta("locked/", 0, special="permission-denied"), FileMeta("logs/x", 1)],
               [], replace(CFG, exclude=("logs/*",)))
    assert [f.rel for f in out.small] == ["cold"]
    assert out.info.special == [("pipe", "fifo"), ("locked/", "permission-denied")]


def test_a_folder_a_delete_cannot_read_leaves_it_partial_and_a_link_does_not(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Whatever the filters select in it may still be there, as a copy that cannot read one
    is partial; a link holds no data."""
    disp = purged(tmp_path, monkeypatch, max_delete=3,
                  unsure={"linked": "symlink", "locked/": "permission-denied"})
    assert disp.ledger.counts["special"] == 2 and disp.ledger.left_out == 1


def test_a_delete_batches_files_as_they_are_listed_and_counts_each_done(tmp_path: Path) -> None:
    """As a move's sources once copied. Its progress counts a file deleted as done, and one
    that stayed as no longer to do."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://b", {})
    ledger = Ledger(state)
    plan = Plan(cast(Any, SimpleNamespace(job="delete", algos=())), cast(Any, None), state, ledger,
                move=False, verify=False, listed=True)
    plan.add([*(FileMeta(rel, 1, version="v") for rel in "abc"), FileMeta("x", 1)])
    assert [f.rel for f in plan.deletes] == ["a", "b", "c"] and ledger.counts["failed"] == 1
    plan.flush_deletes(2, final=False)
    assert [[f.rel for f in op.spent] for op in plan.queues.meta] == [["a", "b"]]
    assert plan.to_delete() == 3
    plan.flush_deletes(2, final=True)
    first, last = plan.queues.meta
    assert [f.rel for f in last.spent] == ["c"]
    plan.outcome(first, OpResult(0, Outcome.DONE, kept=(("b", "changed since it was listed"),)))
    assert ledger.counts["deleted"] == 1 and ledger.done_files == 1
    assert ledger.planned_files == 2  # c is still to do


def purged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, max_delete: int | None = None,
           dry_run: bool = False, unsure: dict[str, str] | None = None) -> SimpleNamespace:
    """sync.purge over two pieces of listing, three files, with deletes of two at a time; the
    first also leaves what unsure says."""
    pieces = [[FileMeta("a", 1, version="v"), FileMeta("b", 1, version="v")],
              [FileMeta("c", 1, version="v")]]
    monkeypatch.setattr(sync, "ray", SimpleNamespace(get=lambda ref: ref, put=lambda x: x))
    monkeypatch.setattr(sync, "_everywhere", lambda disp, task, todo, args: iter(
        [((to_table(files), None), sync.Found(count=len(files), unsure=dict(
            unsure or {}) if i == 0 else {})) for i, files in enumerate(pieces)]))
    runs: list[int] = []
    meta: list[Op] = []
    disp = SimpleNamespace(
        cfg=replace(CFG, dry_run=dry_run), stopping="", runs=runs,
        ledger=Ledger(State(Spec(str(tmp_path / "state")), "a", "b", {})),
        src=SimpleNamespace(spec=None, caps=SimpleNamespace(seekable=True, delete_batch=2)),
        listing=SimpleNamespace(unseen={"b", "typo"}),
        plan=SimpleNamespace(queues=SimpleNamespace(meta=meta)),
        run=lambda work: runs.append(len(meta)))
    sync.purge(disp, max_delete)
    return disp


def test_a_delete_sends_what_it_listed_through_the_dispatcher(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    disp = purged(tmp_path, monkeypatch, max_delete=3)
    meta = disp.plan.queues.meta
    assert disp.runs == [2] and all(op.kind is OpKind.DELETE and not op.mirror for op in meta)
    assert [[f.rel for f in op.spent] for op in meta] == [["a", "b"], ["c"]]
    assert disp.listing.unseen == {"typo"}


def test_a_delete_of_more_than_its_limit_deletes_nothing_and_says_what_it_found(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    disp = purged(tmp_path, monkeypatch, max_delete=2)
    assert not disp.plan.queues.meta and not disp.runs
    assert disp.ledger.failures.first[0]["detail"] == (
        "would delete 3 files, more than --max-delete 2: nothing deleted")
    assert [r["rel"] for r in disp.ledger.removed.first] == ["a", "b", "c"]


def test_a_dry_run_of_a_delete_counts_and_lists(tmp_path: Path,
                                                monkeypatch: pytest.MonkeyPatch) -> None:
    disp = purged(tmp_path, monkeypatch, dry_run=True)
    assert not disp.plan.queues.meta and disp.ledger.counts["deleted"] == 3
    assert [r["rel"] for r in disp.ledger.removed.first] == ["a", "b", "c"]
    assert not disp.ledger.failures.first


def test_what_a_delete_deleted_is_listed(tmp_path: Path) -> None:
    """A move's deleted sources are not: it lists what it copied, with --manifest."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://b", {})
    ledger = Ledger(state)
    plan = Plan(cast(Any, SimpleNamespace(algos=())), cast(Any, None), state, ledger, move=False,
                verify=False, listed=True)
    op = Op(OpKind.DELETE, spent=tuple(FileMeta(rel, 1, version="v") for rel in "abc"))
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("b", "changed since it was listed"),)))
    assert ledger.counts["deleted"] == 2
    assert [r["rel"] for r in ledger.removed.first] == ["a", "c"]
    assert [(f["rel"], f["outcome"]) for f in ledger.failures.first] == [("b", "delete-failed")]


def test_keys_a_store_throttled_go_back_as_a_batch_of_their_own(tmp_path: Path) -> None:
    """And what was done settles at once. A batch throttled whole goes back only so often."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://b", {})
    ledger = Ledger(state)
    plan = Plan(cast(Any, SimpleNamespace(algos=())), cast(Any, None), state, ledger, move=False,
                verify=False, listed=True)
    op = Op(OpKind.DELETE, spent=tuple(FileMeta(rel, 1, version="v") for rel in "abcd"))
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("b", AGAIN), ("c", "changed"),
                                                     ("d", AGAIN))))
    assert ledger.counts["deleted"] == 1 and [r["rel"] for r in ledger.removed.first] == ["a"]
    [again] = plan.queues.meta
    assert again.kind is OpKind.DELETE and [f.rel for f in again.spent] == ["b", "d"]
    assert [(f["rel"], f["detail"]) for f in ledger.failures.first] == [("c", "changed")]
    plan.queues.meta.clear()
    throttled = OpResult(0, Outcome.DONE, kept=(("b", AGAIN), ("d", AGAIN)))
    for _ in range(MAX_LOSSES):
        plan.outcome(again, throttled)
        assert plan.queues.meta.pop().spent == again.spent
    plan.outcome(again, throttled)
    assert not plan.queues.meta and ledger.counts["deleted"] == 1
    assert [(f["rel"], f["detail"]) for f in ledger.failures.first][1:] == [
        ("b", AGAIN), ("d", AGAIN)]


def test_the_delete_command_takes_its_limits_and_no_link_option() -> None:
    args = cli._parser().parse_args(["delete", "s3://b/p", "--max-delete", "5", "--dry-run",
                                     "--exclude", "*.keep"])
    assert (args.uri, args.max_delete, args.dry_run, args.exclude) == (
        "s3://b/p", 5, True, ["*.keep"])
    with pytest.raises(SystemExit):
        cli._parser().parse_args(["delete", "s3://b/p", "--symlinks", "follow"])


def test_a_deletes_summary_line() -> None:
    s = {"deleted": 1200, "seconds": 3.0, "failed": 0, "special": 0, "state_dir": "/tmp/st"}
    assert cli.describe(s, "delete") == (
        "rayferry: deleted 1,200 files in 3 s; see /tmp/st/removed.parquet")
    assert cli.describe({**s, "dry_run": True}, "delete") == (
        "rayferry: would delete 1,200 files; see /tmp/st/removed.parquet")
    assert cli.describe({**s, "failed": 2}, "delete") == (
        "rayferry: deleted 1,200 files in 3 s; 2 failed; see /tmp/st/failures.parquet")
