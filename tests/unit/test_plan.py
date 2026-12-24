"""What happens to each file as results come back: retries, multipart progress, resume."""

import math
import os
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import google_crc32c
import pytest

from rayferry.backends.base import GiB, MiB
from rayferry.ledger import Ledger
from rayferry.meta import (
    NO_COPY,
    STILL_THERE,
    Classified,
    FileMeta,
    Kind,
    MapJob,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Scope,
    Spec,
)
from rayferry.packer import CHECK_PIECE, OP_BYTES, Route, op_size
from rayferry.plan import MAX_LOSSES, MAX_TRIES, Plan
from rayferry.scan import FILTERED
from rayferry.state import State
from tests.unit.test_pack import S3


class Source:
    """Stands in for the source store: head() returns whatever is set for a path."""

    def __init__(self) -> None:
        self.files: dict[str, FileMeta] = {}

    def head(self, rel: str) -> FileMeta | None:
        return self.files.get(rel)


ROUTE = Route("s3://a", "s3://b", True, True, False, False, False, S3)


Setup = tuple[Plan, Ledger, State, Source]


@pytest.fixture
def setup(tmp_path: Path) -> Setup:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger, src = Ledger(state), Source()
    return Plan(ROUTE, cast(Any, src), state, ledger, move=True, verify=True), ledger, state, src


def queued(plan: Plan) -> list[Op]:
    return [op for q in plan.queues.files for op in q]


def test_small_file_done_schedules_its_delete(setup: Setup) -> None:
    plan, ledger, _, _ = setup
    f = FileMeta("a", 10, version="v")
    plan.add([f])
    [op] = queued(plan)
    plan.outcome(op, OpResult(0, Outcome.DONE))
    assert ledger.done_files == 1 and ledger.done_bytes == 10
    assert [(f.rel, f.version) for f in plan.deletes] == [("a", "v")]


def test_the_largest_files_go_first_once_less_waits_than_runs(setup: Setup) -> None:
    """The last units sent then hold small files, and end close together. Sooner, a size
    class's big files went together, then its small ones: a card was busy, then a store."""
    plan = setup[0]
    sizes = [2 * MiB, 9 * MiB, 3 * MiB, 8 * MiB, 4 * MiB, 7 * MiB]
    plan.add([FileMeta(f"f{i}", size, version="v") for i, size in enumerate(sizes)])
    plan.all_listed()
    assert [op_size(op) for op in queued(plan)] == sizes  # as listed: all of it waits
    plan.queues.take(2, 3)  # sent, not done: 19 MiB wait, 14 run
    plan.all_listed()
    assert [op_size(op) for op in queued(plan)] == [8 * MiB, 4 * MiB, 7 * MiB]
    plan.queues.take(2, 1)  # 11 wait, 22 run
    plan.all_listed()
    assert [op_size(op) for op in queued(plan)] == [7 * MiB, 4 * MiB]


def test_the_largest_files_go_first_once_one_would_take_half_the_time_left(
        setup: Setup) -> None:
    """At the most a core, or a connection, can go. A function on files of 16-256 MiB at 20
    MB/s a core sent its largest from halfway, and they ran 15-20 s past the rest."""
    plan = setup[0]
    sizes = [20 * MiB, 200 * MiB, *[60 * MiB] * 10]  # 820 MiB
    plan.add([FileMeta(f"f{i}", size, version="v") for i, size in enumerate(sizes)])
    plan.all_listed(cpus=2)  # 411 MiB each to do: the largest takes under half the time left
    assert [op_size(op) for op in queued(plan)] == sizes
    plan.all_listed(cpus=3)  # 274 MiB each: it takes 73% of it
    assert [op_size(op) for op in queued(plan)] == sorted(sizes, reverse=True)


def test_a_source_without_a_version_is_copied_and_kept(setup: Setup) -> None:
    """A move could not tell whether what it would delete is what it copied."""
    plan, ledger, _, _ = setup
    plan.add([FileMeta("a", 0)])
    [op] = queued(plan)
    plan.outcome(op, OpResult(0, Outcome.DONE))
    assert plan.deletes == [] and ledger.done_files == 1
    assert [(f["rel"], f["outcome"]) for f in ledger.failures.first] == [("a", "delete-failed")]


def test_losing_nodes_does_not_use_up_a_files_tries(setup: Setup) -> None:
    """Tasks may run only on their node, so on a dying one they fail at once: three quick
    losses said nothing about the file, and failed it."""
    plan, ledger, _, _ = setup
    plan.add([FileMeta("a", 10)])
    for _ in range(MAX_LOSSES):
        [op] = plan.queues.take(0, 1)
        plan.unit_failed([op], "node died", lost=True)
    assert ledger.counts["failed"] == 0
    [op] = plan.queues.take(0, 1)
    plan.unit_failed([op], "node died", lost=True)
    assert ledger.counts["failed"] == 1 and plan.empty()


DENIED = OpResult(0, Outcome.DENIED, "ExpiredToken")


def test_expired_credentials_do_not_use_up_a_files_tries(setup: Setup) -> None:
    """While every node waited for its credentials, files went from one to the next. Their tries
    ran out, and uploads whose parts had all arrived were thrown away."""
    plan, ledger, state, _ = setup
    f = FileMeta("big", 260 * MiB, version="v1")
    plan.add([f, FileMeta("small", 10)])
    plan.open_uploads(8)
    start = plan.queues.meta.popleft()
    for _ in range(3 * MAX_LOSSES):
        plan.outcome(start, DENIED)
        assert plan.queues.meta.popleft() is start
        [small] = plan.queues.take(0, 1)
        plan.outcome(small, DENIED)
    plan.outcome(start, OpResult(0, Outcome.DONE, etag="u1", meta=f))
    large = plan.queues.open["big"]
    number, begin, end = large.carve(64 * MiB, S3)
    part = Op(OpKind.PART, f, begin, end, number, "u1")
    last = Op(OpKind.FINALIZE, f, upload_id="u1")
    delete = Op(OpKind.DELETE, spent=(FileMeta("gone", 10, version="v"),))
    for _ in range(3 * MAX_LOSSES):
        for op in (part, last, delete):
            plan.outcome(op, DENIED)
    assert "big" in plan.queues.open and "big" in state.uploads
    assert ledger.counts["failed"] == 0 and ledger.failures.first == []


def test_a_file_that_alone_is_refused_fails(setup: Setup) -> None:
    """Some servers say of one file what others say of expired credentials."""
    plan, ledger, _, _ = setup
    plan.add([FileMeta("a", 10)])
    for i in range(MAX_LOSSES + 1):
        assert ledger.counts["failed"] == 0
        [op] = plan.queues.take(0, 1)
        plan.outcome(op, DENIED)
        plan.outcome(Op(OpKind.FILE, FileMeta(f"other{i}", 1, version="v")),
                     OpResult(0, Outcome.DONE))
    assert ledger.counts["failed"] == 1 and not queued(plan)


def test_retries_then_gives_up(setup: Setup) -> None:
    plan, ledger, _, _ = setup
    plan.add([FileMeta("a", 10)])
    for _ in range(MAX_TRIES):
        op = plan.queues.take(0, 1)[0]
        plan.outcome(op, OpResult(0, Outcome.RETRY, "timeout"))
        assert queued(plan) == [op]
    plan.outcome(plan.queues.take(0, 1)[0], OpResult(0, Outcome.RETRY, "timeout"))
    assert not queued(plan)
    assert ledger.counts["failed"] == 1 and ledger.planned_files == 0


def test_changed_source_is_planned_again_from_fresh_metadata(setup: Setup) -> None:
    plan, ledger, _, src = setup
    plan.add([FileMeta("a", 10, version="v1")])
    src.files["a"] = FileMeta("a", 12, version="v2")
    plan.outcome(plan.queues.take(0, 1)[0], OpResult(0, Outcome.CHANGED))
    [op] = queued(plan)
    assert op.file == src.files["a"]
    assert ledger.planned_files == 1 and ledger.planned_bytes == 12


class Refusing(Source):
    """A source whose look-ups fail so many times first, classified as kind."""

    def __init__(self, refusals: int, kind: Kind) -> None:
        super().__init__()
        self.refusals, self.kind = refusals, kind

    def head(self, rel: str) -> FileMeta | None:
        if self.refusals:
            self.refusals -= 1
            raise OSError("SlowDown")
        return super().head(rel)

    def classify(self, exc: BaseException) -> Classified:
        return Classified(self.kind, Scope.ENDPOINT)


def changed(tmp_path: Path, src: Refusing) -> tuple[Plan, Ledger]:
    """A plan whose one file has changed in the source while it was copied."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger = Ledger(state)
    plan = Plan(ROUTE, cast(Any, src), state, ledger, move=False, verify=True)
    plan.add([FileMeta("a", 10, version="v1")])
    src.files["a"] = FileMeta("a", 12, version="v2")
    plan.outcome(plan.queues.take(0, 1)[0], OpResult(0, Outcome.CHANGED))
    return plan, ledger


def test_a_throttled_look_up_of_a_changed_source_is_tried_again_later(tmp_path: Path) -> None:
    """The one look-up after a source changed failed the file if the store throttled it."""
    src = Refusing(2, Kind.THROTTLED)
    plan, ledger = changed(tmp_path, src)
    assert not queued(plan) and plan.waits() and ledger.counts["failed"] == 0
    plan.look_up_again(0.0)  # its wait is not over
    assert src.refusals == 1
    plan.look_up_again(math.inf)
    plan.look_up_again(math.inf)
    [op] = queued(plan)
    assert op.file == src.files["a"] and not plan.lookups


@pytest.mark.parametrize(("refusals", "kind"), [(1, Kind.PERMANENT), (100, Kind.THROTTLED)])
def test_a_look_up_that_cannot_work_fails_the_file(tmp_path: Path, refusals: int,
                                                    kind: Kind) -> None:
    """At once if trying again cannot help, and after as many attempts as an op gets if not."""
    plan, ledger = changed(tmp_path, Refusing(refusals, kind))
    for _ in range(10):
        plan.look_up_again(math.inf)
    assert ledger.counts["failed"] == 1 and not plan.lookups and not plan.waits()


@pytest.mark.parametrize(("outcome", "count"), [
    (Outcome.VANISHED, "vanished"), (Outcome.SKIPPED, "skipped"), (Outcome.FAILED, "failed")])
def test_settled_outcomes(setup: Setup, outcome: Outcome, count: str) -> None:
    plan, ledger, _, _ = setup
    plan.add([FileMeta("a", 10)])
    plan.outcome(plan.queues.take(0, 1)[0], OpResult(0, outcome, "why"))
    assert ledger.counts[count] == 1 and ledger.planned_files == 0
    assert plan.deletes == []


def run_parts(plan: Plan, data: bytes, part: int) -> None:
    ops = []
    while (large := plan.queues.largest()) is not None:
        number, start, end = large.carve(part, S3)
        plan.queues.reheap(large.meta.rel)
        ops.append(Op(OpKind.PART, large.meta, start, end, number, large.upload_id))
    for op in reversed(ops):  # results arrive in any order
        crc = google_crc32c.value(data[op.start:op.end])
        plan.outcome(op, OpResult(0, Outcome.DONE, etag=f"e{op.part}", crc32c=crc))


def test_large_file_lifecycle(setup: Setup) -> None:
    plan, ledger, state, _ = setup
    data = os.urandom(260 * MiB)
    f = FileMeta("big", len(data), version="v1")
    plan.add([f])
    plan.open_uploads(8)
    start = plan.queues.meta.popleft()
    assert start.kind is OpKind.START
    plan.outcome(start, OpResult(0, Outcome.DONE, etag="u1", meta=f))
    assert state.uploads["big"]["upload_id"] == "u1"
    run_parts(plan, data, 64 * MiB)
    [fin] = list(plan.queues.meta)
    assert fin.kind is OpKind.FINALIZE and fin.upload_id == "u1"
    assert [p[0] for p in fin.parts] == list(range(1, len(fin.parts) + 1))
    assert sum(p[2] for p in fin.parts) == len(data)
    assert fin.crc32c == google_crc32c.value(data)
    plan.queues.meta.clear()
    plan.outcome(fin, OpResult(0, Outcome.DONE))
    assert "big" not in plan.queues.open and "big" not in state.uploads
    assert ledger.done_files == 1 and ledger.done_bytes == len(data)
    assert [f.rel for f in plan.deletes] == ["big"] and plan.empty() is False
    plan.flush_deletes(1000, final=True)
    assert [(f.rel, f.version) for f in plan.queues.meta[0].spent] == [("big", "v1")]


@pytest.mark.parametrize("right", [True, False])
def test_a_large_file_that_was_misread_is_not_completed(setup: Setup, right: bool) -> None:
    """The store compares the copy with what was sent, so a wrong byte read from the source went
    through, with its checksum, although the source lists one of its own."""
    plan, ledger, state, _ = setup
    data = os.urandom(257 * MiB)
    crc = google_crc32c.value(data) if right else 1
    f = FileMeta("big", len(data), version="v1", crc32c=crc)
    plan.add([f])
    for attempt in range(1 if right else MAX_TRIES + 1):
        plan.open_uploads(8)
        start = plan.queues.meta.pop()
        plan.outcome(start, OpResult(0, Outcome.DONE, etag=f"u{attempt}", meta=f))
        run_parts(plan, data, 64 * MiB)
        assert plan.queues.meta[-1].kind is (OpKind.FINALIZE if right else OpKind.ABORT)
        assert ledger.done_bytes == (len(data) if right else 0)
    if right:
        plan.outcome(plan.queues.meta[-1], OpResult(0, Outcome.DONE))
        assert (ledger.done_files, ledger.verified) == (1, 1)
    else:
        assert (ledger.counts["failed"], ledger.planned_files) == (1, 0)
        assert "CRC32C" in ledger.failures.first[0]["detail"]
        assert not state.uploads and not plan.deletes


def test_what_was_verified_is_what_the_destination_compared(setup: Setup) -> None:
    plan, ledger, _, _ = setup
    for crc, checks in ((None, True), (7, False), (7, True)):  # the first: copied in the store
        plan.route = replace(ROUTE, caps=replace(S3, checks=checks))
        plan.add([FileMeta(f"{crc}{checks}", 10, version="v")])
        plan.outcome(plan.queues.take(0, 1)[0], OpResult(0, Outcome.DONE, crc32c=crc))
    assert (ledger.done_files, ledger.verified) == (3, 1)


def test_a_large_file_that_shrank_is_copied_whole(setup: Setup) -> None:
    plan, ledger, state, _ = setup
    f, small = FileMeta("big", 300 * MiB, version="v1"), FileMeta("big", 5, version="v2")
    plan.add([f])
    plan.open_uploads(8)
    plan.outcome(plan.queues.meta.popleft(), OpResult(0, Outcome.DONE, meta=small))
    assert [op.file for op in queued(plan)] == [small]
    assert not plan.queues.meta and not plan.queues.open and not state.uploads  # none was opened
    assert (ledger.planned_files, ledger.planned_bytes) == (1, 5)


def test_a_file_that_changed_must_still_pass_the_filters(setup: Setup) -> None:
    """One that had grown past --max-size was copied all the same."""
    plan, ledger, _, src = setup
    plan.refused = lambda f: FILTERED if f.size > 400 * MiB else ""
    plan.add([FileMeta("a", 10, version="v1"), FileMeta("big", 300 * MiB, version="v1")])
    src.files["a"] = FileMeta("a", 500 * MiB, version="v2")
    [op] = queued(plan)
    plan.queues.take(0, 1)
    plan.outcome(op, OpResult(0, Outcome.CHANGED))
    plan.open_uploads(8)
    grown = FileMeta("big", 500 * MiB, version="v2")
    plan.outcome(plan.queues.meta.popleft(), OpResult(0, Outcome.DONE, etag="u1", meta=grown))
    assert [(op.kind, op.upload_id) for op in plan.queues.meta] == [(OpKind.ABORT, "u1")]
    assert (ledger.planned_files, ledger.planned_bytes, ledger.counts["special"]) == (0, 0, 2)
    assert ledger.summary(1.0)["status"] == "complete"  # nothing that was asked for is missing


def test_an_upload_opened_for_a_plan_that_is_gone_is_aborted(setup: Setup) -> None:
    plan, _, state, _ = setup
    f = FileMeta("big", 300 * MiB, version="v1")
    plan.add([f])
    plan.open_uploads(8)
    start = plan.queues.meta.popleft()
    plan.outcome(start, OpResult(0, Outcome.DONE, etag="u1", meta=f))
    plan.outcome(start, OpResult(0, Outcome.DONE, etag="u2", meta=f))  # it took over the first's
    assert plan.queues.open["big"].upload_id == "u1" and state.uploads["big"]["upload_id"] == "u1"
    assert [(op.kind, op.upload_id) for op in plan.queues.meta] == [(OpKind.ABORT, "u2")]


def test_uploads_that_wait_for_their_last_parts_do_not_hold_up_others(setup: Setup) -> None:
    """640 files of 17 GB: the first 16 were handed out in a moment, and then eight nodes
    waited for all of their parts before a 17th file was started."""
    plan, _, _, _ = setup
    plan.add([FileMeta(f"f{i}", GiB, version="v1") for i in range(4)])
    plan.open_uploads(2)
    starts = [plan.queues.meta.popleft() for _ in range(2)]
    assert not plan.queues.meta  # no more than the limit while those have bytes to send
    for n, op in enumerate(starts):
        plan.outcome(op, OpResult(0, Outcome.DONE, etag=f"u{n}", meta=op.file))
    plan.open_uploads(2)
    assert not plan.queues.meta
    while (large := plan.queues.largest()) is not None:  # hand out every part of both
        large.carve(512 * MiB, S3)
        plan.queues.reheap(large.meta.rel)
    plan.open_uploads(2)
    assert [op.kind for op in plan.queues.meta] == [OpKind.START, OpKind.START]


def test_a_part_that_keeps_failing_abandons_the_upload(setup: Setup) -> None:
    plan, ledger, state, _ = setup
    f = FileMeta("big", GiB, version="v1")
    plan.add([f])
    plan.open_uploads(8)
    plan.outcome(plan.queues.meta.popleft(), OpResult(0, Outcome.DONE, etag="u1", meta=f))
    large = plan.queues.largest()
    assert large is not None
    number, start, end = large.carve(64 * MiB, S3)
    op = Op(OpKind.PART, f, start, end, number, "u1")
    for _ in range(MAX_TRIES):
        plan.outcome(op, OpResult(0, Outcome.RETRY, "reset"))
        assert large.carve(64 * MiB, S3)[0] == number  # the same part comes back
    plan.outcome(op, OpResult(0, Outcome.RETRY, "reset"))
    assert "big" not in plan.queues.open and "big" not in state.uploads
    assert plan.queues.meta[-1].kind is OpKind.ABORT
    assert ledger.counts["failed"] == 1


def test_resume_keeps_finished_parts(setup: Setup) -> None:
    plan, _, state, _ = setup
    f = FileMeta("big", 300 * MiB, version="v1")
    state.upload_opened("big", "u1", f.size, "v1", (), crc=True)
    state.part_started("big", 1, 0, 100 * MiB)
    state.part_started("big", 2, 100 * MiB, 200 * MiB)
    state.part_done("big", 1, "e1", 7)
    plan.add([f])
    large = plan.queues.open["big"]
    assert large.upload_id == "u1" and large.offset == 200 * MiB
    assert large.done == {1: ("e1", 7)} and large.redo == [2]
    assert large.carve(64 * MiB, S3) == (2, 100 * MiB, 200 * MiB)


@pytest.mark.parametrize("change", [
    {"version": None}, {"version": "v2"}, {"size": 301 * MiB}, {"crc": False},
    {"made_with": "another storage class"}, {"parts": {"1": [0, 5], "3": [5, 9]}},
    {"parts": {"1": [0, 5], "2": [6, 9]}}, {"parts": {"1": [1, 5]}},
    {"parts": {"1": [0, 400 * MiB]}}])
def test_an_upload_that_does_not_fit_this_run_is_started_over(setup: Setup,
                                                              change: dict[str, Any]) -> None:
    """Parts of a file that gives no version were joined to parts of whatever it had become,
    and parts sent without checksums passed for checked ones."""
    plan, _, state, _ = setup
    state.upload_opened("big", "old", 300 * MiB, "v1", (), crc=True)
    state.part_started("big", 1, 0, 100 * MiB)
    state.uploads["big"] |= change
    version = None if change.get("version", 1) is None else "v1"
    plan.add([FileMeta("big", 300 * MiB, version=version)])
    assert [op.kind for op in plan.queues.meta] == [OpKind.ABORT] and plan.waiting


def test_an_upload_to_a_local_disk_is_started_over(tmp_path: Path) -> None:
    """Its parts went to the disk by range, which a power loss or a kernel crash can undo after
    they were recorded as done: a resumed run that kept them could place a file with holes."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "file:///d", {})
    route = replace(ROUTE, dst_ep="file:///d", dst_net=False)
    plan = Plan(route, cast(Any, Source()), state, Ledger(state), move=False, verify=True)
    state.upload_opened("big", "old", 300 * MiB, "v1", (), crc=True)
    state.part_started("big", 1, 0, 100 * MiB)
    state.part_done("big", 1, "e1", 7)
    plan.add([FileMeta("big", 300 * MiB, version="v1")])
    assert [op.kind for op in plan.queues.meta] == [OpKind.ABORT] and plan.waiting


def test_bytes_an_earlier_attempt_sent_are_counted_apart(setup: Setup) -> None:
    """They were in no count: a resumed run's progress stopped short of its end, and dropping
    the upload took them off what this run had copied."""
    plan, ledger, state, _ = setup
    state.upload_opened("big", "u1", 300 * MiB, "v1", (), crc=True)
    for n in (1, 2):
        state.part_started("big", n, (n - 1) * 100 * MiB, n * 100 * MiB)
        state.part_done("big", n, f"e{n}", 7)
    plan.add([FileMeta("big", 300 * MiB, version="v1")])
    assert (ledger.done_bytes, ledger.resumed_bytes) == (0, 200 * MiB)
    assert ledger.remaining_fraction() == pytest.approx(1 / 3, abs=0.01)
    large = plan.queues.open["big"]
    number, start, end = large.carve(100 * MiB, S3)
    part = Op(OpKind.PART, large.meta, start, end, number, "u1")
    plan.outcome(part, OpResult(0, Outcome.DONE, etag="e3", crc32c=7))
    assert (ledger.done_bytes, ledger.resumed_bytes) == (100 * MiB, 200 * MiB)
    assert ledger.summary(1.0)["bytes_resumed"] == 200 * MiB
    plan._drop(large, "failed", "no")
    assert (ledger.done_bytes, ledger.resumed_bytes) == (0, 0)


def test_stale_upload_is_aborted(setup: Setup) -> None:
    plan, _, state, _ = setup
    state.upload_opened("big", "old", 999, "v0", ())
    plan.add([FileMeta("big", 300 * MiB, version="v1")])
    assert plan.queues.meta[0].kind is OpKind.ABORT and plan.queues.meta[0].upload_id == "old"
    assert plan.waiting


def test_unclaimed_uploads_are_aborted(setup: Setup) -> None:
    plan, _, state, _ = setup
    state.upload_opened("gone", "u9", 999, "v0", ())
    state.upload_opened("elsewhere/x", "u8", 999, "v0", ())
    plan.covers = lambda rel, size: not rel.startswith("elsewhere/")
    plan.finish_earlier(1000)
    assert [op.upload_id for op in plan.queues.meta] == ["u9"]
    assert list(state.uploads) == ["elsewhere/x"]  # for a rerun without this run's filters


def test_an_abort_is_remembered_until_the_store_confirms_it(setup: Setup) -> None:
    """It was forgotten when it was sent, so one that failed left its parts stored for good."""
    plan, _, state, _ = setup
    state.upload_opened("gone", "u9", 999, "v0", ())
    plan.finish_earlier(1000)
    for _ in range(MAX_TRIES):
        op = plan.queues.meta.popleft()
        plan.outcome(op, OpResult(0, Outcome.RETRY))
        assert state.aborts == {"u9": "gone"}
    op = plan.queues.meta.popleft()
    plan.outcome(op, OpResult(0, Outcome.RETRY))
    assert not plan.queues.meta and state.aborts == {"u9": "gone"}  # for the next run
    plan.finish_earlier(1000)
    plan.outcome(plan.queues.meta.popleft(), OpResult(0, Outcome.DONE))
    assert state.aborts == {}


def test_a_move_deletes_what_an_earlier_attempt_had_copied(setup: Setup) -> None:
    """The listing finds those files the same on both sides, and so left their sources."""
    _, ledger, state, src = setup
    for rel in ("done", "again", "out/side", "kept"):
        state.spent(FileMeta(rel, 10, version="v1"))
    plan = Plan(ROUTE, cast(Any, src), state, ledger, move=True, verify=True,
                covers=lambda rel, size: not rel.startswith("out/"))
    plan.add([FileMeta("again", 10, version="v2")])  # its copy is no longer good
    assert not plan.queues.meta  # nothing goes before everything is listed
    plan.finish_earlier(1000)
    [op] = plan.queues.meta
    assert op.check and [(f.rel, f.version, f.size) for f in op.spent] == [
        ("done", "v1", 10), ("kept", "v1", 10)]
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("kept", "PermissionError"),)))
    assert set(state.deletes) == {"out/side", "kept"} and ledger.counts["deleted"] == 1


def test_a_delete_owed_for_a_copy_that_has_gone_is_settled(setup: Setup) -> None:
    """Its source was written again, and that copied: every rerun tried to delete the version
    that had gone, and said that it failed. A source still as it was is copied again by a run
    that lists it, and then deleted."""
    _, ledger, state, src = setup
    state.spent(FileMeta("c", 10, version="v1"))
    plan = Plan(ROUTE, cast(Any, src), state, ledger, move=True, verify=True)
    plan.finish_earlier(1000)
    [op] = plan.queues.meta
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("c", NO_COPY),)))
    assert state.deletes == {} and not ledger.failures.first and not ledger.counts["deleted"]


def test_a_copy_after_a_move_deletes_nothing(setup: Setup) -> None:
    _, ledger, state, src = setup
    state.spent(FileMeta("done", 10, version="v1"))
    plan = Plan(ROUTE, cast(Any, src), state, ledger, move=False, verify=True)
    plan.finish_earlier(1000)
    assert not plan.queues.meta and state.deletes


def test_deletes_go_out_in_batches(setup: Setup) -> None:
    plan, _, _, _ = setup
    plan.deletes = [FileMeta(f"f{i}", 1, version="v") for i in range(2500)]
    plan.flush_deletes(1000, final=False)
    assert [len(op.spent) for op in plan.queues.meta] == [1000, 1000]
    plan.flush_deletes(1000, final=True)
    assert [len(op.spent) for op in plan.queues.meta] == [1000, 1000, 500]


def test_a_mirrors_deletes_count_as_removed_and_what_stayed_says_why(setup: Setup) -> None:
    """Unlike a move's, which delete the sources it copied."""
    plan, ledger, _, _ = setup
    op = Op(OpKind.DELETE, spent=tuple(FileMeta(rel, 1, version="v") for rel in "abcd"),
            mirror=True)
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("b", STILL_THERE), ("c", "changed"))))
    assert ledger.counts["removed"] == 2 and ledger.counts["deleted"] == 0
    assert [r["rel"] for r in ledger.removed.first] == ["a", "d"]
    assert [(f["rel"], f["detail"]) for f in ledger.failures.first] == [
        ("c", "at the destination: changed")]
    plan.outcome(op, OpResult(0, Outcome.RETRY, "slow down"))
    assert plan.queues.meta.popleft() is op


@pytest.mark.parametrize("how", ["copy", "stream", "restore", "check", "pack"])
def test_what_waits_is_weighed_as_the_ledger_weighs_what_is_not_done(tmp_path: Path,
                                                                     how: str) -> None:
    """Units grow shorter as less waits to be sent than runs, the ledger's work left less the
    plan's. Weighed otherwise, a pack's small files, a restore or a stream count as running
    while they wait."""
    pack = MapJob("rayferry.shards:tar", "fn://rayferry.shards.tar", writes=True, gather="pack",
                  target=MiB, name="shard") if how == "pack" else None
    route = replace(ROUTE, caps=replace(S3, multipart=how != "stream"), map=pack,
                    job={"restore": "restore", "check": "check", "pack": "map"}.get(how, "copy"))
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger = Ledger(state)
    plan = Plan(route, cast(Any, None), state, ledger, move=False, verify=False)
    plan.add([FileMeta(f"f{i}", 10_000 * i, mtime=1000.0, version="v") for i in range(64)]
             + [FileMeta("big", 2 * CHECK_PIECE + 1, mtime=1000.0, version="v")])
    plan.all_listed()
    assert ledger.remaining() > 0 and plan.unsent() == pytest.approx(ledger.remaining())


def test_a_file_in_pieces_that_fails_takes_back_what_they_read_and_sends_no_more(
        tmp_path: Path) -> None:
    """Else what it read stays done, what is left of it waits, and the work that runs, the
    ledger's work left less the plan's, falls by about the whole file."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger = Ledger(state)
    plan = Plan(replace(ROUTE, job="check"), cast(Any, None), state, ledger, move=False,
                verify=False)
    plan.add([FileMeta("f", 2 * CHECK_PIECE + 5), FileMeta("g", 5)])  # f's last piece is g's size
    first, second = plan.queues.take(3, 2)
    plan.outcome(first, OpResult(0, Outcome.DONE))
    plan.outcome(second, OpResult(0, Outcome.CHANGED, "it grew"))
    assert ledger.counts["failed"] == 1 and [op.file.rel for op in queued(plan) if op.file] == ["g"]
    assert ledger.done_bytes == 0 and ledger.remaining() == plan.unsent() == 5 + OP_BYTES


def test_a_file_checked_and_found_different_is_no_longer_work_left(tmp_path: Path) -> None:
    """Its bytes stay in what was read, but not in what of the plan is done: else a check of
    files that all differ seems done halfway, and sends its slow units twice from then on."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    ledger = Ledger(state)
    plan = Plan(replace(ROUTE, job="check"), cast(Any, None), state, ledger, move=False,
                verify=False)
    plan.add([FileMeta(rel, 5) for rel in "abc"])
    [op] = plan.queues.take(0, 1)
    plan.outcome(op, OpResult(0, Outcome.DONE, "bytes differ"))
    assert ledger.counts["different"] == 1 and ledger.done_bytes == 5
    assert ledger.remaining() == plan.unsent() == 2 * (5 + OP_BYTES)
    assert ledger.remaining_fraction() == 1.0
