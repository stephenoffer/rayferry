"""Pacing inside a unit."""

import math
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import google_crc32c
import pytest

from rayferry import worker
from rayferry.backends.base import partly
from rayferry.backends.posixfs import Posix
from rayferry.meta import (
    AGAIN,
    Classified,
    FileMeta,
    Kind,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Scope,
    Spec,
    Stats,
)
from rayferry.worker import Ctx, Meter, Pace, PhaseError, TokenBucket, patiently

STORE = SimpleNamespace(dirs=False)  # an object store's capabilities, as these tests need them


def test_a_units_first_wave_starts_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ten threads at four op starts a second: all ten start now, as the unit's predicted
    time assumes, and only later starts are paced. A one-second burst held the last part of
    a one-wave unit back 1.5 s, stretching a 5 s unit by 30%."""
    def no_waiting(seconds: float) -> None:
        raise AssertionError(f"a first-wave op waited {seconds:.2f} s")

    monkeypatch.setattr(worker.time, "sleep", no_waiting)
    bucket = TokenBucket(4.0, threads=10)
    for _ in range(10):
        bucket.take()
    with pytest.raises(AssertionError):
        bucket.take()  # the eleventh is paced


class Clock:
    """time.monotonic and time.sleep without the waiting."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 100.0
        monkeypatch.setattr(worker.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(worker.time, "sleep", self.sleep)

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def test_bytes_are_paid_for_before_they_are_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Up to a second's worth ahead, so that the first reads start at once, and settled at
    the end, or every unit of a few seconds would go over the cap by a fifth."""
    clock = Clock(monkeypatch)
    pace, start, sent = Pace(10.0), clock.now, 0
    for size in (4, 4, 1, 30, 1, 8):
        pace.pay(size)
        sent += size
        assert sent <= 10.0 * (clock.now - start + 1) + 1e-9
        clock.now += 0.05  # the read itself
    pace.settle()
    assert clock.now - start == pytest.approx(sent / 10.0)
    assert pace.waited == pytest.approx(sent / 10.0 - 6 * 0.05)
    Pace(math.inf).pay(1 << 60)
    assert clock.now - start == pytest.approx(sent / 10.0)


def test_a_pause_is_not_saved_up(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Clock(monkeypatch)
    pace = Pace(10.0)
    clock.now += 60.0
    pace.pay(10)
    before = clock.now
    pace.pay(10)
    assert clock.now - before == pytest.approx(1.0)


def test_a_delete_for_an_earlier_attempt_looks_at_the_copies_first(tmp_path: Path) -> None:
    """Between the two attempts anything may have happened to them."""
    src, dst = Posix(Spec(str(tmp_path / "s"))), Posix(Spec(str(tmp_path / "d")))
    for side, files in (("s", {"ok": "1", "lost": "2", "cut": "33"}),
                        ("d", {"ok": "1", "cut": "3"})):
        (tmp_path / side).mkdir()
        for rel, text in files.items():
            (tmp_path / side / rel).write_text(text)
    spent = tuple(cast(FileMeta, src.head(rel)) for rel in ("ok", "lost", "cut"))
    op = Op(OpKind.DELETE, spent=spent, check=True)
    x = Ctx(cast(Any, None), src, dst, Meter(), Pace(math.inf))
    r = worker._execute(0, op, x, TokenBucket(100.0, 1))
    assert {rel for rel, _ in r.kept} == {"lost", "cut"}
    assert sorted(p.name for p in (tmp_path / "s").iterdir()) == ["cut", "lost"]


def partly_deleting(kind: Kind) -> tuple[Ctx, list[dict[str, str | None]]]:
    """A store whose first delete leaves b, and keeps c as changed."""
    asked: list[dict[str, str | None]] = []

    def delete(old: dict[str, str | None]) -> dict[str, str]:
        asked.append(dict(old))
        if len(asked) == 1:
            raise partly(TimeoutError("busy"), {"b": "2"}, {"c": "changed"})
        return {}

    src = SimpleNamespace(caps=STORE, endpoint="s3://s", delete=delete,
                          classify=lambda exc: Classified(kind, Scope.ENDPOINT))
    return Ctx(cast(Any, None), cast(Any, src), cast(Any, src), Meter(), Pace(math.inf)), asked


SPENT = tuple(FileMeta(rel, 1, version=v) for rel, v in (("a", "1"), ("b", "2"), ("c", "3")))


def test_a_delete_partly_done_tries_again_only_what_is_left(
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker, "retry_delay", lambda *_: 0.0)
    x, asked = partly_deleting(Kind.TRANSIENT)
    r = worker._delete(0, Op(OpKind.DELETE, spent=SPENT), x)
    assert asked == [{"a": "1", "b": "2", "c": "3"}, {"b": "2"}]
    assert r.kept == (("c", "changed"),) and x.meter.transient == 1
    assert x.meter.stats[("s3://s", "d", "")].s == 1  # what the store did delete, when it did


def test_what_a_store_throttled_goes_back_to_be_paced() -> None:
    """Retried inside the unit, 13 units held their keys for 18 s while S3's estimate fell from
    3,500 keys a second to 840: 100,000 deletes took 171 s."""
    x, asked = partly_deleting(Kind.THROTTLED)
    r = worker._delete(0, Op(OpKind.DELETE, spent=SPENT), x)
    assert asked == [{"a": "1", "b": "2", "c": "3"}]
    assert dict(r.kept) == {"b": AGAIN, "c": "changed"} and x.meter.throttled


def test_a_part_that_comes_back_short_is_not_written() -> None:
    """Stores that answer with fewer bytes than asked made a file with a hole in its middle."""
    written: list[bytes] = []
    src = SimpleNamespace(caps=STORE, endpoint="s3://s", read=lambda *_: (b"half", {}),
                          classify=lambda exc: Classified(Kind.TRANSIENT))
    dst = SimpleNamespace(caps=STORE, endpoint="s3://d", mpu_part=lambda *a: written.append(a[4]))
    x = Ctx(cast(Any, SimpleNamespace(verify=False)), cast(Any, src), cast(Any, dst), Meter(),
            Pace(math.inf))
    f = FileMeta("f", 100, version="v")
    with pytest.raises(PhaseError) as err:
        worker._part(0, Op(OpKind.PART, f, start=0, end=8, part=1, upload_id="u"), f, x)
    assert err.value.classified.kind is Kind.PRECONDITION and written == []


def failing(kind: Kind, retry_after: float | None = None, scope: Scope = Scope.OP) -> Ctx:
    """A worker's context whose source always fails this way."""
    def read(*_: Any) -> None:
        raise OSError("no")

    src = SimpleNamespace(caps=STORE, endpoint="s3://s", read=read,
                          classify=lambda exc: Classified(kind, scope, retry_after))
    unit = SimpleNamespace(verify=False, no_clobber=False, move=False)
    return Ctx(cast(Any, unit), cast(Any, src), cast(Any, SimpleNamespace(caps=STORE, endpoint="s3://d")),
               Meter(), Pace(math.inf))


def run(x: Ctx) -> Outcome:
    op = Op(OpKind.FILE, FileMeta("f", 5, version="v"))
    return worker._run_op(0, op, x, TokenBucket(math.inf, 1), threading.Event()).outcome


def test_failed_requests_are_attempts_and_throttles_are_the_stores(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Only successes were counted as requests, so 2 failures beside 10 of them made 20% and
    paused the node. And being throttled says nothing about the node."""
    clock = Clock(monkeypatch)
    x = failing(Kind.TRANSIENT)
    assert run(x) is Outcome.RETRY
    assert x.meter.requests == {("s3://s", "r"): worker.ATTEMPTS} and x.meter.transient == 8
    x = failing(Kind.THROTTLED)
    run(x)
    assert x.meter.transient == 0 and x.meter.requests == {("s3://s", "r"): worker.ATTEMPTS}
    assert list(x.meter.throttled) == [("s3://s", "r")]
    assert clock.now - 25 < x.meter.throttled["s3://s", "r"] <= clock.now  # when, the last time


def test_missing_credentials_are_the_nodes_fault_not_the_files(
        monkeypatch: pytest.MonkeyPatch) -> None:
    Clock(monkeypatch)
    assert run(failing(Kind.TRANSIENT, scope=Scope.NODE)) is Outcome.DENIED


def test_a_read_that_crawls_is_given_up_and_writes_nothing(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A connection that brought a few bytes now and then never timed out, and held its unit's
    CPUs and memory for as long as it liked. What it brings in the end must not be written: by
    then the file has been copied again, and may have changed."""
    monkeypatch.setattr(worker, "PATIENCE", 0.2)
    monkeypatch.setattr(worker, "LOOK", 0.02)
    let_go, written = threading.Event(), []

    def read(rel: str, *_: Any) -> tuple[bytes, dict[str, str]]:
        if rel.startswith("slow"):
            let_go.wait(30)
        return b"12345", {}

    src = SimpleNamespace(caps=STORE, endpoint="s3://s", read=read,
                          classify=lambda exc: Classified(Kind.TRANSIENT))
    dst = SimpleNamespace(caps=STORE, endpoint="s3://d", write=lambda rel, *_: written.append(rel))
    unit = SimpleNamespace(verify=False, no_clobber=False, move=False, threads=2)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))

    def outcomes(*names: str) -> list[Outcome]:
        ops = [Op(OpKind.FILE, FileMeta(name, 5, version="v")) for name in names]
        return [r.outcome for r in worker._results(ops, x, lambda i, op: worker._run_op(
            i, op, x, TokenBucket(math.inf, 2), threading.Event()))]

    before = set(threading.enumerate())
    assert outcomes("slow1", "a", "b") == [Outcome.RETRY, Outcome.DONE, Outcome.DONE]
    assert outcomes("slow2", "slow3", "c") == [Outcome.RETRY, Outcome.RETRY, Outcome.LOST]
    let_go.set()
    for thread in set(threading.enumerate()) - before:
        thread.join(10)
    assert sorted(written) == ["a", "b"]


def test_an_op_that_still_runs_is_never_reported_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two reads given up one after the other on the same thread counted as two stuck threads of
    two. The op on the other was copied again elsewhere while it went on writing here."""
    monkeypatch.setattr(worker, "PATIENCE", 0.2)
    monkeypatch.setattr(worker, "LOOK", 0.02)
    back, over = threading.Event(), threading.Event()
    waits = {"slow1": back, "slow2": over}  # the first thread comes back, and takes slow2

    def read(rel: str, *_: Any) -> tuple[bytes, dict[str, str]]:
        if rel in waits:
            threading.Timer(1.0, waits[rel].set).start()  # long after it was given up
            waits[rel].wait(30)
        return b"12345", {}

    src = SimpleNamespace(caps=STORE, endpoint="s3://s", read=read,
                          classify=lambda exc: Classified(Kind.TRANSIENT))
    dst = SimpleNamespace(caps=STORE, endpoint="s3://d",
                          write=lambda rel, *_: over.wait(30) if rel == "long" else None)
    unit = SimpleNamespace(verify=False, no_clobber=False, move=False, threads=2)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    ops = [Op(OpKind.FILE, FileMeta(name, 5, version="v")) for name in ("slow1", "long", "slow2")]
    results = worker._results(ops, x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 2), threading.Event()))
    assert [r.outcome for r in results] == [Outcome.RETRY, Outcome.DONE, Outcome.RETRY]


@pytest.mark.parametrize("there", [True, False])
@pytest.mark.parametrize("handler", [worker._copy, worker._rename])
def test_a_copy_that_did_not_find_its_source_looks_for_it(handler: Any, there: bool) -> None:
    """Azure says "not found" of a source it may not read, too. Such files counted as deleted
    meanwhile, and a run that had copied nothing ended as complete. So did a rename into a
    folder that someone had deleted."""
    def copy(*_: Any) -> None:
        raise FileNotFoundError("CannotVerifyCopySource")

    f = FileMeta("f", 5, version="v")
    src = SimpleNamespace(caps=STORE, endpoint="az://s", head=lambda rel: f if there else None)
    dst = SimpleNamespace(caps=STORE, endpoint="az://d", copy=copy, rename_from=copy,
                          classify=lambda exc: Classified(Kind.NOT_FOUND))
    x = Ctx(cast(Any, SimpleNamespace(no_clobber=False)), cast(Any, src), cast(Any, dst), Meter(),
            Pace(math.inf))
    with pytest.raises(PhaseError) as err:
        handler(0, Op(OpKind.COPY, f), f, x)
    assert err.value.classified.kind is (Kind.TRANSIENT if there else Kind.NOT_FOUND)


def test_what_the_destination_says_is_not_taken_for_the_source() -> None:
    """A folder missing at the destination counted as a source that kept changing, and a file
    that the store refused to replace, though asked to, as one that was there already."""
    def end(kind: Kind, op: Op, no_clobber: bool = False) -> Outcome:
        err = PhaseError("w", "s3://d", Classified(kind), OSError("no"))
        return worker._outcome(0, op, err, threading.Event(), no_clobber).outcome

    file, part = Op(OpKind.FILE), Op(OpKind.PART, upload_id="u")
    assert end(Kind.NOT_FOUND, file) is Outcome.RETRY
    assert end(Kind.NOT_FOUND, part) is Outcome.CHANGED  # the upload is gone: start another
    assert end(Kind.EXISTS, file, no_clobber=True) is Outcome.SKIPPED
    assert end(Kind.EXISTS, file) is Outcome.FAILED


def test_no_upload_is_opened_for_a_file_that_shrank() -> None:
    f = FileMeta("f", 1 << 30, version="v1")
    src = SimpleNamespace(caps=STORE, endpoint="s3://s",
                          head=lambda rel: FileMeta(rel, 5, version="v2"))
    x = Ctx(cast(Any, SimpleNamespace(verify=False)), cast(Any, src),
            cast(Any, SimpleNamespace(caps=STORE, endpoint="s3://d")), Meter(), Pace(math.inf))
    r = worker._start(0, Op(OpKind.START, f), f, x)
    assert (r.outcome, r.etag, r.meta) == (Outcome.DONE, None, FileMeta("f", 5, version="v2"))


def test_a_folder_that_cannot_be_synced_does_not_lose_what_was_done(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The whole unit counted as lost. Done again, its renames found no source, and the files
    they had moved were reported as deleted by someone else."""
    Clock(monkeypatch)

    def flush() -> None:
        raise OSError("no")

    b = SimpleNamespace(caps=STORE, endpoint="file:///d", flush=flush,
                        classify=lambda exc: Classified(Kind.PERMANENT))
    ops = [Op(kind) for kind in (OpKind.FILE, OpKind.RENAME, OpKind.PART, OpKind.FINALIZE)]
    results = [OpResult(i, Outcome.DONE) for i in range(4)]
    worker._settle(cast(Any, b), ops, results)
    assert [r.outcome for r in results] == [Outcome.RETRY, Outcome.DONE, Outcome.DONE,
                                            Outcome.RETRY]


def test_an_empty_object_keeps_its_attributes() -> None:
    """S3 listings have none and an empty file was not read, so its content type was lost."""
    reads, written = list[str](), dict[str, Any]()

    def read(rel: str, *_: Any) -> tuple[bytes, dict[str, str]]:
        reads.append(rel)
        return b"", {"content_type": "text/csv"}

    src = SimpleNamespace(caps=STORE, endpoint="s3://s", network=True, read=read)
    dst = SimpleNamespace(caps=STORE, endpoint="s3://d", network=True,
                          write=lambda rel, data, attrs, *_: written.update({rel: attrs}))
    unit = cast(Any, SimpleNamespace(verify=False, no_clobber=False, move=False))
    x = Ctx(unit, cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    listed = FileMeta("listed", 0, version="v", attrs=(("content_type", "a/b"),))
    for f in (FileMeta("bare", 0, version="v"), listed):
        worker._file(0, Op(OpKind.FILE, f), f, x)
    assert reads == ["bare"]
    assert written == {"bare": {"content_type": "text/csv"}, "listed": {"content_type": "a/b"}}


@pytest.mark.parametrize(("now", "kind"), [
    (None, Kind.NOT_FOUND), ("v2", Kind.PRECONDITION), ("v", None)])
def test_a_move_puts_a_copy_in_place_only_while_its_source_is_that_version(
        now: str | None, kind: Kind | None) -> None:
    """An empty file is not read, so nothing checked it: a unit thought lost wrote an old one
    over a newer copy, whose source the move had deleted."""
    written: list[str] = []
    f = FileMeta("f", 0, version="v")
    src = SimpleNamespace(caps=STORE, endpoint="file:///s", network=False,
                          head=lambda rel: None if now is None else FileMeta(rel, 0, version=now))
    dst = SimpleNamespace(caps=STORE, endpoint="file:///d", network=False,
                          write=lambda rel, *_: written.append(rel))
    unit = cast(Any, SimpleNamespace(verify=False, no_clobber=False, move=True))
    x = Ctx(unit, cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    if kind is None:
        worker._file(0, Op(OpKind.FILE, f), f, x)
        assert written == ["f"]
        return
    with pytest.raises(PhaseError) as err:
        worker._file(0, Op(OpKind.FILE, f), f, x)
    assert err.value.classified.kind is kind and written == []


def test_a_stream_that_was_misread_is_not_put_in_place() -> None:
    ends = list[str]()
    src = SimpleNamespace(caps=STORE, endpoint="gs://s", network=True,
                          read=lambda *_: (b"12345", {}))
    writer = SimpleNamespace(write=lambda data: None, commit=lambda no_clobber: ends.append("in"),
                             abort=lambda: ends.append("gone"))
    dst = SimpleNamespace(caps=STORE, endpoint="sftp://d", network=True,
                          open_write=lambda *_: writer)
    unit = cast(Any, SimpleNamespace(verify=True, no_clobber=False, move=False))
    x = Ctx(unit, cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    right = google_crc32c.value(b"12345")
    assert worker._stream(FileMeta("f", 5, version="v", crc32c=right), x) == right
    with pytest.raises(PhaseError, match="does not match"):
        worker._stream(FileMeta("f", 5, version="v", crc32c=right ^ 1), x)
    assert ends == ["in", "gone"]


def test_a_cancelled_unit_stops_between_its_ops(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its other files would be copied behind the back of a run that had moved on."""
    started, let_go = threading.Event(), threading.Event()
    ran: list[int] = []

    def op(i: int, _: Op) -> Any:
        ran.append(i)
        started.set()
        let_go.wait(30)

    def cancelled(futures: Any, timeout: float) -> Any:
        started.wait(30)
        threading.Timer(0.1, let_go.set).start()
        raise KeyboardInterrupt

    monkeypatch.setattr(worker, "wait", cancelled)
    x = failing(Kind.TRANSIENT)
    cast(Any, x.unit).threads = 1
    with pytest.raises(KeyboardInterrupt):
        worker._results([Op(OpKind.FILE, FileMeta(str(i), 5)) for i in range(50)], x, op)
    assert ran == [0]


@pytest.mark.parametrize("asked", [599.0, 3600.0])
def test_no_wait_outlasts_the_retry_window(monkeypatch: pytest.MonkeyPatch,
                                           asked: float) -> None:
    """A store that asked for an hour got it, with the unit's CPUs and memory held."""
    clock = Clock(monkeypatch)
    start = clock.now
    assert run(failing(Kind.THROTTLED, asked)) is Outcome.RETRY
    assert clock.now - start <= worker.RETRY_WINDOW
    start = clock.now
    with pytest.raises(OSError, match="no"):
        store = failing(Kind.THROTTLED, asked).src
        patiently(store, store.read, "f", 0, None, None)
    assert clock.now - start <= worker.RETRY_WINDOW


def test_a_throttled_request_does_not_count_against_the_node() -> None:
    """S3 asked a whole cluster to slow down, each node took it for a fault of its own, and
    all eight were paused at once: 255 units fell to 2 for ten seconds of a 70 s copy."""
    meter = Meter()
    meter.failed(PhaseError("c", "s3://b", Classified(Kind.THROTTLED), OSError("SlowDown")))
    assert meter.transient == 0 and list(meter.throttled) == [("s3://b", "c")]
    meter.failed(PhaseError("c", "s3://b", Classified(Kind.TRANSIENT), OSError("reset")))
    assert meter.transient == 1


def test_a_running_unit_tells_its_probe_what_it_finished(monkeypatch: pytest.MonkeyPatch) -> None:
    """Heard only as units ended, what a store served lagged what was sent by as long as a
    unit ran. Told as it goes, nothing is lost or told twice: the reports and what is left at
    the end make up all the unit did, and a throttle is told once."""
    monkeypatch.setattr(worker, "REPORT", 0.01)
    meter, told = Meter(), []
    probe = SimpleNamespace(heard=SimpleNamespace(remote=lambda *news: told.append(news)))
    key, slow = ("s3://src", "r", "binary||"), Classified(Kind.THROTTLED, Scope.ENDPOINT)
    with worker._reporting(meter, probe):
        for _ in range(50):
            meter.record(*key, 4096, 0.03, 0.001)
            time.sleep(0.002)
        meter.failed(PhaseError("r", "s3://src", slow, RuntimeError("SlowDown")))
        deadline = time.monotonic() + 5.0
        while not any(throttles for _, throttles in told) and time.monotonic() < deadline:
            time.sleep(0.01)
    rest = meter.news()[0].get(key, Stats())
    assert len(told) > 1 and all(stats or throttles for stats, throttles in told)
    assert sum(stats[key].n for stats, _ in told if key in stats) + rest.n == 50
    assert [k for _, throttles in told for k in throttles] == [("s3://src", "r")]
