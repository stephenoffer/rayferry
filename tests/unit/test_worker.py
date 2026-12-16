"""Pacing inside a unit."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from rayferry import worker
from rayferry.backends.posixfs import Posix
from rayferry.meta import Classified, FileMeta, Kind, Op, OpKind, Spec
from rayferry.worker import Ctx, Meter, PhaseError, TokenBucket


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
    r = worker._execute(0, op, Ctx(cast(Any, None), src, dst, Meter()), TokenBucket(100.0, 1))
    assert {rel for rel, _ in r.kept} == {"lost", "cut"}
    assert sorted(p.name for p in (tmp_path / "s").iterdir()) == ["cut", "lost"]


def test_a_part_that_comes_back_short_is_not_written() -> None:
    """Stores that answer with fewer bytes than asked made a file with a hole in its middle."""
    written: list[bytes] = []
    src = SimpleNamespace(endpoint="s3://s", read=lambda *_: (b"half", {}),
                          classify=lambda exc: Classified(Kind.TRANSIENT))
    dst = SimpleNamespace(endpoint="s3://d", mpu_part=lambda *a: written.append(a[4]))
    x = Ctx(cast(Any, SimpleNamespace(verify=False)), cast(Any, src), cast(Any, dst), Meter())
    f = FileMeta("f", 100, version="v")
    with pytest.raises(PhaseError) as err:
        worker._part(0, Op(OpKind.PART, f, start=0, end=8, part=1, upload_id="u"), f, x)
    assert err.value.classified.kind is Kind.PRECONDITION and written == []


def test_a_throttled_request_does_not_count_against_the_node() -> None:
    """S3 asked a whole cluster to slow down, each node took it for a fault of its own, and
    all eight were paused at once: 255 units fell to 2 for ten seconds of a 70 s copy."""
    meter = Meter()
    meter.failed(PhaseError("c", "s3://b", Classified(Kind.THROTTLED), OSError("SlowDown")))
    assert meter.transient == 0 and meter.throttles == {("s3://b", "c"): 1}
    meter.failed(PhaseError("c", "s3://b", Classified(Kind.TRANSIENT), OSError("reset")))
    assert meter.transient == 1
