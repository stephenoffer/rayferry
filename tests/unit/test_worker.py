"""Pacing inside a unit."""

import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from rayferry import worker
from rayferry.backends.posixfs import Posix
from rayferry.meta import Classified, FileMeta, Kind, Op, OpKind, Spec
from rayferry.worker import Ctx, Meter, Pace, PhaseError, TokenBucket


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


def test_a_part_that_comes_back_short_is_not_written() -> None:
    """Stores that answer with fewer bytes than asked made a file with a hole in its middle."""
    written: list[bytes] = []
    src = SimpleNamespace(endpoint="s3://s", read=lambda *_: (b"half", {}),
                          classify=lambda exc: Classified(Kind.TRANSIENT))
    dst = SimpleNamespace(endpoint="s3://d", mpu_part=lambda *a: written.append(a[4]))
    x = Ctx(cast(Any, SimpleNamespace(verify=False)), cast(Any, src), cast(Any, dst), Meter(),
            Pace(math.inf))
    f = FileMeta("f", 100, version="v")
    with pytest.raises(PhaseError) as err:
        worker._part(0, Op(OpKind.PART, f, start=0, end=8, part=1, upload_id="u"), f, x)
    assert err.value.classified.kind is Kind.PRECONDITION and written == []
