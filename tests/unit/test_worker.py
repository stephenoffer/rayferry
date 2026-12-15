"""Pacing inside a unit."""

import pytest

from rayferry import worker
from rayferry.worker import TokenBucket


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
