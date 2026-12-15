"""Loading scanned files into the plan."""

from types import SimpleNamespace
from typing import Any, cast

import pytest
from ray.exceptions import RayTaskError

from rayferry import listing
from rayferry.listing import Listing
from rayferry.meta import FileMeta
from rayferry.pack import LIMITS, Queues
from rayferry.scan import ScanConfig, Work, to_table


def test_shards_are_loaded_together_and_interleaved(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each shard is one contiguous key range. A 1 TB run read its million small files in key
    order, one range at a time, and S3 throttled that one hot range at ~2,500 reads/s;
    interleaved, consecutive files come from different ranges of the key space."""
    monkeypatch.setattr(listing.ray, "get", lambda refs: refs)  # tables stand in for refs
    added: list[FileMeta] = []
    plan = SimpleNamespace(queues=Queues(), add=lambda files, count: added.extend(files))
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0), cast(Any, plan),
                  cast(Any, None))
    hist = [(3, 30)] + [(0, 0)] * (len(LIMITS) - 1)
    lst.shards = [(to_table([FileMeta(f"{r}/{i}", 10) for i in range(3)]), hist) for r in "abc"]
    lst.step([], load=True)
    assert [f.rel for f in added] == ["a/0", "b/0", "c/0", "a/1", "b/1", "c/1",
                                      "a/2", "b/2", "c/2"]
    assert not lst.shards


def test_a_listing_started_before_preflight_is_listed_again_if_it_fails(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Between object stores the listing starts on any node while preflight runs; that node
    may turn out to lack access. Elsewhere a listing that fails after its retries stops the
    run, as it did before."""
    def fail(ref: Any) -> Any:
        raise RayTaskError("scan_task", "boom", PermissionError("denied"))

    monkeypatch.setattr(listing.ray, "get", fail)
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0), cast(Any, None),
                  cast(Any, None))
    work = Work(ranged=True)
    lst.adopt([(work, ("table", "info"))])
    assert lst.done("info") == ""
    assert lst.todo == [work]
    lst.todo.clear()
    lst.running["later"] = ("table", Work(lo="a", ranged=True))
    assert lst.done("later").startswith("listing failed")
