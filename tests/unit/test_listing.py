"""Loading scanned files into the plan."""

from types import SimpleNamespace
from typing import Any, cast

import pytest
from ray.exceptions import ObjectLostError, RayTaskError

from rayferry import listing
from rayferry.backends.base import shown
from rayferry.ledger import Ledger
from rayferry.listing import Listing
from rayferry.meta import FileMeta
from rayferry.packer import LIMITS, Queues
from rayferry.scan import ScanConfig, ScanInfo, Work, to_table


def test_shards_are_loaded_together_and_interleaved(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each shard is one contiguous key range. A 1 TB run read its million small files in key
    order, one range at a time, and S3 throttled that one hot range at ~2,500 reads/s;
    interleaved, consecutive files come from different ranges of the key space."""
    monkeypatch.setattr(listing.ray, "get", lambda refs: refs)  # tables stand in for refs
    added: list[FileMeta] = []
    plan = SimpleNamespace(queues=Queues(), add=lambda files, count: added.extend(files))
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0), cast(Any, plan),
                  cast(Any, None))
    lst.shards = [shard(r, 3) for r in "abc"]
    monkeypatch.setattr(listing, "SLICE", 2)  # and no more of them at once than the run needs
    lst.step([])
    assert [f.rel for f in added] == ["a/0", "b/0", "c/0", "a/1", "b/1", "c/1"]
    assert [left[0] for _, left in lst.shards] == [1, 1, 1]
    lst.step([])
    assert [f.rel for f in added[6:]] == ["a/2", "b/2", "c/2"]
    assert not lst.shards


def test_a_deletes_files_are_loaded_only_as_its_deletes_run_low() -> None:
    """They wait as names, in no queue of sizes. Counted by those, they would all be loaded at
    once, and the driver would hold every file listed."""
    added: list[FileMeta] = []
    waiting = [listing.QUEUED_LOW]
    plan = SimpleNamespace(queues=Queues(), add=lambda files, count: added.extend(files),
                           to_delete=lambda: waiting[0])
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0, purge=True),
                  cast(Any, plan), cast(Any, None))
    lst.shards = [shard("a", 3)]
    lst.step([])
    assert not added
    waiting[0] = listing.QUEUED_LOW - 1
    lst.step([])
    assert [f.rel for f in added] == ["a/0", "a/1", "a/2"]


def shard(name: str, n: int) -> tuple[Any, list[int]]:
    return to_table([FileMeta(f"{name}/{i}", 10) for i in range(n)]), [n] + [0] * (len(LIMITS) - 1)


def test_listings_pause_while_enough_files_are_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing kept the listing from running ahead: all the files of a huge source, then, were
    held at once."""
    monkeypatch.setattr(listing, "READY", 10)
    monkeypatch.setattr(listing, "NodeAffinitySchedulingStrategy", lambda *_, **__: None)
    task = SimpleNamespace(remote=lambda *_: ("table", f"info{len(lst.running)}"))
    monkeypatch.setattr(listing, "scan_task", SimpleNamespace(options=lambda **_: task))
    queues = Queues()
    queues.count = [listing.QUEUED_LOW] * len(LIMITS)  # so that no shard is loaded
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0),
                  cast(Any, SimpleNamespace(queues=queues)), cast(Any, None))
    started = []
    for ready in (11, 6, 5, 10, 11):
        lst.shards, lst.todo = [shard("a", ready)], [Work()]
        lst.running.clear()
        lst.step([cast(Any, SimpleNamespace(id="n"))])
        started.append(len(lst.running))
    assert started == [0, 0, 1, 1, 0]


def test_a_run_with_nothing_to_copy_lists_wider(monkeypatch: pytest.MonkeyPatch) -> None:
    """A copy into a destination that had all 47,342 files ran at most four listings on its one
    node, and took 14 seconds to find there was nothing to do. While nothing waits to be
    copied, the listing is all a run does."""
    monkeypatch.setattr(listing, "NodeAffinitySchedulingStrategy", lambda *_, **__: None)
    task = SimpleNamespace(remote=lambda *_: ("table", f"info{len(lst.running)}"))
    monkeypatch.setattr(listing, "scan_task", SimpleNamespace(options=lambda **_: task))
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0),
                  cast(Any, SimpleNamespace(queues=Queues())), cast(Any, None))
    nodes = [cast(Any, SimpleNamespace(id=n)) for n in "ab"]
    for wide, started in ((False, 4), (True, 2 * listing.WIDE)):
        lst.running.clear()
        lst.todo = [Work() for _ in range(100)]
        lst.step(nodes, wide=wide)
        assert len(lst.running) == started
    lst.running.clear()
    lst.step(nodes, cpus=3, wide=True)  # and never more than --max-cpus leaves free
    assert len(lst.running) == 3


def test_a_listing_whose_files_are_lost_with_their_node_is_made_again(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """They stayed on the node that had listed them until they were needed. If it was lost
    before that, the run ended with an error."""
    info = ScanInfo(hist=[(1, 10)] + [(0, 0)] * (len(LIMITS) - 1), work=[Work(lo="more")])

    def get(ref: Any) -> Any:
        if ref == "table":
            raise ObjectLostError("0" * 56, None, "")
        return info

    monkeypatch.setattr(listing.ray, "get", get)
    ledger = Ledger(cast(Any, None))
    lst = Listing(cast(Any, None), cast(Any, None), ScanConfig("always", 0), cast(Any, None),
                  ledger)
    lst.running["info"] = ("table", work := Work(ranged=True))
    assert lst.done("info") == ""
    assert lst.todo == [work] and not lst.shards and not ledger.planned_files


def test_names_to_copy_that_no_listing_finds_are_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    """A typing mistake in --files-from went unnoticed: the run was complete without the file.
    The last of these names no store takes, so that no listing is asked for it."""
    found = {"one": ["a"], "two": ["b/c"], "two again": ["b/c"]}  # each from a task of its own
    monkeypatch.setattr(listing.ray, "get", lambda ref: ScanInfo(found=found[ref]))
    ledger = Ledger(cast(Any, None))
    cfg = ScanConfig("always", 0, dry_run=True, files=frozenset({"a", "b/c", "b/typo", "z\udcff"}))
    lst = Listing(cast(Any, None), cast(Any, None), cfg, cast(Any, None), ledger)
    for ref in found:
        lst.running[ref] = (None, Work())
        assert lst.done(ref) == ""
    lst.report_unseen()
    assert ledger.counts["vanished"] == 2 and not ledger.counts["failed"]
    assert [f["rel"] for f in ledger.failures.first] == ["b/typo", shown("z\udcff")]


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
