"""Bookkeeping and learning in the dispatcher (no Ray needed: only its pure parts run)."""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from ray.exceptions import NodeDiedError, RayTaskError, TaskCancelledError, WorkerCrashedError

from rayferry import _list_first, _preflight, _start_probes, cluster, dispatch, scan, transfer
from rayferry.cluster import Node
from rayferry.control import SHORT, Resource, Signal
from rayferry.dispatch import Dispatcher, Flight
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, OpKind, OpResult, Outcome, Spec, Stats
from rayferry.model import Model
from rayferry.packer import RANGE, Candidate, Route, alignment
from rayferry.plan import Plan
from rayferry.probe import Counters, Preflight
from rayferry.roots import RootLost
from rayferry.scan import ScanConfig
from rayferry.state import State
from tests.unit.test_pack import POSIX
from tests.unit.test_plan import ROUTE, Source

EP = "file:///data|w|bytes"


def test_finished_units_leave_no_demand_behind() -> None:
    """Units finishing in another order than they started must not leave a rounding residue:
    alignment() lets a unit past a full endpoint only when nothing else uses it."""
    d = cast(Any, object.__new__(Dispatcher))
    d.ep_used, d.ep_users, d.capped = {}, {}, ""
    node = Node(id="n", cpu=8, ray_mem=1e9, probe=None, res={}, limit=8)
    rates = [0.1, 0.2, 0.7, 1 / 3, 2 / 3, 3e8 / 7, 1.1e9 / 3]
    flights = [Flight(cast(Any, SimpleNamespace(num_cpus=1.0, memory=1)),
                      cast(Any, SimpleNamespace(demand={EP: r, "rx": r})), 0.0)
               for r in rates]
    for f in flights:
        d._hold(f, node, 1)
    for f in reversed(flights):
        d._hold(f, node, -1)
    assert d.ep_used[EP] == 0.0 and node.demand["rx"] == 0.0
    big = cast(Any, SimpleNamespace(demand={EP: 5e8}))  # more than the endpoint's capacity
    assert alignment(big, {EP: 1e8}, d.ep_used) is not None


def test_every_finished_unit_teaches_the_model() -> None:
    """A full cluster, the aim, sends almost every unit while its limits are busy. The model
    once learned only from units sent into idle limits, so it stopped learning a few seconds
    in and kept predicting tiny reads 1.5x too slow for the rest of a 1 TB run."""
    d, node = learner()
    key = ("s3://src", "r", "binary||")
    for seconds in [0.03] + [0.01] * 9:  # the first unit is slow, the rest are not
        d._learn(result({key: ops(seconds)}), node, 0.0)
    assert d.model.params(*key).time(4096) < 0.015


def test_the_signal_compares_ops_with_the_model_before_it_learns_them() -> None:
    """Measured against a model that already holds them, slow ops would always look on time."""
    d, node = learner()
    d.ep_sig[("s3://src", "r")] = sig = Signal()
    d._learn(result({("s3://src", "r", "binary||"): ops(0.06)}), node, 0.0)
    sig.tick()
    assert sig.short > 1.5  # 60 ms against the prior's ~30 ms


def test_what_running_units_told_is_heard_before_they_end(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Heard only as units of 5 s ended, a store's served requests lagged what had been sent
    by those 5 s. What units told their node's probe comes with its counters; what is left
    comes as a unit ends, and only that: counted again, a store would seem to serve more than
    it did. The model learns from all of it, and the node's signal hears the whole unit as it
    ends: a second of a compaction's reads alone cut its card's idle direction."""
    d, node = learner()
    key, ep = ("s3://src", "r", "binary||"), ("s3://src", "r")
    d.ep_sig[ep] = sig = Signal()
    d.ep_res, d.nodes = {"s3://src|r|bytes": Resource(1e9)}, {"n": node}
    told = Counters(1.0, 0, 0, 0, 0, 0.0, 0, 0, 1 << 30, 0, 0, {key: ops(0.03, 50)}, {ep: 0.5})
    node.pending, node.probe = "asked", SimpleNamespace(
        counters=SimpleNamespace(remote=lambda: "asked again"))
    monkeypatch.setattr(dispatch.ray, "wait", lambda refs, **_: (refs, []))
    monkeypatch.setattr(dispatch.ray, "get", lambda ref: told)
    d._read_counters()
    sig.tick()
    node.sig.tick()
    assert sig.recent == 50 and d.throttled == {ep} and node.pending == "asked again"
    assert node.sig.recent == 0
    assert d.ep_moved["s3://src|r|bytes"] == node.carried["rx"] == 50 * 4096
    d._learn(result({key: ops(0.03, 80)}, fresh={key: ops(0.03, 30)}), node, 0.0)
    sig.tick()
    node.sig.tick()
    assert sig.recent == pytest.approx(50 * (1 - SHORT) + 30) and node.sig.recent == 80
    assert d.ep_moved["s3://src|r|bytes"] == 80 * 4096
    assert d.model.stats[key].n == 80


def test_throttles_from_before_the_last_cut_are_ignored() -> None:
    """That cut answered them: units report only when they finish, and late reports compounded
    it. But one throttled after the cut counts, even in a unit sent before: the store still
    refuses requests, and a long unit's reports were all thrown away."""
    d, node = learner()
    now = time.monotonic()
    d.cut_at["s3://src|r|ops"] = now - 10.0
    d._learn(result({}, throttles={("s3://src", "r"): 20.0}), node, now - 30.0)
    assert d.throttled == set()
    d._learn(result({}, throttles={("s3://src", "r"): 5.0}), node, now - 30.0)
    assert d.throttled == {("s3://src", "r")}


def test_a_paused_node_is_judged_by_units_sent_since() -> None:
    d, node = learner()
    node.breaker.record(0.0, 100, 50)
    sent_before, sent_after = node.breaker.until - 1, node.breaker.until + 1
    failing = result({})
    failing.requests, failing.transient = {("s3://src", "r"): 10}, 9
    d._learn(failing, node, sent_before)
    assert node.ops == node.errors == 0
    d._learn(failing, node, sent_after)
    assert (node.ops, node.errors) == (10, 9)


def test_an_estimate_that_holds_work_back_is_binding() -> None:
    """Two units of 218 reads/s fill 436 of a 560 estimate (78%) and a third does not fit:
    use never reached the 85% an estimate needs to grow, and a 1 TB run idled 6 of 8 nodes
    for ten minutes. Holding work back is what binding means."""
    key = "s3://src|r|ops"
    d, node = learner()
    d.ep_res, d.ep_used, d.blocked = {key: Resource(560.0)}, {key: 436.0}, set()
    d.listing.busy = True  # far from the end: more is listed yet
    d._candidates = lambda n: [SimpleNamespace(queue=0, demand={key: 218.0}, memory=1,
                                               threads=1)]
    assert d._choose(node, 0.0) is None
    assert d.blocked == {key}


@pytest.mark.parametrize(("held", "used", "full"), [
    (1.0, {"rx": 1.7e9, "cpu": 1.0}, {"rx"}),  # its card's estimate has no room for 0.2 GB/s
    (31.8, {"rx": 1e8, "cpu": 1.0}, {"cpu"}),  # its card has, but it holds every CPU
])
def test_a_node_refuses_a_unit_an_estimate_has_no_room_for_and_marks_it(
        held: float, used: dict[str, float], full: set[str]) -> None:
    """A unit holds the CPUs it uses; the node's card and disks are held to their estimates
    as a store's are, and an estimate that refuses a unit is one that holds work back."""
    d, _ = learner()
    d.ep_res, d.ep_used, d.blocked = {}, {}, set()
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            Preflight(ok=True, cpu_limit=32.0, nic_bps=2e9, mem_limit=10**11))
    node.held, node.running, node.demand = held, 5, dict(used)
    d._candidates = lambda n: [SimpleNamespace(queue=0, demand={"rx": 2e8, "cpu": 0.5},
                                               memory=1, threads=1)]
    assert d._choose(node, 0.0) is None
    assert node.blocked == full


def test_requests_served_are_counted_where_they_are_timed() -> None:
    """A copy inside the store asks both ends, but only the destination's request is timed:
    counted at the source, nothing would ever be served there."""
    d, _ = learner()
    d.ep_sig = {("s3://src", "r"): Signal(), ("s3://dst", "w"): Signal()}
    for _ in range(40):
        d.ep_sig[("s3://dst", "w")].add(1.0, 1.0, 100)
        for sig in d.ep_sig.values():
            sig.tick()
    d.ep_sig[("s3://src", "w")] = Signal()
    d.route = SimpleNamespace(src_ep="s3://src", dst_ep="s3://dst", copy=False)
    assert d._served("s3://dst", "w") == pytest.approx(100, rel=0.01)
    assert d._served("s3://src", "r") == 0.0
    d.route.copy = True
    assert d._served("s3://src", "r") == pytest.approx(100, rel=0.01)
    assert d._served("s3://src", "w") == 0.0  # a move's deletes there are timed there


def slowed(ep: str, side: str, used: dict[str, float], moved: float = 0.0) -> Any:
    """A dispatcher whose work against one endpoint, with no estimates yet, has just slowed down
    with no node estimate full, after units reported `moved` bytes there in the last second."""
    d, _ = learner()
    d.ep_moved = {f"{ep}|{side}|bytes": moved}
    sig = Signal()
    for _ in range(20):  # warm, at the model's pace
        sig.add(1.0, 1.0, 100)
        sig.tick()
    sig.add(3.0, 1.0, 100)  # then three times slower
    d.ep_sig, d.route, d.blocked = {(ep, side): sig}, SimpleNamespace(dst_ep=ep, copy=False), set()
    d.ep_res = {f"{ep}|{side}|{k}": Resource(math.inf, floor=1.0) for k in ("ops", "bytes")}
    d.ep_used = {f"{ep}|{side}|{k}": v for k, v in used.items()}
    d.ep_users = dict.fromkeys(d.ep_used, 16)
    d._step_endpoints(0.0, 1.0, binding=False)
    return d


def test_a_slowdown_of_large_writes_limits_bytes_not_requests() -> None:
    """Sixteen units writing 64 MiB pieces to a local disk, 7 requests a second: setting the
    disk's request rate from them held the small files after them to one unit at a time."""
    d = slowed("file:///data", "w", {"ops": 7.0, "bytes": 7.0 * 2**26})
    assert math.isinf(d.ep_res["file:///data|w|ops"].cap)
    assert d.ep_res["file:///data|w|bytes"].cap == pytest.approx(0.85 * 7.0 * 2**26)


def test_a_slowdown_of_small_writes_limits_requests_not_bytes() -> None:
    d = slowed("s3://dst", "w", {"ops": 2000.0, "bytes": 2000.0 * 2**16})
    assert d.ep_res["s3://dst|w|ops"].cap == pytest.approx(0.85 * 2000.0)
    assert math.isinf(d.ep_res["s3://dst|w|bytes"].cap)


def test_a_stores_first_byte_estimate_is_no_less_than_what_units_moved_there() -> None:
    """Eight nodes' cards were full, and the slowdown was blamed on the source bucket, whose
    estimate went from 11.7 to 7.5 GB/s in 16 s, 60% of the cards: no counter stopped it. The
    bytes units report moving to a store are its counter."""
    d = slowed("s3://dst", "w", {"ops": 7.0, "bytes": 7.0 * 2**26}, moved=8.0 * 2**26)
    assert d.ep_res["s3://dst|w|bytes"].cap == 8.0 * 2**26
    assert not d.ep_moved  # counted once


def test_a_nodes_own_disk_gets_no_store_estimates(tmp_path: Path) -> None:
    """S3 to each node's NVMe disk: the disk was every node's disk_w estimate, with a counter,
    and also a store's, without one. A full card's slowdown was blamed on the second, which was
    cut to 0.83 GB/s while the node held 18.6 of 32 CPUs. A node's own disk is its disk_w."""
    route = Route("s3://a", "file:///data", True, False, False, False, False, POSIX)
    src, dst = (cast(Any, SimpleNamespace(spec=Spec(u), caps=POSIX))
                for u in ("s3://a", "file:///data"))
    state = State(Spec(str(tmp_path / "state")), "s3://a", "file:///data", {})
    d = Dispatcher(src, dst, route, ScanConfig("always", 0), state, Model(), False, False, None)
    assert sorted(d.ep_res) == ["s3://a|r|bytes", "s3://a|r|ops"]
    assert ("file:///data", "w") in d.ep_sig  # its slowdowns are still measured
    d._step_endpoints(0.0, 1.0, binding=False)


def test_a_card_its_counter_shows_full_explains_a_slowdown(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """The card's estimate had grown past the card, so with the card full nothing on the node
    looked binding, and the slowdown was blamed on a store. A counter at 85% of it is enough."""
    d, _ = learner()
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    d.nodes = {"n": node}
    full = 0.9 * node.res["rx"].cap
    monkeypatch.setattr(node, "measured", lambda dt: {"rx": full})
    assert d._step_nodes(0.0, 1.0)
    monkeypatch.setattr(node, "measured", lambda dt: {"rx": 0.5 * full})
    assert not d._step_nodes(1.0, 1.0)


def test_a_lost_node_gets_no_more_work_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Waiting for the next look at the cluster, up to 5 s, sent it every unit in the queue."""
    d, node = learner()
    d.nodes, d.rejected = {"n": node}, {}
    monkeypatch.setattr(dispatch.ray, "kill", lambda probe: None)
    assert not d.lost(node, WorkerCrashedError()) and node.alive
    assert d.lost(node, NodeDiedError("n died")) and not node.alive and "n" in d.nodes
    unmounted = RayTaskError("f", "tb", RootLost("no mount")).as_instanceof_cause()
    assert d.lost(node, unmounted) and d.lost(node, unmounted)  # each of its units says so
    assert d.nodes == {} and "n" in d.rejected  # checked again later


def judge(d: Any, node: Node, *outcomes: Outcome) -> None:
    d._judge(SimpleNamespace(results=[OpResult(i, o, f"why{i}")
                                      for i, o in enumerate(outcomes)]), node)


def test_a_node_whose_credentials_expired_gets_no_more_work(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Each of 200 files went through all of its retries first: 586 s and 5,780 requests."""
    d, node = learner()
    d.nodes, d.rejected, d.given_up, d.stopping, d.dropped = {"n": node}, {}, 0, "", ""
    clock = SimpleNamespace(now=5000.0)
    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock.now)
    monkeypatch.setattr(dispatch.ray, "kill", lambda probe: None)
    judge(d, node, Outcome.DENIED, Outcome.DENIED)
    assert "n" in d.nodes  # what issues them may be away for a moment, and for every node
    node.breaker.record(clock.now, 8, 8)  # one op's tries, too few to pause a node otherwise
    assert not node.breaker.allows(clock.now, 0)
    for works in (Outcome.DONE, Outcome.SKIPPED):  # they are back
        clock.now += dispatch.DENIED + 1
        judge(d, node, Outcome.DENIED, works)
        judge(d, node, Outcome.DENIED, Outcome.DENIED)
        assert "n" in d.nodes
    clock.now += dispatch.DENIED + 1
    judge(d, node, Outcome.DENIED, Outcome.DENIED)
    assert d.nodes == {} and "n" in d.rejected  # checked again later
    assert "credentials" in d.dropped and "why0" in d.dropped


def test_a_run_in_which_nothing_works_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    """A store that answered every request with an error was asked 6,400 times over ten minutes,
    and the run then ended as if it had finished."""
    d, node = learner()
    d.nodes, d.given_up, d.failing, d.stopping = {"n": node}, 0, 0.0, ""
    clock = SimpleNamespace(now=5000.0)  # a long listing came first, and says nothing
    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock.now)
    judge(d, node, *[Outcome.RETRY] * dispatch.GIVEN_UP)
    clock.now += dispatch.HOPELESS - 1
    judge(d, node, Outcome.RETRY)
    assert not d.stopping  # it may be a short outage
    judge(d, node, Outcome.DONE, Outcome.RETRY)
    for _ in range(2):  # files closed to us say nothing about the others
        judge(d, node, *[Outcome.FAILED] * 100)
        clock.now += dispatch.HOPELESS + 1
    judge(d, node, *[Outcome.RETRY] * dispatch.GIVEN_UP)
    assert not d.stopping
    clock.now += dispatch.HOPELESS + 1
    judge(d, node, Outcome.RETRY)
    assert "nothing has worked for 5 minutes" in d.stopping and "why0" in d.stopping


def test_max_cpus_caps_each_nodes_share(monkeypatch: pytest.MonkeyPatch) -> None:
    """--max-cpus 16 on two idle 32-CPU nodes: each may hold 8, leaving the rest free."""
    d, _ = learner()
    d.max_cpus, d.lost_since = 16.0, 0.0
    monkeypatch.setattr(dispatch.ray, "cluster_resources", lambda: {"CPU": 64.0})
    monkeypatch.setattr(dispatch.ray, "available_resources", lambda: {"CPU": 64.0})
    d.nodes = {n: Node(id=n, cpu=32, ray_mem=1e9, probe=None, res={}, limit=32) for n in "ab"}
    d._share()
    assert [n.limit for n in d.nodes.values()] == [8.0, 8.0]


def test_a_copy_ends_without_waiting_for_a_unit_whose_twin_is_done() -> None:
    """One copy request hung for 50 s. Its unit's twin had long finished the work, yet the run
    waited for the request: 63 s for a copy that takes 18."""
    d, _ = learner()
    d.listing = SimpleNamespace(busy=False, running={})
    d.plan, d.stopping = SimpleNamespace(empty=lambda: True, all_listed=lambda cpus: None), ""
    stuck = Flight(cast(Any, None), cast(Any, None), 0.0)
    d.flights = {"ref": stuck}
    d.cfg = SimpleNamespace(dst_dirs=False)
    assert not d._over()  # nobody has done its work yet
    stuck.done = True
    assert d._over()
    d.cfg.dst_dirs = True  # killed there, it could leave its temporary file behind
    assert not d._over()
    d.flights = {}
    assert d._over()
    d.listing = SimpleNamespace(busy=True, running={"scan": None})
    assert not d._over()
    d.stopping = "interrupted"  # a listing writes nothing: close() ends it
    assert d._over()


def test_a_run_ends_by_stopping_beaten_units_but_not_the_probes(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A sync still needs its nodes after the run, to list and delete at the destination."""
    nodes = Nodes(monkeypatch, {"a": OK})
    d, _ = learner()
    d.nodes, d.joining = {"a": SimpleNamespace(probe=nodes.probe("a"), alive=True, cpu=8)}, {}
    d.listing, d.phases = SimpleNamespace(busy=False, open=False, running={}, todo=[]), {}
    d.started = 0.0
    d.plan, d.stopping = SimpleNamespace(empty=lambda: True, all_listed=lambda cpus: None), ""
    d.cfg = SimpleNamespace(dst_dirs=False, dry_run=False)
    beaten = Flight(cast(Any, None), cast(Any, None), 0.0)
    beaten.done = True
    d.flights = {"beaten": beaten}
    for step in ("_tick", "_speculate", "_overdue", "_fill"):
        monkeypatch.setattr(d, step, lambda now: None)
    monkeypatch.setattr(d, "_list", lambda: None)
    d.run([])
    assert nodes.cancelled == ["beaten"] and not d.flights and not nodes.killed
    assert set(d.phases) == {"list", "copy"}


def test_progress_is_reported_once_a_second_and_at_the_end(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A copy that took less than a second reported only its beginning, with nothing done."""
    clock, told = SimpleNamespace(now=100.0), list[Any]()
    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock.now)
    d, _ = learner()
    d.started, d.told, d.progress = 100.0, 0.0, told.append
    d.ledger = SimpleNamespace(progress=lambda t, listing: (t, listing))
    d.listing = SimpleNamespace(open=True)
    d.tell()
    clock.now = 100.5
    d.tell()
    d.listing.open = False
    d.tell(last=True)
    assert told == [(0.0, True), (0.5, False)]


def test_a_move_deletes_its_last_sources_past_a_beaten_unit(tmp_path: Path) -> None:
    """The last deletes are sent once no copy is out. A hung unit whose twin had finished
    counted as work, so a move waited for it, and never sent them if it did not return. And
    deletes out counted as work: a move's last 885 waited 13 s on the batches before them."""
    d, _ = learner()
    state = State(Spec(str(tmp_path)), "s3://a", "s3://b", {})
    d.plan = Plan(ROUTE, cast(Any, Source()), state, Ledger(state), move=True, verify=True)
    d.plan.deletes = [FileMeta("a", 1, version="v1")]
    d.listing, d.nodes = SimpleNamespace(busy=False, running={}), {}
    d.src, d.claimed = SimpleNamespace(caps=SimpleNamespace(delete_batch=1000)), True
    d.route = ROUTE
    d.cfg, d.stopping = SimpleNamespace(dst_dirs=False, purge=False), ""
    copy = SimpleNamespace(ops=[SimpleNamespace(kind=OpKind.COPY)])
    late = Flight(cast(Any, copy), cast(Any, None), 0.0)
    deletes = SimpleNamespace(ops=[SimpleNamespace(kind=OpKind.DELETE)])
    d.flights = {"ref": late, "deletes": Flight(cast(Any, deletes), cast(Any, None), 0.0)}
    d._fill(0.0)
    assert not d.plan.queues.meta  # its work is not done: it may still need a source
    late.done = True
    d._fill(0.0)
    [delete] = d.plan.queues.meta
    assert delete.kind is OpKind.DELETE and [f.rel for f in delete.spent] == ["a"]
    assert not d._over()  # the delete itself is still to do


def test_early_units_are_short() -> None:
    """Until units report, the model is a guess: a copy prior ten times too fast once packed
    hundreds of 4 s copies into units sized for 5 s, and they ran for 45. Parts stay short
    until a unit of them has ended: copies inside S3 of huge files, all 14 s long, had none
    ended when exploring stopped, and the next unit held 61 GB and ran past all the others."""
    d, _ = learner()
    d.explore_until = 0.0  # nothing sent yet
    assert d._target() == 1.0
    d.explore_until, d.listing = -1.0, SimpleNamespace(busy=True)  # exploring is over
    assert d._target() == dispatch.TARGET
    assert d._target(parts=True) == 1.0
    d.model.unit_done(RANGE, 1.0, 14.0)
    assert d._target(parts=True) == dispatch.TARGET


@pytest.mark.parametrize(("unsent", "target", "parts"), [
    (60.0, dispatch.TARGET, dispatch.TARGET),  # more waits than runs
    (20.0, dispatch.TARGET / 4, dispatch.TARGET),  # 20 wait, 80 run
    (1.0, 0.5, dispatch.TARGET * 0.5),  # 1 waits, 99 run, and 5% of the work is not done
])
def test_the_last_units_sent_are_shorter(unsent: float, target: float, parts: float) -> None:
    """A function's last units of large files ran 20 s, sent with half the work not done, with
    eight nodes idle for most of that. Parts are alike, and shorter ones each wait as long
    for the store: theirs shrink over the last 10% of the work."""
    d, _ = learner()
    d.explore_until, d.listing = -1.0, SimpleNamespace(busy=False)
    d.model.unit_done(RANGE, 1.0, 1.0)  # parts have ended, as they would have by then
    d.plan = SimpleNamespace(unsent=lambda: unsent)
    d.ledger = SimpleNamespace(remaining=lambda: 100.0, remaining_fraction=lambda: 0.05 if (
        unsent == 1.0) else 1.0)
    assert d._target() == pytest.approx(target)
    assert d._target(parts=True) == pytest.approx(parts)


def test_work_left_is_the_seconds_a_queue_needs_of_what_it_needs_most() -> None:
    """Counted in bytes, units of large files that filled an 8-CPU node's card were sent ahead
    of tiny files' that needed its CPUs, and those ran last with the card idle."""
    d, node = learner()
    node.res = {"rx": Resource(1.5e9), "tx": Resource(1.5e9), "cpu": Resource(10.0)}
    d.plan = SimpleNamespace(queues=SimpleNamespace(count=[1000, 0, 0, 30], open={}),
                             waiting_bytes=0, streams=deque([1, 2, 3]))
    tiny = Candidate(0, 100, 32, 5.0, {"cpu": 1.0, "rx": 2e6, "tx": 2e6}, 0)
    large = Candidate(3, 10, 10, 5.0, {"cpu": 0.2, "rx": 3e8, "tx": 3e8}, 0)
    # 10 units of a CPU for 5 s on 8 cores, of the CPUs and not their estimate; 3 of a fifth
    # of the card. In bytes, 30 large files outweigh 1,000 tiny ones.
    assert d._work_left(tiny, node) == pytest.approx(10 * 5.0 / 8)
    assert d._work_left(large, node) == pytest.approx(3 * 5.0 * 0.2)
    streamed = Candidate(RANGE, 1, 1, 5.0, {"rx": 3e8}, 0)  # no part size: files whole
    assert d._work_left(streamed, node) == pytest.approx(3 * 5.0 * 0.2)


def learner() -> tuple[Any, Node]:
    d = cast(Any, object.__new__(Dispatcher))
    d.model, d.ep_sig, d.throttled, d.cut_at = Model(), {}, set(), {}
    d.ep_moved, d.ep_rates, d.ep_res = {}, {}, {}
    d.route = replace(ROUTE, src_ep="s3://src", dst_ep="s3://dst")
    d.nodes, d.max_cpus, d.max_connections, d.capped = {}, None, None, ""
    d.listing, d.flights, d.wall, d.ratios = SimpleNamespace(running={}), {}, 2.0, deque()
    return d, Node(id="n", cpu=8, ray_mem=1e9, probe=None, res={}, limit=8)


def ops(seconds: float, n: int = 100) -> Stats:
    st = Stats()
    for _ in range(n):
        st.add(4096, seconds, 0.0005)
    return st


def result(stats: dict[Any, Stats], throttles: dict[Any, float] | None = None,
           fresh: dict[Any, Stats] | None = None) -> Any:
    return SimpleNamespace(stats=stats, requests={}, transient=0, throttles=throttles or {},
                           fresh=fresh)


def flying(monkeypatch: pytest.MonkeyPatch, rename: bool = False, no_clobber: bool = False,
           queue: int = 0, copy: bool = False, dirs: bool = False, compact: bool = False,
           ) -> tuple[Any, list[Any]]:
    """A dispatcher with one late unit on the first of three nodes, and what it launches."""
    d = cast(Any, object.__new__(Dispatcher))
    nodes = [Node(id=i, cpu=8, ray_mem=1e9, probe=None, res={"mem": Resource(1e9)}, limit=8)
             for i in "abc"]
    d.nodes = {n.id: n for n in nodes}
    d.route = SimpleNamespace(rename=rename, copy=copy,
                              map=SimpleNamespace(gather="compact") if compact else None,
                              caps=SimpleNamespace(multipart=True, dirs=dirs))
    d.plan = SimpleNamespace(failed=[])
    d.cfg = SimpleNamespace(dst_dirs=dirs)
    d.plan.unit_failed = lambda ops, why, lost: d.plan.failed.append((ops, lost))
    d.listing, d.max_cpus = SimpleNamespace(busy=False, running={}), None
    d.max_connections, d.ratios = None, deque()
    d.capped = ""
    d.ledger = SimpleNamespace(remaining_fraction=lambda: 0.0)
    unit = SimpleNamespace(predicted=1.0, queue=queue, num_cpus=1.0, memory=1, ops=["op"],
                           no_clobber=no_clobber, threads=1)
    flight = Flight(cast(Any, unit), cast(Any, SimpleNamespace(demand={})), 0.0)
    launched = []

    def launch(flight: Flight, node: Node) -> None:
        ref = f"ref{len(launched)}"
        launched.append(node.id)
        flight.refs[ref] = node
        d.flights[ref] = flight

    d.flights, d.ep_used, d.ep_users = {}, {}, {}
    monkeypatch.setattr(d, "_launch", launch)
    launch(flight, nodes[0])
    return d, launched


def test_a_unit_has_one_twin_in_its_life(monkeypatch: pytest.MonkeyPatch) -> None:
    """Whenever one of the two died, another was sent, for as long as that went on."""
    d, launched = flying(monkeypatch)
    d._speculate(100.0)
    d._speculate(101.0)
    assert len(launched) == 2

    def died(ref: Any) -> None:
        raise WorkerCrashedError

    monkeypatch.setattr(dispatch.ray, "get", died)
    d._on_unit("ref1")
    d._speculate(102.0)
    assert len(launched) == 2 and d.plan.failed == []  # the first is still at work


def test_a_node_runs_a_unit_more_for_each_that_only_writes(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit that has run a map's function on all its files gives its node a slot until it
    ends: told twice, it counts once; its twin on another node gives that node none; and told
    after it ended, it gives nothing."""
    d, launched = flying(monkeypatch)
    a, b = d.nodes["a"], d.nodes["b"]
    d.flights["ref0"].unit.uid = 7
    d._speculate(100.0)
    assert launched == ["a", "b"]
    slots = a.slots()
    d._ran(a, {7})
    d._ran(a, {7, 8})
    assert (a.ran, b.ran, a.slots()) == (1, 0, slots + 1)

    def died(ref: Any) -> None:
        raise WorkerCrashedError

    monkeypatch.setattr(dispatch.ray, "get", died)
    d._on_unit("ref0")
    assert (a.ran, a.slots()) == (0, slots)
    d._ran(a, {7})
    assert a.ran == 0
    d._ran(b, {7})  # the twin, still at work
    assert b.ran == 1


def test_a_unit_late_as_its_peers_are_has_no_twin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Copies of 600 GB inside S3 ran 7 times as long as predicted, every one, as the store
    copied all it could: a twin of each copied a third of the files twice. A unit late among
    units on time waits on something of its own, and has one."""
    d, launched = flying(monkeypatch)
    peer = Flight(d.flights["ref0"].unit, d.flights["ref0"].cand, 0.0)
    d.flights["peer"], peer.refs["peer"] = peer, d.nodes["b"]  # sent, as _launch sends one
    d._speculate(100.0)
    assert launched == ["a"]  # both 100 times as long, and nothing on time lately
    d.ratios.extend([1.2, 0.9, 7.0])  # lately, most on time
    d._speculate(100.0)
    assert len(launched) == 3
    d.ratios.extend([90.0, 100.0, 110.0, 120.0])
    peer.twinned = d.flights["ref0"].twinned = False
    d._speculate(100.0)
    assert len(launched) == 3  # lately, most as late


@pytest.mark.parametrize("only_once", [{"rename": True}, {"no_clobber": True}])
def test_what_cannot_be_done_twice_has_no_twin(monkeypatch: pytest.MonkeyPatch,
                                               only_once: dict[str, bool]) -> None:
    """The second rename finds no source, and the second no-clobber write finds the first:
    reported first, it made a finished file "vanished" or "skipped"."""
    d, launched = flying(monkeypatch, **only_once)
    d._speculate(100.0)
    assert launched == ["a"]


@pytest.mark.parametrize("compact", [False, True])
def test_compact_into_an_object_store_has_no_twin(monkeypatch: pytest.MonkeyPatch,
                                                  compact: bool) -> None:
    """Its outputs go in parts of an upload of its own: the original, stopped once its twin
    is done, would leave its upload open."""
    d, launched = flying(monkeypatch, compact=compact)
    d._speculate(100.0)
    assert (len(launched) == 2) is not compact


@pytest.mark.parametrize(("copy", "dirs", "twin"), [
    (True, False, True),  # the store copies the same bytes into the same part
    (False, False, False),  # every byte would come through the nodes twice
    (True, True, False),  # on a disk, a late part could touch a file that is finished
])
def test_parts_have_a_twin_where_the_store_copies_them(
        monkeypatch: pytest.MonkeyPatch, copy: bool, dirs: bool, twin: bool) -> None:
    """One or two units of parts were often the last 8 s of a 47 s copy of 11 TB."""
    d, launched = flying(monkeypatch, queue=dispatch.RANGE, no_clobber=True, copy=copy, dirs=dirs)
    d._speculate(100.0)
    assert (len(launched) == 2) is twin


def test_a_cancelled_unit_is_tried_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancelled by someone else, its files were never heard of again, and the run waited."""
    d, _ = flying(monkeypatch)

    def cancelled(ref: Any) -> None:
        raise TaskCancelledError

    monkeypatch.setattr(dispatch.ray, "get", cancelled)
    d._on_unit("ref0")
    assert d.plan.failed == [(["op"], False)] and d.nodes["a"].alive


class Nodes:
    """Nodes whose preflight answers with a Preflight, fails with an error, or never comes."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, answers: dict[str, Any]) -> None:
        self.answers, self.killed = answers, list[str]()
        self.cancelled: list[Any] = []
        self.asked: list[tuple[Any, ...]] = []
        info = {n: cluster.NodeInfo(n, 8, 1e10, f"ip-{n}") for n in answers}
        monkeypatch.setattr(cluster, "alive_nodes", lambda only="": {
            n: i for n, i in info.items() if only in ("", n)})
        monkeypatch.setattr(cluster, "start_probe", self.probe)
        for name in ("get", "wait", "kill", "cancel"):
            monkeypatch.setattr(dispatch.ray, name, getattr(self, name))

    def probe(self, node: str) -> Any:
        def remote(*args: Any, **kw: Any) -> str:  # preflight's keywords: undelete's, map's
            self.asked.append(args)
            return node

        return SimpleNamespace(node=node, preflight=SimpleNamespace(remote=remote))

    def get(self, ref: str) -> Preflight:
        if isinstance(self.answers[ref], Exception):
            raise self.answers[ref]
        return self.answers[ref]

    def wait(self, refs: list[str], **_: Any) -> tuple[list[str], list[str]]:
        ready = [r for r in refs if self.answers.get(r) is not None]
        return ready, [r for r in refs if r not in ready]

    def kill(self, probe: Any) -> None:
        self.killed.append(probe.node)

    def cancel(self, ref: Any, force: bool = False) -> None:
        assert force
        self.cancelled.append(ref)


OK = Preflight(ok=True, cpu_limit=8, mem_limit=10**10)


def test_one_node_that_fails_preflight_does_not_fail_the_run(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A node that died while it was checked raised its error in the driver."""
    nodes = Nodes(monkeypatch, {"good": OK, "dead": NodeDiedError("gone"), "hung": None})
    assert list(_preflight(None, None, True)) == ["good"]
    assert nodes.killed == ["dead", "hung"]


def test_preflight_asks_the_probes_started_before_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run starts them once Ray is there, so that their processes start while it gets ready."""
    nodes = Nodes(monkeypatch, {"a": OK, "b": OK})
    started = _start_probes()
    monkeypatch.setattr(cluster, "start_probe", lambda node: pytest.fail("a second probe"))
    assert list(_preflight(None, None, True, started=started)) == ["a", "b"]
    assert len(nodes.asked) == 2


def test_a_run_refused_after_its_probes_started_stops_them(monkeypatch: pytest.MonkeyPatch,
                                                          tmp_path: Path) -> None:
    """They start as Ray connects, before the roots are checked. Refused then, a run left a
    probe on every node for as long as its error's traceback was kept."""
    nodes = Nodes(monkeypatch, {"a": OK, "b": OK})
    monkeypatch.setattr(cluster, "connect", lambda: "local")
    monkeypatch.setattr(cluster, "warm", lambda node: None)
    (tmp_path / "r" / "child").mkdir(parents=True)
    with pytest.raises(ValueError, match="inside"):
        transfer(str(tmp_path / "r" / "child"), str(tmp_path / "r"), mirror=True,
                 state_dir=str(tmp_path / "state"))
    assert sorted(nodes.killed) == ["a", "b"]


def test_the_first_page_is_listed_by_a_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its process runs already, where a task waited up to 3 s for one. Without one, a task."""
    asked: list[tuple[Any, ...]] = []

    def remote(by: str) -> Any:
        return lambda *args: asked.append((by, *args)) or [f"{by} table", f"{by} info"]

    probe = SimpleNamespace(scan=SimpleNamespace(
        options=lambda num_returns: SimpleNamespace(remote=remote(f"probe/{num_returns}"))))
    monkeypatch.setattr(scan, "scan_task", SimpleNamespace(remote=remote("task")))
    assert _list_first({"a": probe}, "s", "d", "w", "c") == ["probe/2 table", "probe/2 info"]
    assert _list_first({}, "s", "d", "w", "c") == ["task table", "task info"]
    assert asked == [("probe/2", "s", "d", "w", "c"), ("task", "s", "d", "w", "c")]


def test_a_run_that_stops_while_a_probe_lists_the_first_page_ends(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Ray cannot force an actor's call to stop, and said so in place of the run's own reason
    for stopping: that source and destination were one place under two names."""
    d = cast(Any, object.__new__(Dispatcher))
    probe = SimpleNamespace()
    d.flights, d.joining, d.nodes = {}, {}, {"a": SimpleNamespace(probe=probe)}
    d.listing = SimpleNamespace(running={"first page": None, "task": None})
    cancelled: list[Any] = []
    killed: list[Any] = []

    def cancel(ref: Any, force: bool = False) -> None:
        if ref == "first page" and force:
            raise ValueError("force=True is not supported for actor tasks.")
        cancelled.append(ref)

    monkeypatch.setattr(dispatch.ray, "cancel", cancel)
    monkeypatch.setattr(dispatch.ray, "kill", killed.append)
    d.close()
    assert cancelled == ["task"] and killed == [probe] and not d.listing.running


def test_a_node_that_joins_and_never_answers_is_given_up(monkeypatch: pytest.MonkeyPatch) -> None:
    """It stayed "joining" for ever; one whose check failed was checked again every 5 s."""
    nodes = Nodes(monkeypatch, {"good": OK, "dead": NodeDiedError("gone"), "hung": None})
    d, _ = learner()
    d.src = d.dst = SimpleNamespace(spec=None)
    d.cfg = cast(Any, SimpleNamespace(dry_run=False, move=False, mirror=True, purge=False,
                                      check=False))
    d.joining, d.rejected = {}, {}
    d.samples = ()
    clock = [1000.0]
    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock[0])
    d._discover()
    assert list(d.nodes) == ["good"] and list(d.rejected) == ["dead"] and nodes.killed == ["dead"]
    clock[0] += cluster.PREFLIGHT_TIMEOUT + 1
    d._discover()
    assert set(d.rejected) == {"dead", "hung"} and not d.joining
    nodes.answers["hung"] = OK
    clock[0] += dispatch.RECHECK + 1
    d._discover()
    assert set(d.nodes) == {"good", "hung"}
    assert all(args[-1] for args in nodes.asked)  # a sync looks for an overlap from each of them


def test_a_run_on_one_node_checks_and_uses_no_other(monkeypatch: pytest.MonkeyPatch) -> None:
    """rayferry stage: each node's copy is of its own disk, which no other node has."""
    nodes = Nodes(monkeypatch, {"a": OK, "b": OK, "c": OK})
    assert list(_preflight(None, None, True, only="b")) == ["b"]
    d, _ = learner()
    d.src = d.dst = SimpleNamespace(spec=None)
    d.cfg = cast(Any, SimpleNamespace(dry_run=False, move=False, mirror=False, purge=False,
                                      check=False))
    d.joining, d.rejected, d.samples, d.only = {}, {}, (), "b"
    d._discover()
    assert list(d.nodes) == ["b"] and len(nodes.asked) == 2  # b's preflight, then b's again


def test_everything_stops_however_the_run_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ctrl-C left listings running, and an error in the driver left everything running."""
    nodes = Nodes(monkeypatch, {"a": OK, "b": OK})
    d, _ = learner()
    d.nodes = {n: SimpleNamespace(probe=nodes.probe(n)) for n in "ab"}
    d.joining = {"j": (None, nodes.probe("c"), 0.0)}
    d.flights, d.listing.running = {"unit": None}, {"scan": None}
    d.close()
    assert nodes.cancelled == ["unit", "scan"] and nodes.killed == ["a", "b", "c"]
    d.close()
    assert len(nodes.cancelled) == 2


def test_a_unit_far_past_its_time_is_reported_once(monkeypatch: pytest.MonkeyPatch,
                                                   caplog: pytest.LogCaptureFixture) -> None:
    """A run whose last unit hung on a dead mount said nothing at all."""
    d, _ = flying(monkeypatch)
    flight = d.flights["ref0"]
    flight.unit.ops = [SimpleNamespace(kind="file", file=SimpleNamespace(rel="stuck"))]
    d._overdue(60.0)
    assert not caplog.records
    d._overdue(500.0)
    d._overdue(501.0)
    [record] = caplog.records
    assert "stuck" in record.getMessage() and "500 s" in record.getMessage()


@pytest.mark.parametrize(("side", "cls"), [("r", "r"), ("m", "r"), ("w", "w"), ("c", "w"),
                                           ("u", "w"), ("d", "w")])
def test_a_request_counts_against_its_stores_class_of_reads_or_writes(side: str,
                                                                      cls: str) -> None:
    """Looking at a copy at the destination reads it; until December 2026 it counted as a
    write, as everything there did."""
    assert Dispatcher._side(("s3://dst", side, "head")) == ("s3://dst", cls)


def test_a_delete_is_served_as_the_keys_it_deleted() -> None:
    """A throttle's cut stops at what the store served: counted as one, a batch of 1,000 keys
    would have taken the estimate down to a thousandth."""
    d, node = learner()
    sig = d.ep_sig[("s3://src", "w")] = Signal()
    st = Stats()
    st.add(1000, 0.5, 0.01)
    d._learn(result({("s3://src", "d", ""): st}), node, 0.0)
    sig.tick()
    assert sig.recent == pytest.approx(1000)
