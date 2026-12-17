"""Bookkeeping and learning in the dispatcher (no Ray needed: only its pure parts run)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from ray.exceptions import NodeDiedError, RayTaskError, TaskCancelledError, WorkerCrashedError

from rayferry import cluster, dispatch
from rayferry.cluster import Node
from rayferry.control import Resource, Signal
from rayferry.dispatch import Dispatcher, Flight
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, OpKind, Spec, Stats
from rayferry.model import Model
from rayferry.pack import alignment
from rayferry.plan import Plan
from rayferry.probe import Preflight
from rayferry.roots import RootLost
from rayferry.state import State
from tests.unit.test_plan import ROUTE, Source

EP = "file:///data|w|bytes"


def test_finished_units_leave_no_demand_behind() -> None:
    """Units finishing in another order than they started must not leave a rounding residue:
    alignment() lets a unit past a full endpoint only when nothing else uses it."""
    d = cast(Any, object.__new__(Dispatcher))
    d.ep_used, d.ep_users = {}, {}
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


def test_throttles_from_before_the_last_cut_are_ignored() -> None:
    """A unit sent before an estimate's last cut was throttled at the old rate, and that cut
    answered it: units report only when they finish, and late reports compounded the cut."""
    d, node = learner()
    d.cut_at["s3://src|r|ops"] = 10.0
    d._learn(result({}, throttles={("s3://src", "r"): 3}), node, 5.0)
    assert d.throttled == set()
    d._learn(result({}, throttles={("s3://src", "r"): 3}), node, 11.0)
    assert d.throttled == {("s3://src", "r")}


def test_an_estimate_that_holds_work_back_is_binding() -> None:
    """Two units of 218 reads/s fill 436 of a 560 estimate (78%) and a third does not fit:
    use never reached the 85% an estimate needs to grow, and a 1 TB run idled 6 of 8 nodes
    for ten minutes. Holding work back is what binding means."""
    key = "s3://src|r|ops"
    d, node = learner()
    d.ep_res, d.ep_used, d.blocked = {key: Resource(560.0)}, {key: 436.0}, set()
    d._candidates = lambda n: [SimpleNamespace(queue=0, demand={key: 218.0}, memory=1)]
    assert d._choose(node, 0.0) is None
    assert d.blocked == {key}


def test_a_full_node_marks_the_estimate_that_set_the_refused_units_share() -> None:
    d, _ = learner()
    d.ep_res, d.ep_used, d.blocked = {}, {}, set()
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            Preflight(ok=True, cpu_limit=32.0, nic_bps=2e9, mem_limit=10**11))
    node.held, node.running = 31.0, 5
    d._candidates = lambda n: [SimpleNamespace(queue=0, demand={"rx": 2e8, "cpu": 0.5},
                                               memory=1)]
    assert d._choose(node, 0.0) is None  # 32 x 0.2 / 1.8 GB/s rounds up to 4: no room
    assert node.blocked == {"rx"}


def test_requests_served_are_counted_where_they_are_timed() -> None:
    """A copy inside the store asks both ends, but only the destination's request is timed:
    counted at the source, nothing would ever be served there."""
    d, _ = learner()
    d.ep_sig = {("s3://src", "r"): Signal(), ("s3://dst", "w"): Signal()}
    for _ in range(40):
        d.ep_sig[("s3://dst", "w")].add(1.0, 1.0, 100)
        for sig in d.ep_sig.values():
            sig.tick()
    d.route = SimpleNamespace(dst_ep="s3://dst", copy=False)
    assert d._served("s3://dst", "w") == pytest.approx(100, rel=0.01)
    assert d._served("s3://src", "r") == 0.0
    d.route.copy = True
    assert d._served("s3://src", "r") == pytest.approx(100, rel=0.01)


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
    d.plan, d.stopping = SimpleNamespace(empty=lambda: True), ""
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


def test_a_move_deletes_its_last_sources_past_a_beaten_unit(tmp_path: Path) -> None:
    """The last deletes are sent once no work is out. A hung unit whose twin had finished
    counted as work, so a move waited for it, and never sent them if it did not return."""
    d, _ = learner()
    state = State(Spec(str(tmp_path)), "s3://a", "s3://b", {})
    d.plan = Plan(ROUTE, cast(Any, Source()), state, Ledger(state), move=True, verify=True)
    d.plan.deletes = [FileMeta("a", 1, version="v1")]
    d.listing, d.nodes = SimpleNamespace(busy=False, running={}), {}
    d.src, d.claimed = SimpleNamespace(caps=SimpleNamespace(delete_batch=1000)), True
    d.route = ROUTE
    d.cfg, d.stopping = SimpleNamespace(dst_dirs=False), ""
    late = Flight(cast(Any, None), cast(Any, None), 0.0)
    d.flights = {"ref": late}
    d._fill(0.0)
    assert not d.plan.queues.meta  # its work is not done: it may still need a source
    late.done = True
    d._fill(0.0)
    [delete] = d.plan.queues.meta
    assert delete.kind is OpKind.DELETE and [f.rel for f in delete.spent] == ["a"]
    assert not d._over()  # the delete itself is still to do


def test_early_units_are_short() -> None:
    """Until units report, the model is a guess: a copy prior ten times too fast once packed
    hundreds of 4 s copies into units sized for 5 s, and they ran for 45."""
    d, _ = learner()
    d.explore_until = 0.0  # nothing sent yet
    assert d._target() == 1.0
    d.explore_until, d.listing = -1.0, SimpleNamespace(busy=True)  # exploring is over
    assert d._target() == dispatch.TARGET


def learner() -> tuple[Any, Node]:
    d = cast(Any, object.__new__(Dispatcher))
    d.model, d.ep_sig, d.throttled, d.cut_at = Model(), {}, set(), {}
    d.route = SimpleNamespace(dst_ep="s3://dst")
    return d, Node(id="n", cpu=8, ray_mem=1e9, probe=None, res={}, limit=8)


def ops(seconds: float, n: int = 100) -> Stats:
    st = Stats()
    for _ in range(n):
        st.add(4096, seconds, 0.0005)
    return st


def result(stats: dict[Any, Stats], throttles: dict[Any, int] | None = None) -> Any:
    return SimpleNamespace(stats=stats, requests={}, transient=0, throttles=throttles or {})


def flying(monkeypatch: pytest.MonkeyPatch, rename: bool = False, no_clobber: bool = False,
           queue: int = 0, copy: bool = False, dirs: bool = False) -> tuple[Any, list[Any]]:
    """A dispatcher with one late unit on the first of three nodes, and what it launches."""
    d = cast(Any, object.__new__(Dispatcher))
    nodes = [Node(id=i, cpu=8, ray_mem=1e9, probe=None, res={}, limit=8) for i in "abc"]
    d.nodes = {n.id: n for n in nodes}
    d.route, d.plan = SimpleNamespace(rename=rename, copy=copy), SimpleNamespace(failed=[])
    d.cfg = SimpleNamespace(dst_dirs=dirs)
    d.plan.unit_failed = lambda ops, why, lost: d.plan.failed.append((ops, lost))
    d.listing = SimpleNamespace(busy=False)
    d.ledger = SimpleNamespace(remaining_fraction=lambda: 0.0)
    unit = SimpleNamespace(predicted=1.0, queue=queue, num_cpus=1.0, memory=1, ops=["op"],
                           no_clobber=no_clobber)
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


@pytest.mark.parametrize("only_once", [{"rename": True}, {"no_clobber": True}])
def test_what_cannot_be_done_twice_has_no_twin(monkeypatch: pytest.MonkeyPatch,
                                               only_once: dict[str, bool]) -> None:
    """The second rename finds no source, and the second no-clobber write finds the first:
    reported first, it made a finished file "vanished" or "skipped"."""
    d, launched = flying(monkeypatch, **only_once)
    d._speculate(100.0)
    assert launched == ["a"]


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
