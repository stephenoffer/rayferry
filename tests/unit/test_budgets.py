"""What the dispatcher holds at once, against what it was allowed: the real planner and packer
on made-up nodes, with launches recorded instead of sent to Ray."""

import itertools
import math
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from rayferry import cluster, transfer
from rayferry.backends.base import Caps, GiB, MiB, TiB
from rayferry.cluster import Node, NodeInfo, new_node
from rayferry.dispatch import Dispatcher, Flight
from rayferry.meta import FileMeta, Spec
from rayferry.model import Model
from rayferry.pack import Route
from rayferry.probe import Preflight
from rayferry.scan import ScanConfig, Work
from rayferry.state import State

S3 = Caps(multipart=True, min_part=5 * MiB, max_part=5 * GiB, max_parts=10_000,
          max_object=50 * TiB, seekable=True, conditional=True, native_crc=True,
          key_limit=1024, delete_batch=1000, copy_part=True)
Sim = Callable[..., tuple[Dispatcher, list[Flight]]]


@pytest.fixture
def sim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Sim:
    def make(nodes: int = 1, cpu: float = 32, mem: int = 128 * GiB, caps: Caps = S3,
             copy: bool = False, **kw: Any) -> tuple[Dispatcher, list[Flight]]:
        route = Route("s3://a", "s3://b", True, True, copy, False, False, caps)
        src, dst = (cast(Any, SimpleNamespace(spec=Spec(f"s3://{x}"), caps=caps)) for x in "ab")
        state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
        d = Dispatcher(src, dst, route, ScanConfig("always", 0), state, Model(), False, False,
                       kw.pop("max_bps", None), **kw)
        for i in range(nodes):
            pf = Preflight(ok=True, cpu_limit=cpu, mem_limit=mem, nic_bps=12.5e9 / 8)
            d.nodes[str(i)] = new_node(NodeInfo(str(i), cpu, 0.7 * mem, ""), None, pf)
        sent: list[Flight] = []
        refs = itertools.count()

        def launch(flight: Flight, node: Node) -> None:
            ref = next(refs)
            flight.refs[ref], d.flights[ref] = node, flight
            d._hold(flight, node, 1)
            sent.append(flight)

        monkeypatch.setattr(d, "_launch", launch)
        monkeypatch.setattr(cluster.ray, "cluster_resources", lambda: {"CPU": nodes * cpu})
        monkeypatch.setattr(cluster.ray, "available_resources", lambda: {
            "CPU": nodes * cpu - sum(n.held for n in d.nodes.values()) - len(d.listing.running)})
        return d, sent
    return make


def small(n: int, size: int = 32 * 1024) -> list[FileMeta]:
    return [FileMeta(f"f{i}", size, version="v") for i in range(n)]


def held(d: Dispatcher) -> float:
    return sum(n.held for n in d.nodes.values())


@pytest.mark.parametrize("max_cpus", [1, 4, 10])
def test_max_cpus_holds_for_the_whole_cluster(sim: Sim, max_cpus: float) -> None:
    """Every node could hold at least one, so --max-cpus 4 took 8 CPUs of 8 nodes, and a
    node's first unit was not checked at all."""
    d, sent = sim(nodes=8, max_cpus=max_cpus)
    d.plan.add(small(200_000))
    d._share()
    for now in range(1, 4):
        d._fill(now)
    assert sent and held(d) <= max_cpus
    assert held(d) > 0.6 * max_cpus  # and it is used


def test_listings_count_against_max_cpus(sim: Sim) -> None:
    d, sent = sim(nodes=8, max_cpus=4)
    d.plan.add(small(200_000))
    d.listing.running = {i: (None, Work()) for i in range(3)}
    d._share()
    d._fill(1.0)
    assert sent and held(d) <= 1
    d.listing.running[3] = (None, Work())
    for flight in sent:
        d._hold(flight, next(iter(flight.refs.values())), -1)
    sent.clear()
    d._fill(2.0)
    assert not sent


def test_our_own_listings_are_not_someone_elses_work(sim: Sim) -> None:
    """They were taken off the share of each node that units may hold."""
    d, _ = sim(nodes=2)
    d.listing.running = {i: (None, Work()) for i in range(16)}
    d._share()
    assert [n.limit for n in d.nodes.values()] == [32, 32]


def test_a_node_others_use_gets_no_unit_larger_than_our_share(sim: Sim,
                                                              monkeypatch: pytest.MonkeyPatch
                                                              ) -> None:
    d, sent = sim(cpu=8)
    monkeypatch.setattr(cluster.ray, "available_resources", lambda: {"CPU": 2.0 - held(d)})
    d.nodes["0"].res["cpu"].cap = 0.5  # so any unit looks like all of the node
    d.plan.add(small(50_000))
    d._share()
    d._fill(1.0)
    assert sent and held(d) <= 2.0 and all(f.unit.num_cpus <= 2.0 for f in sent)


def test_a_twin_needs_room_too(sim: Sim) -> None:
    d, sent = sim(nodes=2, max_cpus=1)
    d.plan.add(small(10))
    d._share()
    d._fill(1.0)
    d.plan.queues.files[0].clear()
    flight = sent[0]
    flight.unit.num_cpus = 1.0
    d.nodes["0"].held = 1.0
    d.ledger.planned_files, d.ledger.done_files = 100, 99
    d._speculate(1e6)
    assert len(sent) == 1
    d.max_cpus = None
    d._speculate(1e6)
    assert len(sent) == 2
    assert math.isinf(d._left())


def test_a_limit_too_small_for_one_listing_is_refused() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        transfer("/nowhere", "/else", max_cpus=0.5)


@pytest.mark.parametrize("files", [small(5000, 4 * MiB), small(3, 200 * MiB), small(2000, 900)])
def test_max_gbps_is_shared_out_and_used(sim: Sim, files: list[FileMeta]) -> None:
    """A unit that asked for more than the cap ran at full speed if it was alone, and one that
    asked for more than was left waited, with up to half of the cap unused."""
    cap = 50e6
    d, sent = sim(nodes=4, max_bps=cap)
    d.plan.add(files)
    d._share()
    d._fill(1.0)
    rates = [f.unit.bytes_rate for f in sent]
    assert sum(rates) <= cap * 1.001 and not any(map(math.isinf, rates))
    if files[0].size > MiB:
        assert sum(rates) > 0.74 * cap
    for f in sent:  # and the pace is in the prediction
        moved = sum(op.file.size for op in f.unit.ops if op.file)
        assert f.unit.predicted >= moved / f.unit.bytes_rate * 0.999


def test_copies_inside_a_store_are_not_paced(sim: Sim) -> None:
    d, sent = sim(copy=True, max_bps=1e6)
    d.plan.add(small(100, 10 * MiB))
    d._fill(1.0)
    assert sent and all(math.isinf(f.unit.bytes_rate) for f in sent)
