"""What the dispatcher holds at once, against what it was allowed: the real planner and packer
on made-up nodes, with launches recorded instead of sent to Ray."""

import itertools
import math
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from ray.exceptions import OutOfMemoryError

from rayferry import cluster, listing, transfer
from rayferry.backends.base import Caps, GiB, MiB, TiB
from rayferry.cluster import Node, NodeInfo, new_node
from rayferry.dispatch import QUIET, Dispatcher, Flight
from rayferry.meta import FileMeta, OpResult, Outcome, Spec, Stats, UnitResult
from rayferry.model import Model
from rayferry.packer import RANGE, STREAM_CHUNK, Route, memory_for, threads_in
from rayferry.probe import Counters, Preflight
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
        monkeypatch.setattr(d, "_read_counters", lambda: None)
        monkeypatch.setattr(d, "_discover", lambda: None)
        monkeypatch.setattr(cluster.ray, "cluster_resources", lambda: {"CPU": nodes * cpu})
        monkeypatch.setattr(cluster.ray, "available_resources", lambda: {
            "CPU": nodes * cpu - sum(n.held for n in d.nodes.values()) - len(d.listing.running)})
        return d, sent
    return make


@pytest.fixture
def listings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Listings start without Ray, and never end by themselves."""
    refs = itertools.count()
    task = SimpleNamespace(remote=lambda *_: ("table", f"listing{next(refs)}"))
    monkeypatch.setattr(listing, "scan_task", SimpleNamespace(options=lambda **_: task))
    monkeypatch.setattr(listing, "NodeAffinitySchedulingStrategy", lambda *_, **__: None)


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


@pytest.mark.parametrize("most", [1, 5, 100])
def test_max_connections_holds_for_the_whole_cluster(sim: Sim, most: int) -> None:
    """A thread uses one connection, so what 8 nodes run together may not need more."""
    d, sent = sim(nodes=8, max_connections=most)
    d.plan.add(small(200_000))
    d._share()
    for now in range(1, 4):
        d._fill(now)
    threads = sum(f.unit.threads for f in sent)
    assert 0.6 * most < threads <= most


@pytest.mark.parametrize("most", [100, 900, 1000, 1500])
def test_max_connections_is_used_in_full_by_one_machine(sim: Sim, most: int) -> None:
    """Only whole units go out: in units of 256, a limit of 1,000 would give 768."""
    d, sent = sim(copy=True, max_connections=most)
    d.plan.add(small(100_000, 200 * MiB))
    d._share()
    d._fill(1.0)
    assert 0.95 * most <= sum(f.unit.threads for f in sent) <= most


@pytest.mark.parametrize(("nodes", "most"), [(1, 256), (2, 256), (4, 136), (8, 128)])
def test_few_machines_have_more_copies_out_each(sim: Sim, nodes: int, most: int) -> None:
    """A node runs a unit per slot, 1.25 a CPU. At 128 copies each, one machine asked S3 for
    a quarter of what it allows and took five times as long as eight, its CPUs idle."""
    d, sent = sim(nodes=nodes, copy=True)
    d.plan.add(small(100_000, 200 * MiB))
    d._share()
    for now in range(1, 4):
        d._fill(now)
    assert max(f.unit.threads for f in sent) == most
    rate = sum(f.cand.demand["s3://b|w|ops"] for f in sent)
    assert rate > 0.5 * d.ep_res["s3://b|w|ops"].cap
    assert all(n.running <= cluster.SLOTS * 32 + cluster.EXTRA_SLOTS
               for n in d.nodes.values())  # each a process
    d.ep_res["s3://b|w|ops"].cap = math.inf  # as for a disk, whose copies need CPU
    assert d._most_threads() == 128
    d.ep_res["s3://b|w|ops"].cap = 3500.0
    d.dst.caps = replace(S3, pool=50)  # --dst-opt max_pool=50
    assert d._most_threads() == 50
    d.nodes.clear()  # all lost: the run ends with a message, not a division by zero
    d._fill(4.0)


def test_a_node_without_room_is_not_asked_again_for_each_unit(
        sim: Sim, monkeypatch: pytest.MonkeyPatch) -> None:
    d, sent = sim(nodes=3)
    d.nodes["0"].running, d.nodes["0"].mem_held = 1, 1 << 60
    d.plan.add(small(200_000))
    d._share()
    asked, choose = list[str](), d._choose

    def noted(node: Node, now: float) -> Any:
        asked.append(node.id)
        return choose(node, now)

    monkeypatch.setattr(d, "_choose", noted)
    d._fill(1.0)
    assert len(sent) > 4 and asked.count("0") == 1


def test_bytes_that_wait_are_counted_as_files_come_and_go(sim: Sim) -> None:
    d, _ = sim()
    d.plan.add([FileMeta(f"b{i}", (i + 1) * GiB, version="v") for i in range(40)])
    assert d.plan.waiting_bytes == sum(range(41)) * GiB
    d._share()
    d._fill(1.0)
    assert 0 < len(d.plan.waiting) < 40
    assert d.plan.waiting_bytes == sum(f.size for _, _, f in d.plan.waiting)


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
    d.flights.clear()
    d._fill(2.0)
    assert not sent


def test_units_on_a_node_that_left_still_count_against_max_cpus(
        sim: Sim, monkeypatch: pytest.MonkeyPatch) -> None:
    """They run on until they end, and the other nodes took their CPUs of --max-cpus as well."""
    monkeypatch.setattr(cluster.ray, "kill", lambda _: None)
    d, sent = sim(nodes=2, max_cpus=1)
    d.plan.add(small(200_000))
    d._share()
    d._fill(1.0)
    before = d._left()
    assert sent and before < 1
    for node in list(d.nodes.values()):
        d._drop(node, "gone")
    assert d._left() == before


@pytest.mark.parametrize("max_cpus", [1, 3, 4])
def test_copying_does_not_wait_for_the_listing_to_end(sim: Sim, listings: None,
                                                      max_cpus: int) -> None:
    """Each listing finds more to list, and they took every CPU of --max-cpus that came free,
    so a large bucket was listed almost to its end before the first file was copied."""
    d, sent = sim(nodes=8, max_cpus=max_cpus)
    d._share()
    d.listing.todo = [Work() for _ in range(100)]
    d._list()
    assert len(d.listing.running) == max_cpus  # there is nothing to copy yet
    d.plan.add(small(200_000))
    for now, ref in enumerate(list(d.listing.running), 1):  # they end one by one
        del d.listing.running[ref]
        d._list()
        d._fill(now)
        assert held(d) + len(d.listing.running) <= max_cpus
    assert sent and len(d.listing.running) == max_cpus // 2  # and the listing goes on


def test_deletes_that_wait_for_a_batch_do_not_hold_up_the_listing(sim: Sim, listings: None
                                                                  ) -> None:
    """With --max-cpus 1 neither would go on: less than a batch goes out only after the
    listing has ended."""
    d, sent = sim(max_cpus=1)
    d.plan.deletes, d.listing.todo = small(3), [Work()]
    d._fill(1.0)
    assert not sent
    d._list()
    assert len(d.listing.running) == 1


def test_a_rounding_residue_does_not_stop_the_listing(sim: Sim, listings: None) -> None:
    """Shares of a CPU, added and taken away again, left 1.1e-16 of one held. A listing then
    found less than one free, for ever: a run with --max-cpus 1 never ended."""
    d, _ = sim(max_cpus=1)
    node = d.nodes["0"]
    flights = [Flight(cast(Any, SimpleNamespace(num_cpus=share, memory=1)),
                      cast(Any, SimpleNamespace(demand={})), 0.0)
               for share in (2**-5.5, 2**-5.5, 0.5)]
    for sign in (1, -1):
        for flight in flights:
            d._hold(flight, node, sign)
    assert node.held == 0 and node.mem_held == 0
    d.listing.todo = [Work()]
    d._list()
    assert len(d.listing.running) == 1


def test_a_run_that_only_has_to_list_says_so_when_it_is_stuck(
        sim: Sim, caplog: pytest.LogCaptureFixture) -> None:
    d, _ = sim()
    d.listing.todo = [Work()]
    d._report(100.0)
    assert not caplog.records
    d._report(131.0)
    [record] = caplog.records
    assert "stalled" in record.getMessage() and "to list 1" in record.getMessage()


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


def test_one_node_that_sees_the_overlap_stops_the_run(
        sim: Sim, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only that node was left out. Where copies lag, another passed and the sync went on."""
    monkeypatch.setattr(cluster.ray, "kill", lambda _: None)
    d, _ = sim()
    info = NodeInfo("late", 4, GiB, "")
    d.add_nodes({"late": (info, None, Preflight(ok=True))})
    assert not d.stopping
    d.add_nodes({"later": (info, None, Preflight(ok=True, overlaps=True))})
    assert "its own source" in d.stopping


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


@pytest.mark.parametrize("copy", [True, False])
def test_the_end_begins_once_everything_is_sent(sim: Sim, copy: bool) -> None:
    """Six units of 128 copies each waited 20 s for one hung request, with eight nodes idle:
    they held 6.6% of the files, and only the last 5% could be sent again. Through the nodes a
    unit merely late waits for the last 5%, as the network is busy with first tries; one that
    has stalled sends nothing, and on eight machines such units held up the end 5 to 20 s."""
    d, sent = sim(nodes=2, copy=copy)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    first = len(sent)
    assert first and d.ledger.remaining_fraction() == 1.0
    d.plan.add(small(1, 2 * MiB))  # something waits for a node: those go first
    d._speculate(1e6)
    assert len(sent) == first
    d.plan.queues.take(next(q for q, n in enumerate(d.plan.queues.count) if n), 1)
    late = min(f.sent + 2 * f.unit.predicted for f in sent) + 5  # but not STALLED s late
    d._speculate(late)
    assert (len(sent) > first) is copy
    d._speculate(1e6)
    assert len(sent) > first


@pytest.mark.parametrize("copy", [True, False])
def test_one_machine_sends_stuck_copies_again_itself(sim: Sim, copy: bool) -> None:
    """It never did, and its last seconds went on waiting for a few slow requests. Through the
    machine, the second try would take its network from the first."""
    d, sent = sim(nodes=1, copy=copy)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    [late] = sent
    for _ in range(2):
        d._speculate(1e6)
    assert sent == ([late, late] if copy else [late])
    assert d.nodes["0"].running == len(sent)


def test_a_node_counts_how_long_it_has_moved_next_to_nothing() -> None:
    """Next to nothing is under a fiftieth of the most it has moved: the last units of 110 s
    runs trickled for 8 s rather than stopped. A node that was always slow is not quiet."""
    node, slow = (new_node(NodeInfo(n, 32, GiB, ""), None, Preflight(ok=True, mem_limit=GiB))
                  for n in "ns")

    def read(node: Node, t: float, moved: int) -> None:
        node.absorb(Counters(t, moved, moved, 0, 0, 0.0, 0, 0, GiB, 0, 0))

    read(node, 0, 0)
    read(node, 1, 10**9)  # 2 GB/s in and out
    assert node.quiet == 0
    read(node, 2, 10**9)
    read(node, 3.5, 10**9 + 1000)
    read(node, 4.5, 10**9 + 1000 + 10**7)  # 20 MB/s, a hundredth of its peak
    assert node.quiet == 3.5
    read(node, 5.5, 10**9 + 1000 + 10**7 + 3 * 10**7)  # 60 MB/s, three hundredths
    assert node.quiet == 0
    for t in range(5):
        read(slow, t, t * 10**7)  # 20 MB/s from the start
    assert slow.quiet == 0


def test_a_unit_on_a_node_that_moves_nothing_has_a_twin_once_all_is_sent(sim: Sim) -> None:
    """The last unit of a 110 s run, sent while the cards were full, was predicted to take 21 s
    and stalled: it ran alone for 8 s and never looked late. Its node moved nothing."""
    d, sent = sim(nodes=2)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    for q, n in enumerate(d.plan.queues.count):
        d.plan.queues.take(q, n)
    first = len(sent)
    assert first and d._all_sent() and d.ledger.remaining_fraction() == 1.0
    soon = max(f.sent for f in sent) + 1.0  # late by no prediction
    d._speculate(soon)
    assert len(sent) == first
    d.nodes["0"].quiet = QUIET
    d._speculate(soon)
    on_0 = [f for f in sent[:first] if d.nodes["0"] in f.refs.values()]
    assert on_0 and sent[first:] == on_0


def test_a_twin_waits_while_the_store_is_at_its_limit(sim: Sim) -> None:
    d, sent = sim(nodes=2, copy=True)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    [late], key = sent, "s3://b|w|ops"
    need = late.cand.demand[key]
    d.ep_res[key].cap = 1.5 * need
    d.ep_used[key] = 2 * need  # as much again by units that are on time
    d._speculate(1e6)
    assert sent == [late]
    d.ep_used[key] = need * late.duty  # only its own, over its stay; it hangs: it asks nothing
    d._speculate(1e6)
    assert sent == [late, late]


def test_a_late_unit_larger_than_the_limit_still_has_a_twin(sim: Sim) -> None:
    """Google Cloud starts at 500 writes a second, and a unit of small files asks for 455."""
    d, sent = sim(nodes=2, copy=True)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    [late], key = sent, "s3://b|w|ops"
    d.ep_res[key].cap = 0.5 * late.cand.demand[key]
    d._speculate(1e6)
    assert sent == [late, late]


def test_a_beaten_unit_that_still_hangs_does_not_hold_up_other_twins(sim: Sim) -> None:
    """It can hang for two minutes after its twin has done the work, and was counted as busy."""
    d, sent = sim(nodes=3, copy=True)
    for _ in range(2):
        d.plan.add(small(10, MiB))
        d._share()
        d._fill(1.0)
    beaten, late = sent
    d.ep_res["s3://b|w|ops"].cap = 1.1 * late.cand.demand["s3://b|w|ops"]
    beaten.done = beaten.twinned = True
    d._speculate(1e6)
    assert sent == [beaten, late, late]


def test_a_twin_stays_within_max_gbps(sim: Sim) -> None:
    """It ran at the pace of the first, so near its end a run could write at twice the cap."""
    d, sent = sim(nodes=2, max_bps=1e6)
    d.plan.add(small(10, MiB))
    d._share()
    d._fill(1.0)
    first = len(sent)
    d.ledger.planned_files, d.ledger.done_files = 100, 99
    d.ledger.planned_bytes = 0
    d._speculate(1e6)
    assert first and len(sent) == first
    d.capped = ""
    d._speculate(1e6)
    assert len(sent) > first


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


# Peak memory of one unit in a fresh worker on Linux and macOS: MiB a thread, threads, MiB used.
# None a thread: copies inside S3.
MEASURED = [(0.01, 16, 149), (8, 1, 169), (8, 4, 219), (8, 16, 475), (64, 1, 327), (64, 4, 853),
            (64, 16, 1894), (0, 1, 176), (0, 128, 338), (0, 256, 425), (0, 512, 466)]


@pytest.mark.parametrize(("size", "threads", "peak"), MEASURED)
def test_a_unit_reserves_what_one_was_seen_to_use(size: float, threads: int, peak: int) -> None:
    """16 threads of 64 MiB reserved 1.1 GiB and used 1.9: a worker takes 140 MiB before any
    data, not 64, and a transfer holds its bytes more than once."""
    reserved = memory_for(threads, int(size * MiB))
    assert peak * MiB <= reserved <= 4 * peak * MiB
    if size > 1:  # and a budget of that much gives those threads
        assert threads_in(reserved, int(size * MiB)) >= threads


def test_a_stream_is_costed_by_the_chunk_it_holds(sim: Sim) -> None:
    """A 1 TB file to a store without multipart uploads reserved half the node's memory for
    one 64 MiB chunk, and counted as one request."""
    d, sent = sim(caps=replace(S3, multipart=False))
    d.plan.add([FileMeta("big", 10**12, version="v")])
    d._fill(1.0)
    [flight] = sent
    assert flight.unit.memory <= 512 * MiB
    ops = flight.cand.demand["s3://b|w|ops"] * flight.cand.seconds
    assert ops == pytest.approx(10**12 / STREAM_CHUNK, rel=0.01)


@pytest.mark.parametrize("size", [300 * MiB, 10 * GiB, 5 * TiB, 40 * TiB])
def test_parts_are_sized_legally_before_threads_are_counted(sim: Sim, size: int) -> None:
    """A 40 TiB file needs parts of 4.1 GiB. Threads were chosen for parts of 512 MiB, so one
    unit took eight times the memory it had asked for."""
    d, sent = sim(mem=512 * GiB)
    d.plan.add([FileMeta(f"big{i}", size, version="v") for i in range(3)])
    d.plan.open_uploads(8)
    for op in list(d.plan.queues.meta):
        d.plan.outcome(op, OpResult(0, Outcome.DONE, etag=f"u-{op.file.rel if op.file else ''}"))
    d.plan.queues.meta.clear()
    d._fill(1.0)
    units = [f for f in sent if f.unit.queue == RANGE]
    node = d.nodes["0"]
    for f in units:
        biggest = max(op.end - op.start for op in f.unit.ops)
        assert biggest >= size // S3.max_parts
        assert memory_for(f.unit.threads, biggest) <= f.unit.memory
        assert f.unit.threads == 1 or f.unit.memory <= 2 * node.mem_budget() + 512 * MiB
    assert units and node.mem_held <= node.ray_mem


def test_a_file_whose_parts_fit_no_node_fails_and_says_so(sim: Sim) -> None:
    d, _ = sim(mem=8 * GiB)
    d.plan.add([FileMeta("huge", 40 * TiB, version="v"), FileMeta("big", 10 * GiB, version="v")])
    d._fill(1.0)
    [f] = d.ledger.failures.first
    assert f["rel"] == "huge" and "parts of at least 4.1 GiB" in f["detail"]
    assert list(d.plan.queues.open) == ["big"]
    d, _ = sim(mem=8 * GiB, copy=True)  # a store's own copy holds nothing here
    d.plan.add([FileMeta("huge", 40 * TiB, version="v")])
    d._fill(1.0)
    assert not d.ledger.failures.first


def test_a_part_goes_to_a_node_that_has_the_memory(sim: Sim) -> None:
    """An idle node took any unit, so the small nodes of a mixed cluster ran out of memory on
    parts that only the large ones could hold."""
    d, sent = sim(nodes=3)
    d.nodes["0"].ray_mem = d.nodes["1"].ray_mem = 4 * GiB
    d.plan.add([FileMeta("huge", 40 * TiB, version="v")])
    d.plan.open_uploads(8)
    [start] = d.plan.queues.meta
    d.plan.outcome(start, OpResult(0, Outcome.DONE, etag="u"))
    d.plan.queues.meta.clear()
    d._fill(1.0)
    assert sent and {n.id for f in sent for n in f.refs.values()} == {"2"}


def test_running_out_of_memory_lowers_the_estimate_at_once(sim: Sim,
                                                           monkeypatch: pytest.MonkeyPatch
                                                           ) -> None:
    """It waited for the next tick, so the same units went straight out again. And a node of
    2 GiB could not go below 1 GiB, half of it."""
    d, _ = sim(mem=2 * GiB, cpu=2)
    mem = d.nodes["0"].res["mem"]
    before = mem.cap
    d.plan.add(small(50, 8 * MiB))
    d._fill(1.0)

    def oom(ref: Any) -> None:
        raise OutOfMemoryError("killed")

    monkeypatch.setattr(cluster.ray, "get", oom)
    first, *_ = d.flights
    d._on_unit(first)
    assert mem.cap == pytest.approx(0.7 * before)
    for ref in list(d.flights):  # more units of the same moment say the same thing
        d._on_unit(ref)
    assert mem.cap == pytest.approx(0.7 * before)
    d._tick(2.0)
    assert mem.cap == pytest.approx(0.7 * before)
    assert mem.floor <= 0.5 * GiB


@pytest.mark.parametrize("fixed", [True, False])
def test_a_fixed_baseline_learns_nothing(sim: Sim, monkeypatch: pytest.MonkeyPatch,
                                         fixed: bool) -> None:
    """The benchmarks' baseline without adaptation still learned how long units take, so later
    units were sized by it."""
    monkeypatch.setattr("rayferry.dispatch.ABLATE", frozenset({"adapt"} if fixed else ()))
    d, _ = sim()

    def state() -> tuple[Any, ...]:
        node = d.nodes["0"]
        return (d.model.to_json(), d.model.unit_scale(0), {k: r.cap for k, r in node.res.items()},
                {k: r.cap for k, r in d.ep_res.items()})

    d._share()
    before = state()
    for now in range(1, 4):
        # New files each time: one unit can take thousands, and they could all go at once.
        d.plan.add([FileMeta(f"{now}/{i}", 32 * 1024, version="v") for i in range(20_000)])
        d._fill(now)
        assert d.flights
        for ref, flight in list(d.flights.items()):
            slow = UnitResult(flight.unit.uid, 50 * flight.unit.predicted,
                              [OpResult(i, Outcome.DONE) for i in range(len(flight.unit.ops))],
                              {("s3://a", "r", ""): Stats(9, 9e5, 90.0, 9e10, 9e6, 9.0, 9e5)},
                              throttles={("s3://b", "w"): 0.0})
            monkeypatch.setattr(cluster.ray, "get", lambda _, r=slow: r)
            d._on_unit(ref)
        d._tick(float(now))
    assert (state() == before) is fixed


def test_units_stay_within_the_memory_estimate(sim: Sim) -> None:
    d, sent = sim(cpu=64, mem=16 * GiB)
    d.plan.add(small(400, 200 * MiB))
    for now in range(1, 4):
        d._fill(now)
    node = d.nodes["0"]
    assert len(sent) > 1 and node.mem_held <= min(node.ray_mem, node.res["mem"].cap)


def test_a_run_that_is_stopping_starts_no_listing(sim: Sim, monkeypatch: pytest.MonkeyPatch
                                                  ) -> None:
    """With a full disk it went on listing millions of files before it said so."""
    d, _ = sim()
    d.stopping = "disk full"
    monkeypatch.setattr(d.listing, "step", lambda *_: pytest.fail("listed"))
    d.listing.running = {"scan": (None, Work())}
    d.run([Work(dirs=("",))])
