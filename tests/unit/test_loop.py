"""Whole runs against a simulated cluster (tests/sim.py): what the estimates do together.

Each scenario is a run from the logs of December 2026, made smaller, in which estimates went
wrong together in a way that no test of one estimate alone could show. Each runs once, in a few
seconds, and its tests read the same record.
"""

from __future__ import annotations

import functools
import math
import tempfile

import pytest

from tests import sim

NIC = sim.Machine().nic


@functools.cache
def ran(name: str) -> tuple[sim.Scenario, sim.Record]:
    sc = sim.SCENARIOS[name]()
    with tempfile.TemporaryDirectory() as tmp:
        return sc, sim.run(sc, tmp)


def node_estimates(sc: sim.Scenario, out: sim.Record, dim: str) -> list[float]:
    return [row[f"{n}.{dim}"] for row in out.trace for n in sc.machines]


def store_bytes(out: sim.Record) -> list[float]:
    """Every byte estimate of a store that the run ever had."""
    return [v for row in out.trace for k, v in row.items()
            if k.endswith("|bytes") and math.isfinite(v)]


def gigabytes(sc: sim.Scenario) -> float:
    return sum(f.size for f in sc.files) / 1e9


def within(out: sim.Record, best: float, start: float = 4.0) -> None:
    """Within 15% of the fastest the hardware allows, after a few seconds to start."""
    assert out.seconds <= 1.15 * best + start, (out.seconds, best)


def test_one_nodes_card_estimate_stays_near_the_card_and_no_store_takes_the_blame() -> None:
    """S3 to a local NVMe disk: the card's estimate grew to 2.81 GB/s on a 1.56 GB/s card, no
    node estimate was full any more, and the slowdown of the full card was blamed on the disk,
    whose estimate was cut to 0.83 GB/s while the node held 18.6 of 32 CPUs."""
    sc, out = ran("s3_to_disk")
    assert max(node_estimates(sc, out, "rx")) <= 1.6 * NIC
    assert min(store_bytes(out), default=math.inf) >= 0.9 * NIC


def test_eight_nodes_card_estimates_stay_near_the_cards_and_no_bucket_is_cut_below_them() -> None:
    """Every byte through eight nodes: the source bucket's estimate went from 11.7 to 7.5 GB/s
    in 16 s, 60% of the cards, and the units running fell from 256 to 177."""
    sc, out = ran("streamed")
    cards = len(sc.machines) * NIC
    for dim in ("rx", "tx"):
        assert max(node_estimates(sc, out, dim)) <= 1.6 * NIC
    assert min(store_bytes(out), default=math.inf) >= 0.9 * cards


def test_a_node_with_few_cpus_grows_its_estimate_to_its_card() -> None:
    """Eight CPUs and a card whose speed the OS does not tell: the estimate starts at a quarter
    of the card. One unit a CPU, each sized for an eighth of the estimate, filled the node at
    80% of it, which never counted as holding work back, so the estimate never grew: 67 GB
    took 205 s where the card allowed 44."""
    sc, out = ran("coarse")
    assert NIC <= max(node_estimates(sc, out, "rx")) <= 1.6 * NIC


SLOWER_THAN_THE_CARDS = pytest.mark.xfail(strict=True, reason=(
    "A worker thread reads a whole file before it writes any of it, so it uses one direction of "
    "its card at a time, and a unit holds CPUs by its largest share, which leaves a node short "
    "of units. In tests/sim.py, streaming each read into its write took eight nodes from 61 s "
    "to 37 s, and one CPU a unit took S3 to a local disk from 51 s to 38 s."))


@pytest.mark.parametrize(("name", "start"), [
    pytest.param("s3_to_disk", 4.0, marks=SLOWER_THAN_THE_CARDS),
    pytest.param("streamed", 6.0, marks=SLOWER_THAN_THE_CARDS),
    pytest.param("coarse", 10.0, marks=SLOWER_THAN_THE_CARDS),
])
def test_bytes_through_the_nodes_move_as_fast_as_their_cards_allow(name: str,
                                                                   start: float) -> None:
    sc, out = ran(name)
    within(out, gigabytes(sc) * 1e9 / (len(sc.machines) * NIC), start=start)


def test_requests_settle_at_what_the_store_serves() -> None:
    """Small objects copied inside S3, which answers SlowDown past 3,500 writes a second."""
    sc, out = ran("small_copies")
    limit = sc.stores[sc.dst].writes
    settled = [row["s3://dst|w|ops"] for row in out.trace if row["t"] > 10]
    assert 0.85 * limit <= min(settled) and max(settled) <= 1.6 * limit
    assert out.throttles <= 0.1 * len(sc.files)
    within(out, len(sc.files) / limit)


def test_a_store_slower_than_the_cards_is_used_to_its_limit() -> None:
    """A source in another region gives the cluster less than its cards take."""
    sc, out = ran("far_store")
    limit = sc.stores[sc.src].bandwidth
    assert min(store_bytes(out), default=math.inf) >= 0.9 * limit
    within(out, gigabytes(sc) * 1e9 / limit, start=6.0)


@pytest.mark.parametrize("name", list(sim.SCENARIOS))
def test_no_node_estimate_is_cut_below_what_its_hardware_carried(name: str) -> None:
    """A cut answers congestion; the hardware did carry what it carried in the last 10 s."""
    sc, out = ran(name)
    for n in sc.machines:
        for dim in ("rx", "tx", "disk_w"):
            used: list[float] = []
            before = math.inf
            for row in out.trace:
                used.append(row[f"{n}.{dim}.used"])
                cap = row[f"{n}.{dim}"]
                if cap < before:
                    assert cap >= 0.95 * min(before, max(used[-10:])), (dim, row["t"])
                before = cap
