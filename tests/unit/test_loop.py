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


@pytest.mark.xfail(strict=True, reason="estimates outgrow and undergrow the hardware")
def test_one_node_fills_its_network_card_and_blames_nothing_else() -> None:
    """S3 to a local NVMe disk: the card's estimate grew to 2.81 GB/s on a 1.56 GB/s card, no
    node estimate was full any more, and the slowdown of the full card was blamed on the disk,
    whose estimate was cut to 0.83 GB/s while the node held 18.6 of 32 CPUs."""
    sc, out = ran("s3_to_disk")
    assert max(node_estimates(sc, out, "rx")) <= 1.6 * NIC
    assert min(store_bytes(out), default=math.inf) >= 0.9 * NIC
    within(out, gigabytes(sc) * 1e9 / NIC)


@pytest.mark.xfail(strict=True, reason="estimates outgrow and undergrow the hardware")
def test_eight_nodes_stream_at_what_their_cards_carry() -> None:
    """Every byte through eight nodes: the source bucket's estimate went from 11.7 to 7.5 GB/s
    in 16 s, 60% of the cards, and the units running fell from 256 to 177."""
    sc, out = ran("streamed")
    cards = len(sc.machines) * NIC
    for dim in ("rx", "tx"):
        assert max(node_estimates(sc, out, dim)) <= 1.6 * NIC
    assert min(store_bytes(out), default=math.inf) >= 0.9 * cards
    within(out, gigabytes(sc) * 1e9 / cards, start=6.0)


@pytest.mark.xfail(strict=True, reason="estimates outgrow and undergrow the hardware")
def test_a_node_with_few_cpus_grows_its_estimate_to_its_card() -> None:
    """Eight CPUs and a card whose speed the OS does not tell: the estimate starts at a quarter
    of the card. One unit a CPU, each sized for an eighth of the estimate, filled the node at
    80% of it, which never counted as holding work back, so the estimate never grew."""
    sc, out = ran("coarse")
    assert max(node_estimates(sc, out, "rx")) <= 1.6 * NIC
    within(out, gigabytes(sc) * 1e9 / NIC, start=10.0)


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
