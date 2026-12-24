"""Whole runs against a simulated cluster (tests/sim.py): what the estimates do together.

Each scenario is a run from the logs of December 2026, made smaller, in which estimates went
wrong together in a way that no test of one estimate alone could show. Each runs once, in a few
seconds, and its tests read the same record.
"""

from __future__ import annotations

import functools
import math
import statistics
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


@pytest.mark.parametrize(("name", "start"), [("s3_to_disk", 4.0), ("streamed", 6.0),
                                             ("coarse", 10.0)])
def test_bytes_through_the_nodes_move_as_fast_as_their_cards_allow(name: str,
                                                                   start: float) -> None:
    """They took a third longer while a worker thread read a whole file before writing any of
    it, using one direction of its card at a time (streamed: 61 s), and while a unit reserved
    its largest share of the node in CPUs, which ran out before the card did (S3 to a disk:
    51 s; eight CPUs: 76 s)."""
    sc, out = ran(name)
    within(out, gigabytes(sc) * 1e9 / (len(sc.machines) * NIC), start=start)


def test_requests_settle_at_what_the_store_serves() -> None:
    """Small objects copied inside S3, which answers SlowDown past 3,500 writes a second. A
    throttle cuts the estimate to 70%, and it is back near the limit in a few seconds."""
    sc, out = ran("small_copies")
    limit = sc.stores[sc.dst].writes
    settled = [row["s3://dst|w|ops"] for row in out.trace if row["t"] > 10]
    assert 0.85 * limit <= statistics.mean(settled) <= 1.25 * limit
    assert sum(v < 0.85 * limit for v in settled) <= 0.2 * len(settled)
    assert max(settled) <= 1.6 * limit
    assert out.throttles <= 0.1 * len(sc.files)
    within(out, len(sc.files) / limit)


def test_a_move_deletes_its_sources_as_fast_as_their_store_takes_them() -> None:
    """S3 counts each key of a delete against the 3,500 writes a second it takes. Until December
    2026 a batch of 1,000 keys counted as one request, against the source's reads, and every
    metadata request shared one cost: a delete of 1,000 was predicted to take as long as a look.

    A source is deleted once the copy unit that copied it reports, when it ends: what the last
    copy units copied, some 16,000 files here, is deleted after them. Units of deletes sized by
    their threads alone took every key waiting and left the others nothing: a third of the
    sources were still there when the copies ended, when a delete took a third of what S3's do.

    At S3's own 1.5 s a request, the sources of copy units still running and the keys of
    requests still out come to some 16,000 when the copies end. Deletes sized from a guess of
    0.05 s left 44,000; sized from S3's time, 29,000."""
    sc, out = ran("small_moves")
    limit, n = sc.stores[sc.src].writes, len(sc.files)
    assert out.summary["deleted"] == n and out.summary["failed"] == 0
    deleting = [row["s3://src|w|ops"] for row in out.trace if row["t"] > 10]
    assert max(deleting) <= 1.6 * limit
    assert out.throttles <= 0.1 * n
    meta = out.summary["units"]["meta"]
    assert 0.7 <= meta["predicted_s"] / meta["task_s"] <= 1.3, meta
    copied = next(row for row in out.trace if row["files"] >= n)
    assert copied["t"] <= 1.05 * ran("small_copies")[1].seconds + 1.0  # deletes slow no copy
    waiting = n - copied["deleted"]
    assert waiting <= n / 3  # deletes kept up with the copies as they were reported
    assert out.seconds <= copied["t"] + 1.15 * waiting / limit + 1.0, (copied["t"], waiting)


def test_a_delete_deletes_as_fast_as_its_store_takes_keys() -> None:
    """rayferry delete of 100,000 small objects deleted 846 a second in its first race, where
    S3 takes 3,500 and rclone, deleting one key a request, got 2,611."""
    sc, out = ran("deletes")
    limit, n = sc.stores[sc.src].writes, len(sc.files)
    assert out.summary["deleted"] == n and out.throttles <= 0.1 * n
    within(out, n / limit)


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
