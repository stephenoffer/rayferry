import os
from pathlib import Path
from typing import Any

import pytest

import rayferry
from rayferry import cluster, probe
from rayferry.probe import read_speed, write_speed


@pytest.fixture
def fake_ray(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def init(**kw: Any) -> None:
        calls.append(kw)
        if kw.get("address") == "auto":
            raise ConnectionError("no cluster")

    monkeypatch.setattr(cluster.ray, "is_initialized", lambda: False)
    monkeypatch.setattr(cluster.ray, "init", init)
    return calls


def test_falls_back_to_a_local_ray(fake_ray: list[dict[str, Any]],
                                   monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RAY_JOB_CONFIG_JSON_ENV_VAR", raising=False)
    assert cluster.connect() == "local"
    assert fake_ray[0]["address"] == "auto"
    assert fake_ray[0]["runtime_env"] == {"py_modules": [rayferry]}
    assert "address" not in fake_ray[1]


@pytest.mark.parametrize("shown", ["", "1"])
def test_workers_output_reaches_the_driver_only_if_asked(
        shown: str, fake_ray: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RAYFERRY_WORKER_LOGS", shown)
    cluster.connect()
    assert [call["log_to_driver"] for call in fake_ray] == [shown == "1"] * 2


def test_inside_a_ray_job_the_job_ships_the_code(fake_ray: list[dict[str, Any]],
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RAY_JOB_CONFIG_JSON_ENV_VAR", "{}")
    cluster.connect()
    assert fake_ray[0]["runtime_env"] is None


def test_existing_ray_is_reused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cluster.ray, "is_initialized", lambda: True)
    assert cluster.connect() == "existing"


def test_a_unit_is_sized_to_an_eighth_of_the_node_it_runs_on() -> None:
    """One unit sized to half a node (0.31 of 0.625 GB/s) took 16 of 32 CPUs: two units filled
    the node, and it moved 0.37 GB/s where 32 one-CPU units moved 0.83."""
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    assert node.res["rx"].cap == 0.9 * 1.6e9  # near the NIC's rated speed
    assert node.unit_cap(("rx", "disk_w")) == 500e6 / cluster.UNIT_SHARE  # the disk prior
    assert node.unit_cap(("rx", "tx")) == 0.9 * 1.6e9 / cluster.UNIT_SHARE


@pytest.mark.parametrize(("cpus", "nic", "start"), [
    (8, 0.0, 1.25e9),  # 10 Gbit/s, as small cloud machines have for minutes at a time
    (64, 0.0, 64 * 50e6),  # 50 MB/s a vCPU, as larger ones have for good
    (8, 125e6, 125e6),  # a card that says it carries 1 Gbit/s
])
def test_a_cards_estimate_starts_near_what_it_can_carry(cpus: int, nic: float,
                                                         start: float) -> None:
    """EC2 reports no speed. From 50 MB/s a vCPU, an 8-CPU node's estimate took 10 s to grow
    to its card, a third of a 30 s copy."""
    node = cluster.new_node(cluster.NodeInfo("n", cpus, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=nic, mem_limit=10**11))
    assert node.res["rx"].cap == node.res["tx"].cap == pytest.approx(0.9 * start)


def test_a_small_nodes_units_are_sized_so_its_slots_can_fill_it() -> None:
    """One unit a CPU: eight units of an eighth each, threads rounded down, filled an 8-CPU
    node's slots and half its card."""
    node = cluster.new_node(cluster.NodeInfo("n", 8, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    assert node.unit_cap(("rx", "tx")) == 0.9 * 1.6e9 / 4


def test_a_node_runs_at_most_a_few_units_more_than_its_cpus() -> None:
    """Copies inside a store claim 1/64 of a CPU: by CPU alone a 32-CPU node would start
    thousands of worker processes. One a CPU left a function in Python at 70-86% of the CPUs:
    a unit holds its process's one interpreter, and waits on reads."""
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    node.running, node.held = 40 + cluster.EXTRA_SLOTS - 1, 0.5
    assert node.takes(0.0)
    node.running = 40 + cluster.EXTRA_SLOTS
    assert not node.takes(0.0)


def test_a_node_with_every_unit_slot_taken_is_held_back_by_estimates_too_low_to_fill() -> None:
    """Eight units on an 8-CPU node, each sized for an eighth of an estimate a quarter of its
    card's speed, filled it at 80% of that estimate. With no slot for a ninth, no unit was ever
    refused for want of room, the estimate never grew, and 67 GB took 205 s where the card
    allowed 44. An estimate is held back when units sized from it cannot fill the node."""
    node = cluster.new_node(cluster.NodeInfo("n", 8, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    node.res["rx"].cap = 0.36e9
    node.running = node.slots() - 1
    assert node.held_back(("rx", "disk_w")) == set()  # a free slot: a unit can still be sent
    node.running = node.slots()
    assert node.held_back(("rx", "disk_w")) == {"rx", "disk_w"}
    node.res["rx"].cap = cluster.UNIT_SHARE * node.res["proc"].cap  # each unit fills a process
    assert node.held_back(("rx", "disk_w")) == {"disk_w"}


def test_a_node_whose_cpus_are_all_held_is_held_back_by_its_cpu_estimate() -> None:
    """Eight units of tiny files each asked for their share of an 8-CPU node's estimate, held
    all 8 CPUs and used 6.8 of them. With no CPU left to hold, no unit was refused for want of
    one, and the estimate, which sets those shares, stayed put for 12 s."""
    node = cluster.new_node(cluster.NodeInfo("n", 8, 1e11, ""), None,
                            cluster.Preflight(ok=True, cpu_limit=8.0, mem_limit=10**11))
    node.running, node.held = 7, 7.0
    assert node.held_back(("rx",)) == set()
    node.running, node.held = 8, 8.0
    assert node.held_back(("rx",)) == {"cpu"}


@pytest.mark.parametrize(("limits", "most"), [
    ({"threads": 4096}, 64), ({"files": 1024}, 924), ({"threads": 8, "files": 64}, 1)])
def test_a_unit_keeps_to_the_nodes_limits_on_threads_and_files(limits: dict[str, Any],
                                                               most: int) -> None:
    """32 units of 256 threads are 8,192, and some containers allow 4,096 in all: the units
    that found no more threads would fail, and be sent again as they were."""
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, mem_limit=10**11, **limits))
    assert node.threads == most


def test_a_containers_limit_on_threads_is_read(tmp_path: Path,
                                               monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(probe, "CGROUP", str(tmp_path))
    free = probe._thread_limits()[0]
    (tmp_path / "pids.max").write_text("max\n")
    assert probe._thread_limits()[0] == free
    (tmp_path / "pids.max").write_text("77\n")
    assert probe._thread_limits()[0] == min(free, 77)


def test_a_local_destinations_write_speed_is_measured(tmp_path: Path) -> None:
    """The disk estimate starts from a synced write at preflight, not a 500 MB/s guess."""
    measured = write_speed(str(tmp_path))
    assert measured > 0 and not list(tmp_path.iterdir())  # and leaves nothing behind
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, disk_w_bps=measured, mem_limit=10**11))
    assert node.res["disk_w"].cap == measured


def test_a_local_sources_read_speed_is_measured_from_its_largest_file(tmp_path: Path) -> None:
    """The disk's read estimate starts from a read of a source file, not a 500 MB/s guess: from
    that, a node's card was full 12 s into an upload from a disk that read 2.5 GB/s. Files of
    under 16 MiB time their opening more than the disk, and give no measure."""
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "small").write_bytes(b"x" * 1000)
    assert read_speed(str(tmp_path)) is None
    (tmp_path / "a" / "big").write_bytes(os.urandom(20 * 1024 * 1024))
    measured = read_speed(str(tmp_path))
    assert measured is not None and measured > 0
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, disk_r_bps=measured, mem_limit=10**11))
    assert node.res["disk_r"].cap == measured
    plain = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                             cluster.Preflight(ok=True, mem_limit=10**11))
    assert plain.res["disk_r"].cap == 500e6


def test_the_read_probe_finds_a_large_file_past_a_folder_of_small_ones(tmp_path: Path) -> None:
    """A walk of the tree's first 1,000 files found only small ones, in a folder of them that
    came first, and the estimate stayed at its guess."""
    for i in range(1500):
        (tmp_path / f"tiny{i:04}").write_bytes(b"x")
    (tmp_path / "large").mkdir()
    (tmp_path / "large" / "big").write_bytes(os.urandom(20 * 1024 * 1024))
    assert probe._largest(str(tmp_path), 32) == (str(tmp_path / "large" / "big"), 20 * 1024 * 1024)
    measured = read_speed(str(tmp_path))
    assert measured is not None and measured > 0


@pytest.mark.parametrize(("cpus", "started"), [(32.0, 16), (8.0, 4), (1.0, 1), (3.0, 1)])
def test_a_node_starts_a_worker_process_for_every_two_cpus(
        monkeypatch: pytest.MonkeyPatch, cpus: float, started: int) -> None:
    """With one, a copy of 2,000 files between S3 folders on 32 CPUs listed in 1.7 s and copied
    in 2.5; with 16, in 0.9 and 1.7. With 32 their imports slowed preflight by 0.6 s."""
    from types import SimpleNamespace

    sent: list[str] = []
    fake = SimpleNamespace(options=lambda scheduling_strategy: SimpleNamespace(
        remote=lambda: sent.append(scheduling_strategy.node_id)))
    monkeypatch.setattr(cluster, "_ready", fake)
    node = "ab" * 28  # as Ray names nodes
    cluster.warm(cluster.NodeInfo(node, cpus, 1e9, "10.0.0.1"))
    assert sent == [node] * started


def test_a_unit_that_only_writes_gives_its_node_a_slot_up_to_a_limit() -> None:
    """Units of a function at 20 MB/s a core ran their functions to an end together, and their
    outputs took 4 s to send with every slot of a 32-CPU node taken: its CPUs fell to a third.
    Each that only writes is a process more, so there is a limit."""
    node = cluster.Node("n", 32, 1e11, None, {}, limit=32)
    assert node.slots() == 40 + cluster.EXTRA_SLOTS
    node.ran = 10
    assert node.slots() == 50 + cluster.EXTRA_SLOTS
    node.ran = 40
    assert node.slots() == 40 + cluster.EXTRA_SLOTS + int(cluster.RAN_SLOTS * 32)


@pytest.mark.parametrize(("cpus", "slots"), [(1, 9), (8, 18), (32, 48), (128, 168)])
def test_a_node_runs_units_for_its_cpus_and_some_for_its_card(cpus: int, slots: int) -> None:
    """On 8 CPUs, units of large files held 8 to 10 of 10 slots while the card was full, and
    the CPUs did 6 of 8 until only tiny files were left: as many slots more as a card takes,
    whatever the CPUs."""
    assert cluster.Node("n", cpus, 1e11, None, {}, limit=cpus).slots() == slots
