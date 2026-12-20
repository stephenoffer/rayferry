from pathlib import Path
from typing import Any

import pytest

import rayferry
from rayferry import cluster, probe
from rayferry.probe import write_speed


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


def test_a_small_nodes_units_are_sized_so_its_slots_can_fill_it() -> None:
    """One unit a CPU: eight units of an eighth each, threads rounded down, filled an 8-CPU
    node's slots and half its card."""
    node = cluster.new_node(cluster.NodeInfo("n", 8, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    assert node.unit_cap(("rx", "tx")) == 0.9 * 1.6e9 / 4


def test_a_node_runs_at_most_one_unit_per_cpu() -> None:
    """Copies inside a store claim 1/64 of a CPU: by CPU alone a 32-CPU node would start
    thousands of worker processes."""
    node = cluster.new_node(cluster.NodeInfo("n", 32, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    node.running, node.held = 31, 0.5
    assert node.takes(0.0)
    node.running = 32
    assert not node.takes(0.0)


def test_a_node_with_every_unit_slot_taken_is_held_back_by_estimates_too_low_to_fill() -> None:
    """Eight units on an 8-CPU node, each sized for an eighth of an estimate a quarter of its
    card's speed, filled it at 80% of that estimate. With no slot for a ninth, no unit was ever
    refused for want of room, the estimate never grew, and 67 GB took 205 s where the card
    allowed 44. An estimate is held back when units sized from it cannot fill the node."""
    node = cluster.new_node(cluster.NodeInfo("n", 8, 1e11, ""), None,
                            cluster.Preflight(ok=True, nic_bps=1.6e9, mem_limit=10**11))
    node.res["rx"].cap = 0.36e9
    node.running = 7
    assert node.held_back(("rx", "disk_w")) == set()  # a free slot: a unit can still be sent
    node.running = 8
    assert node.held_back(("rx", "disk_w")) == {"rx", "disk_w"}
    node.res["rx"].cap = cluster.UNIT_SHARE * node.res["proc"].cap  # each unit fills a process
    assert node.held_back(("rx", "disk_w")) == {"disk_w"}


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


@pytest.mark.parametrize(("cpus", "cap", "started"), [
    ((8, 64), None, (8, cluster.WARM)),  # one a CPU, up to WARM
    ((8, 64), 2.5, (3, 3)),  # and no more than the run may hold
])
def test_each_node_starts_a_worker_a_cpu_before_preflight_ends(
        cpus: tuple[int, int], cap: float | None, started: tuple[int, int],
        monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    class Ready:
        def options(self, scheduling_strategy: Any) -> Any:
            node = scheduling_strategy.node_id
            return type("Call", (), {"remote": lambda _, *specs: calls.append(node)})()

    monkeypatch.setattr(cluster, "_ready", Ready())
    ids = ("a" * 56, "b" * 56)  # as Ray's node IDs: 28 bytes, in hex
    nodes = {n: cluster.NodeInfo(n, c, 1e11, "") for n, c in zip(ids, cpus, strict=True)}
    cluster.warm(nodes, cap=cap)
    assert tuple(calls.count(n) for n in ids) == started
