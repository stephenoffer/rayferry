"""The benchmark command as a user runs it, on one machine's Ray and local folders."""

import json
import os
import subprocess
import sys
from pathlib import Path

import ray

from rayferry.cluster import connect

SCRIPT = Path(__file__).parents[2] / "benchmarks" / "run_bench.py"


def test_the_benchmark_times_checks_and_cleans_up(tmp_path: Path) -> None:
    connect()
    src, dst, out = tmp_path / "src", tmp_path / "dst", tmp_path / "out.json"
    for i in range(20):
        (src / f"d{i % 3}").mkdir(parents=True, exist_ok=True)
        (src / f"d{i % 3}" / f"f{i}").write_bytes(os.urandom(1000 * i))
    dst.mkdir()
    (dst / "mine").write_text("not the benchmark's")
    done = subprocess.run(
        [sys.executable, str(SCRIPT), str(src), str(dst), "--methods", "naive,full",
         "--repeats", "1", "--out", str(out), "--crc-from", str(src), "--timeout", "240"],
        env={**os.environ, "RAY_ADDRESS": ray.get_runtime_context().gcs_address,
             # As in a Ray job: the package is on every node, and need not be shipped to them.
             "RAY_JOB_CONFIG_JSON_ENV_VAR": json.dumps({"runtime_env": {}, "metadata": {}})},
        capture_output=True, text=True, timeout=600, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
    result = json.loads(out.read_text())
    assert {r["method"]: (r["ended"], r["files"], r["error"]) for r in result["runs"]} == {
        "naive": ("complete", 20, ""), "full": ("complete", 20, "")}, done.stdout + done.stderr
    assert all(r["wrong"]["wrong crc32c"] == 0 for r in result["runs"])
    assert result["made_with"]["versions"]["ray"] == ray.__version__
    assert [p.name for p in dst.iterdir()] == ["mine"]
