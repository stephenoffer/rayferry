"""Run state and the run's record, written to the state directory."""

from pathlib import Path

import pyarrow.parquet as pq

from rayferry.ledger import Ledger
from rayferry.state import State


def test_tables_keep_columns_the_first_row_lacks(tmp_path: Path) -> None:
    """The timeline mixes node and endpoint rows, and a node's rates appear only once
    measured: no column may be dropped for missing from the first row."""
    state = State(str(tmp_path / "state"), "s3://a", "s3://b", {})
    state.write_table("t.parquet", [{"node": "n1"}, {"node": "n1", "use_rx": 2.0},
                                    {"node": "", "endpoint": "e", "cap": 5.0}])
    assert pq.read_table(tmp_path / "state" / "t.parquet").to_pylist() == [
        {"node": "n1", "use_rx": None, "endpoint": None, "cap": None},
        {"node": "n1", "use_rx": 2.0, "endpoint": None, "cap": None},
        {"node": "", "use_rx": None, "endpoint": "e", "cap": 5.0},
    ]


def test_the_summary_shows_how_long_units_took_against_their_prediction(tmp_path: Path) -> None:
    ledger = Ledger(State(str(tmp_path / "state"), "s3://a", "s3://b", {}))
    ledger.unit_done("parts", predicted=5.0, task=6.0, wall=7.0)
    ledger.unit_done("parts", predicted=5.0, task=6.5, wall=7.5)
    assert ledger.summary(10.0)["units"] == {
        "parts": {"n": 2, "predicted_s": 10, "task_s": 12, "wall_s": 14}}


def test_a_run_without_failures_removes_an_earlier_runs_list(tmp_path: Path) -> None:
    """Rerunning a failed command in the same state directory and succeeding left the old
    failures.parquet behind, which then looked current."""
    state = State(str(tmp_path / "state"), "s3://a", "s3://b", {})
    state.write_table("failures.parquet", [{"rel": "x", "outcome": "failed"}])
    assert (tmp_path / "state" / "failures.parquet").exists()
    state.write_table("failures.parquet", [])
    assert not (tmp_path / "state" / "failures.parquet").exists()
    state.write_table("failures.parquet", [])  # and none to remove is fine
