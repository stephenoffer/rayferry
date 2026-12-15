"""Run state and the run's record, written to the state directory."""

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import Spec
from rayferry.state import State


def test_tables_keep_columns_the_first_row_lacks(tmp_path: Path) -> None:
    """The timeline mixes node and endpoint rows, and a node's rates appear only once
    measured: no column may be dropped for missing from the first row."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    state.write_table("t.parquet", [{"node": "n1"}, {"node": "n1", "use_rx": 2.0},
                                    {"node": "", "endpoint": "e", "cap": 5.0}])
    assert pq.read_table(tmp_path / "state" / "t.parquet").to_pylist() == [
        {"node": "n1", "use_rx": None, "endpoint": None, "cap": None},
        {"node": "n1", "use_rx": 2.0, "endpoint": None, "cap": None},
        {"node": "", "use_rx": None, "endpoint": "e", "cap": 5.0},
    ]


def test_the_summary_shows_how_long_units_took_against_their_prediction(tmp_path: Path) -> None:
    ledger = Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}))
    ledger.unit_done("parts", predicted=5.0, task=6.0, wall=7.0)
    ledger.unit_done("parts", predicted=5.0, task=6.5, wall=7.5)
    assert ledger.summary(10.0)["units"] == {
        "parts": {"n": 2, "predicted_s": 10, "task_s": 12, "wall_s": 14}}


def test_a_run_without_failures_removes_an_earlier_runs_list(tmp_path: Path) -> None:
    """Rerunning a failed command in the same state directory and succeeding left the old
    failures.parquet behind, which then looked current."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    state.write_table("failures.parquet", [{"rel": "x", "outcome": "failed"}])
    assert (tmp_path / "state" / "failures.parquet").exists()
    state.write_table("failures.parquet", [])
    assert not (tmp_path / "state" / "failures.parquet").exists()
    state.write_table("failures.parquet", [])  # and none to remove is fine


def test_an_unreadable_state_directory_is_not_a_first_run(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A store that failed while run.json was read made the run start afresh, and the
    interrupted run's open uploads were forgotten."""
    where = Spec(str(tmp_path / "state"))
    State(where, "s3://a", "s3://b", {})
    # run.json twice, then uploads.json; and run.json for the last run
    read, answers = Posix.read, [ConnectionResetError(), None, None, PermissionError()]

    def flaky(self: Posix, *args: Any) -> Any:
        if answers and (error := answers.pop(0)):
            raise error
        return read(self, *args)

    monkeypatch.setattr(Posix, "read", flaky)
    assert State(where, "s3://a", "s3://b", {}).resumed  # a dropped connection is retried
    with pytest.raises(PermissionError):
        State(where, "s3://a", "s3://b", {})


def test_a_failed_record_of_open_uploads_is_written_by_the_next_flush(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """One S3 error while the upload list was saved stopped the whole run."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    state.upload_opened("big", "u1", 10, None, ())
    with monkeypatch.context() as m:
        m.setattr(Posix, "write", lambda *_: (_ for _ in ()).throw(ConnectionResetError()))
        state.flush(100.0)
    state.flush(101.0)  # too soon to try again
    assert state.read_json("uploads.json") is None
    state.flush(105.0)
    assert state.read_json("uploads.json")["big"]["upload_id"] == "u1"
