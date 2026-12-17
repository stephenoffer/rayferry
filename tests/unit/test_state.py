"""Run state and the run's record, written to the state directory."""

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from rayferry import TransferError
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, Spec
from rayferry.scan import ScanInfo
from rayferry.state import State, default_dir, hold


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
    # run.json twice, then uploads.json and pending.json; and run.json for the last run
    read, answers = Posix.read, [ConnectionResetError(), None, None, None, PermissionError()]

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


def test_changed_options_start_a_new_run_and_keep_its_uploads(tmp_path: Path) -> None:
    """Rerun with --overwrite always, files the first run had copied were taken for done."""
    where = Spec(str(tmp_path / "state"))
    first = State(where, "s3://a", "s3://b", {"overwrite": "if-different"})
    first.upload_opened("big", "u1", 10, "v", ())
    first.flush(100.0)
    second = State(where, "s3://a", "s3://b", {"overwrite": "always"})
    assert not second.resumed and second.run["attempt"] == 1 and "big" in second.uploads
    second.finish({}, complete=True)  # with filters that left big out
    third = State(where, "s3://a", "s3://b", {"overwrite": "always"})
    assert not third.resumed and "big" in third.uploads
    assert State(where, "s3://a", "s3://c", {"overwrite": "always"}).uploads == {}


def test_one_uri_on_two_services_is_two_runs(tmp_path: Path) -> None:
    here, there = (Spec("s3://b/x", (("endpoint_url", url),)) for url in ("http://a", "http://b"))
    plain = Spec("s3://b/x", (("storage_class", "STANDARD"),))
    to = Spec("/data")
    assert len({default_dir(s, to) for s in (here, there, plain)}) == 3
    assert default_dir(plain, to) == default_dir(Spec("s3://b/x"), to)
    assert default_dir(Spec("/old\udce9"), to) != default_dir(Spec("/old\udce8"), to)
    where = Spec(str(tmp_path / "state"))
    State(where, "s3://b/x", "/data", {}, stores=("s3://a/b", "file:///data"))
    assert not State(where, "s3://b/x", "/data", {}, stores=("s3://b/b", "file:///data")).resumed


def test_a_damaged_state_file_stops_the_run(tmp_path: Path) -> None:
    """It was taken for a first run, which forgot the uploads that the file had listed."""
    where = Spec(str(tmp_path / "state"))
    State(where, "s3://a", "s3://b", {})
    (tmp_path / "state" / "uploads.json").write_text('{"big": {"upl')
    with pytest.raises(TransferError, match=r"uploads\.json .* is damaged"):
        State(where, "s3://a", "s3://b", {})
    (tmp_path / "state" / "uploads.json").unlink()
    (tmp_path / "state" / "profile.json").write_text("{")  # only speeds
    assert State(where, "s3://a", "s3://b", {}).read_json("profile.json", vital=False) is None


def test_one_run_at_a_time_uses_a_state_directory(tmp_path: Path) -> None:
    """Two runs of one command overwrote each other's record of open uploads."""
    where = Spec(str(tmp_path / "state"))
    first = hold(where)
    with pytest.raises(TransferError, match="another run"):
        hold(where)
    assert first is not None
    first.close()
    second = hold(where)
    assert second is not None
    second.close()
    assert hold(Spec("memory://state")) is None


def test_a_new_upload_is_recorded_at_once(tmp_path: Path) -> None:
    """A driver killed within 5 s of opening one left it open for good, and unlisted."""
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})
    state.upload_opened("one", "u1", 10, "v", ())
    state.flush(100.0)
    state.upload_opened("two", "u2", 10, "v", ())
    state.flush(101.0)
    assert set(state.read_json("uploads.json")) == {"one", "two"}
    state.part_done("one", 1, "e", None)  # parts can wait: they are only sent again
    state.flush(102.0)
    assert state.read_json("uploads.json")["one"]["done"] == {}


def test_deletes_and_aborts_still_owed_outlive_the_run(tmp_path: Path) -> None:
    where = Spec(str(tmp_path / "state"))
    first = State(where, "s3://a", "s3://b", {})
    for rel in ("a", "b"):
        first.spent(FileMeta(rel, 3, version="v"))
    first.upload_opened("big", "u1", 10, "v", ())
    for upload in ("u1", "u2", "u3"):
        first.aborting("big", upload)
    first.settled("b")
    first.aborted("u3")
    first.flush(100.0)
    second = State(where, "s3://a", "s3://b", {})
    assert second.deletes == {"a": ["v", 3]}
    assert second.aborts == {"u2": "big"}  # u1 is still listed as open, so it may go on
    assert State(where, "s3://a", "s3://c", {}).deletes == {}


def scanned(*special: str) -> Ledger:
    book = Ledger(State(Spec("memory://status"), "s3://a", "s3://b", {}, readonly=True))
    book.scanned(ScanInfo(special=[(f"f{i}", why) for i, why in enumerate(special)]))
    return book


def test_a_run_that_left_data_behind_is_partial() -> None:
    """One with an unreadable folder looked like any other run that had finished."""
    assert scanned("fifo", "broken-symlink", "dir-symlink").summary(1.0)["status"] == "complete"
    for why in ("permission-denied", "archived", "not-utf8"):
        assert scanned("fifo", why).summary(1.0)["status"] == "partial"
    failed = scanned()
    failed.record("f", "failed")
    assert failed.summary(1.0)["status"] == "partial"
    assert failed.summary(1.0, stopped="interrupted")["status"] == "stopped"
