"""Run state and the run's record, written to the state directory."""

import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pyarrow.parquet as pq
import pytest

from rayferry import TransferError, ledger
from rayferry.backends.base import redact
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
    ledger.unit_done("parts", predicted=5.0, task=6.0, wall=7.0, peak=300_000_000)
    ledger.unit_done("parts", predicted=5.0, task=6.5, wall=7.5, peak=200_000_000)
    assert ledger.summary(10.0)["units"] == {
        "parts": {"n": 2, "predicted_s": 10, "task_s": 12, "wall_s": 14, "peak_mb": 300}}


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


def test_the_state_directory_is_its_owners(tmp_path: Path) -> None:
    """It names every file that failed, and anyone on the machine could read it."""
    where = Spec(str(tmp_path / "state"))
    lock = hold(where)
    assert lock is not None
    State(where, "s3://a", "s3://b", {})
    lock.close()
    assert stat.S_IMODE((tmp_path / "state").stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "state" / "run.json").stat().st_mode) == 0o600
    (tmp_path / "shared").mkdir(mode=0o755)
    lock = hold(Spec(str(tmp_path / "shared")))
    assert lock is not None
    lock.close()
    assert stat.S_IMODE((tmp_path / "shared").stat().st_mode) == 0o755  # someone chose that


@pytest.mark.parametrize(("uri", "shown"), [
    ("sftp://me:s3cret@host:22/data", "sftp://me@host:22/data"),
    ("https://a.blob.core.windows.net/c/p?sv=1&sig=s3cret", "https://a.blob.core.windows.net/c/p"),
    ("abfss://c@a.dfs.core.windows.net/p?sig=s3cret", "abfss://c@a.dfs.core.windows.net/p"),
    ("https://a.blob.core.windows.net?sig=s3cret", "https://a.blob.core.windows.net"),
    ("s3://anonymous@bucket/a?b", "s3://anonymous@bucket/a?b"),
    ("abfss://c@a.dfs.core.windows.net/p", "abfss://c@a.dfs.core.windows.net/p"),
    ("/data/a:b@c", "/data/a:b@c"),
    ("zip://::https://h/x.zip?X-Amz-Signature=s3cret", "zip://::https://h/x.zip"),
    ("zip://a.csv::ftp://u:s3cret@h/x.zip", "zip://a.csv::ftp://u@h/x.zip"),
    ("simplecache::https://h/x?sig=a::s3cret", "simplecache::https://h/x"),
    ("s3://b/a::b?c", "s3://b/a::b?c"),
])
def test_addresses_are_written_down_without_passwords(uri: str, shown: str) -> None:
    assert redact(uri) == shown


def test_a_new_password_finds_the_same_state() -> None:
    dst = Spec("/data")
    assert default_dir(Spec("sftp://me:old@host/p"), dst) == (
        default_dir(Spec("sftp://me:new@host/p"), dst)) != default_dir(
        Spec("sftp://you:old@host/p"), dst)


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


def test_the_timeline_of_a_long_run_stays_small(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ten rows a second for a week is more than the driver can hold."""
    monkeypatch.setattr(ledger, "MAX_ROWS", 10)
    book = scanned()
    for t in range(200):
        book.timeline(float(t), {}, {"e": SimpleNamespace(cap=1.0)}, {}, {})
        assert len(book.rows) <= 11
    times = [r["t"] for r in book.rows]
    assert len(times) > 4 and times[0] < 10 and times[-1] > 150  # all of it, less finely


def test_the_list_of_copied_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ledger, "COPIED_ROWS", 2)
    book = Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}), manifest=True)
    for i in range(5):
        book.finished(FileMeta(f"f{i}", i, version=f"v{i}", crc32c=7), 255 if i else None)
    book.save()
    parts = sorted((tmp_path / "state").glob("copied-*.parquet"))
    rows = [row for part in parts for row in pq.read_table(part).to_pylist()]
    assert len(parts) == 3 and [(r["rel"], r["size"], r["version"], r["crc32c"]) for r in rows] == [
        (f"f{i}", i, f"v{i}", "000000ff" if i else "00000007") for i in range(5)]
    plain = Ledger(State(Spec(str(tmp_path / "other")), "s3://a", "s3://b", {}))
    plain.finished(FileMeta("f", 1))
    plain.save()
    assert not list((tmp_path / "other").glob("copied-*"))


def test_a_killed_run_has_listed_all_but_the_last_minutes(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ledger, "COPIED_EVERY", -1.0)
    book = Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}), manifest=True)
    book.finished(FileMeta("f", 1))
    assert len(list((tmp_path / "state").glob("copied-*.parquet"))) == 1  # before save()


def test_a_run_in_which_everything_fails_does_not_fill_the_driver(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ledger, "PACKED", 100)
    book = Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}))
    for i in range(250):
        book.record(f"f{i}", "failed", "denied")
        assert len(book.failures.latest) < 100
    book.removed.add(*({"rel": f"r{i}"} for i in range(30)))
    s = book.summary(1.0)
    assert s["first_problems"] == [f"failed: f{i}: denied" for i in range(10)]
    assert s["first_removed"] == [f"r{i}" for i in range(10)] and s["failed"] == 250
    book.save()
    assert pq.read_table(tmp_path / "state" / "failures.parquet").to_pylist() == [
        {"rel": f"f{i}", "outcome": "failed", "detail": "denied"} for i in range(250)]
    assert pq.read_table(tmp_path / "state" / "removed.parquet")["rel"].to_pylist() == [
        f"r{i}" for i in range(30)]
    Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {})).save()
    assert not list((tmp_path / "state").glob("*.parquet"))  # nothing failed in this one


@pytest.mark.parametrize(("error", "kept"), [
    ("gone: https://me:s3cret@host/f", "gone: https://me@host/f"),
    ("gone: https://me@corp.com:s3cret@host/f", "gone: https://me@corp.com@host/f"),
    ("gone: https://me:s3@cret@host/f", "gone: https://me@host/f"),
    ("gone: 'https://host/f?X-Amz-Signature=s3cret&x=1' (404)", "gone: 'https://host/f' (404)"),
    ("gone: http://host:9000/a@b s3://b/what?", "gone: http://host:9000/a@b s3://b/what?"),
])
def test_errors_are_written_down_without_passwords(error: str, kept: str) -> None:
    """fsspec's "not found" for a web address is the whole address."""
    book = scanned()
    book.record("f", "failed", error)
    assert book.failures.first[0]["detail"] == kept
    assert "s3cret" not in str(book.summary(1.0, stopped="sftp://me:s3cret@host is gone"))


def test_a_dry_run_makes_a_private_state_directory_too(tmp_path: Path) -> None:
    before = os.umask(0o022)
    try:
        state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}, readonly=True)
        state.write_table("removed.parquet", [{"rel": "f"}], dry=True)
    finally:
        os.umask(before)
    assert stat.S_IMODE((tmp_path / "state").stat().st_mode) == 0o700


def test_state_in_a_store_that_checks_writes_has_checksums(tmp_path: Path) -> None:
    """A bucket with Object Lock refuses a write without one."""
    state, sent = State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}), []
    for wants in (True, False):
        state.store = cast(Any, SimpleNamespace(
            caps=SimpleNamespace(always_crc=wants), write=lambda *a: sent.append(a[-1])))
        state._write("run.json", b"123456789")
    assert sent == [0xE3069283, None]  # CRC32C's published check value


def test_a_list_that_cannot_be_written_yet_is_kept(tmp_path: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ledger, "COPIED_ROWS", 2)
    book = Ledger(State(Spec(str(tmp_path / "state")), "s3://a", "s3://b", {}), manifest=True)
    write = book.state.write_table

    def down(*_: Any, **__: Any) -> None:
        raise OSError("no")

    monkeypatch.setattr(book.state, "write_table", down)
    for i in range(3):
        book.finished(FileMeta(f"f{i}", i))
    monkeypatch.setattr(book.state, "write_table", write)
    book.save()
    [part] = (tmp_path / "state").glob("copied-*.parquet")
    assert pq.read_table(part).num_rows == 3
