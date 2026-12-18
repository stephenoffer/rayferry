"""The benchmarks' own safety and honesty: what they delete, what counts as a finished copy, and
that a method which hangs ends."""

import importlib
import json
import math
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import baselines
import faults
import gen_dataset
import pytest
import run_bench
import verify
import wipe


@pytest.mark.parametrize("script", ["run_bench", "node_loss", "faults", "gen_dataset", "verify",
                                    "survey"])
def test_every_script_starts(script: str, monkeypatch: pytest.MonkeyPatch,
                             capsys: pytest.CaptureFixture[str]) -> None:
    """Only Ray Data needs pandas, which the tests do without. Then not even --help worked."""
    monkeypatch.setattr(sys, "argv", [script, "--help"])
    with pytest.raises(SystemExit) as ended:
        importlib.import_module(script).main()
    assert ended.value.code == 0 and "usage" in capsys.readouterr().out


# -- what they delete ------------------------------------------------------------------------


def test_a_script_deletes_only_the_folder_it_made(tmp_path: Path) -> None:
    """It emptied the destination it was given, whatever was there."""
    (tmp_path / "mine").write_text("x")
    one, two = (wipe.own_folder("/data", str(tmp_path)) for _ in "ab")
    assert one != two and Path(one).parent == tmp_path
    wipe.wipe(one)  # not there yet
    Path(one, "sub").mkdir(parents=True)
    Path(one, "sub", "f").write_text("x")
    wipe.wipe(one)
    assert [p.name for p in tmp_path.iterdir()] == ["mine"]


def test_copies_do_not_go_into_their_source(tmp_path: Path) -> None:
    for dst in ("s3://b/data", "s3://b/data/runs/"):
        with pytest.raises(ValueError, match="inside the source"):
            wipe.own_folder("s3://b/data/", dst)
    assert wipe.own_folder("s3://b/data", "s3://b/data-runs").startswith("s3://b/data-runs/run-")


@pytest.mark.parametrize("uri", ["/", "file:///", "s3://bucket", "s3://bucket/"])
def test_a_whole_store_is_never_wiped(uri: str) -> None:
    with pytest.raises(ValueError, match="refusing"):
        wipe.wipe(uri)


@pytest.mark.parametrize(("keys", "aborted"), [({"data/a", "data/b"}, ["data/a"]),
                                               (None, ["data/a", "data/theirs"])])
def test_the_generator_aborts_only_uploads_of_its_own_files(keys: set[str] | None,
                                                            aborted: list[str]) -> None:
    done = list[str]()
    pages = [{"Uploads": [{"Key": k, "UploadId": "1"} for k in ("data/a", "data/theirs")]}, {}]
    s3 = SimpleNamespace(
        exceptions=SimpleNamespace(NoSuchUpload=KeyError),
        abort_multipart_upload=lambda Key, **_: done.append(Key),
        get_paginator=lambda _: SimpleNamespace(paginate=lambda **_: pages))
    wipe.abort_uploads(s3, "bucket", "data/", keys)
    assert sorted(done) == aborted


def test_the_generator_knows_its_files_before_it_writes_any() -> None:
    first, again = (gen_dataset.files_of(gen_dataset.MIX[1], 0.01, 1 << 30) for _ in "ab")
    assert first == again and len({key for key, _, _ in first}) == len(first) > 0


# -- what counts as a copy -------------------------------------------------------------------

WANT = {"a": 10, "b": 20}


@pytest.mark.parametrize(("there", "wrong"), [
    ({"a": 10, "b": 20}, {}),
    ({"a": 10, "c": 20}, {"missing": ["b"], "extra": ["c"]}),  # as many files, as many bytes
    ({"a": 20, "b": 10}, {"wrong size": ["a", "b"]}),
    ({}, {"missing": ["a", "b"]}),
])
def test_names_and_sizes_are_compared_not_counts(there: dict[str, int],
                                                 wrong: dict[str, list[str]]) -> None:
    assert {k: v for k, v in verify.compare(WANT, there).items() if v} == wrong


@pytest.mark.parametrize(("result", "there", "ended", "right"), [
    ({}, WANT, "complete", 30),
    ({"exit": 0}, {"a": 10}, "partial", 10),  # it says it copied everything
    ({"exit": 1}, WANT, "partial", 30),  # everything is there, and it says it failed
    ({"exit": baselines.TIMED_OUT}, {"a": 10}, "timed out", 10),
    ({"error": "RuntimeError()"}, {}, "error", 0),
])
def test_a_run_is_complete_only_if_it_says_so_and_it_is(
        result: dict[str, Any], there: dict[str, int], ended: str, right: int) -> None:
    row = run_bench.judge(result, WANT, there, verify.compare(WANT, there))
    assert (row["ended"], row["right_bytes"], row["missing_bytes"]) == (ended, right, 30 - right)


def test_the_time_of_half_a_copy_is_not_in_the_median() -> None:
    def row(ended: str, seconds: float) -> dict[str, Any]:
        return {"method": "m", "ended": ended, "seconds": seconds, "gbps": 1.0, "wrong_files": 0,
                "missing_bytes": 0}

    lines = run_bench.table([row("complete", 100), row("partial", 5), row("complete", 120),
                             row("timed out", 900)]).splitlines()[2:]
    assert [[c.strip() for c in line.split("|")[2:5]] for line in lines] == [
        ["complete", "2", "110 (100-120)"], ["partial", "1", "5 (5-5)"],
        ["timed out", "1", "900 (900-900)"]]


def test_one_run_that_cannot_be_measured_does_not_lose_the_rest(
        monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_: Any) -> None:
        raise OSError("the store is away")

    monkeypatch.setattr(run_bench, "measure", broken)
    row = run_bench.run("full", "src", "dst", [], WANT)
    assert row["ended"] == "error" and "the store is away" in row["error"]
    assert "error" in run_bench.table([row])


def test_results_are_strict_json(tmp_path: Path) -> None:
    out = tmp_path / "new" / "out.json"
    run_bench.save(str(out), {"a": math.nan, "b": [math.inf, 1.5], "c": ({"d": "NaN"},)})

    def refuse(name: str) -> None:
        raise AssertionError(name)

    assert json.loads(out.read_text(), parse_constant=refuse) == {
        "a": None, "b": [None, 1.5], "c": [{"d": "NaN"}]}


def test_a_node_that_did_not_answer_is_not_a_drop_in_speed() -> None:
    rows = [{"t": float(i), "nodes": 2 if i % 3 else 1, "rx": 100.0 if i % 3 else 50.0}
            for i in range(40)]
    assert run_bench.shape(rows, "rx") == {"rx_steady": 100.0, "rx_t90": 1.0, "rx_cv": 0.0}
    assert run_bench.shape([], "rx") == {}


# -- every byte ------------------------------------------------------------------------------


def test_a_file_that_ends_early_has_no_checksum(tmp_path: Path) -> None:
    """It had that of the bytes there were, which a copy cut short at the same place matches."""
    (tmp_path / "f").write_bytes(b"x" * 100)
    fs, path = verify.pafs.FileSystem.from_uri(str(tmp_path / "f"))
    assert verify.crc_of(fs, path, 0, 100) == verify.google_crc32c.value(b"x" * 100)
    assert verify.crc_of(fs, path, 10, 0) == 0
    with pytest.raises(EOFError, match="ends 20 bytes before"):
        verify.crc_of(fs, path, 0, 120)


def test_pieces_come_in_batches_and_none_is_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify, "PIECE", 10)
    monkeypatch.setattr(verify, "BATCH_BYTES", 25)
    files = {"a": 0, "b": 34, "c": 10, **{f"d{i:05}": 0 for i in range(6000)}}
    batches = list(verify.batches(files))
    assert max(len(b) for b in batches) == 5000
    assert all(sum(n for _, _, n in b) <= 30 for b in batches)
    got = dict.fromkeys(files, 0)
    for key, start, length in (piece for batch in batches for piece in batch):
        assert start == got[key]
        got[key] += length
    assert got == files and list(verify.batches({})) == []


# -- methods that hang, and faults that do not happen ----------------------------------------


def test_a_method_that_hangs_is_ended_with_all_it_started(tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the command-line tools had a deadline, and what they had started lived on."""
    monkeypatch.setattr(baselines, "TIMEOUT", 1.0)
    monkeypatch.setattr(baselines, "GRACE", 0.5)
    pid = tmp_path / "pid"
    started = time.monotonic()
    code = baselines.run_command(
        ["sh", "-c", f"trap '' TERM; sleep 300 & echo $! > {pid}; wait; sleep 300"])
    assert code == baselines.TIMED_OUT and time.monotonic() - started < 30
    for _ in range(100):  # it goes when the system gets round to it
        try:
            os.kill(int(pid.read_text()), 0)
        except ProcessLookupError:
            break
        time.sleep(0.1)
    else:
        pytest.fail("what the command had started still runs")
    assert baselines.run_command(["sh", "-c", "exit 3"]) == 3


@pytest.mark.parametrize(("waits", "alive", "seen"), [
    ([True], ["b"], set()),  # over before the first fault
    ([False, True], ["b"], set()),  # and before the second
    ([False, False], ["b"], {"node_lost_at", "network_degraded_at", "netem"}),
    ([False, False, True], ["a", "b"], {"network_degraded_at", "netem"}),  # the node lived on
])
def test_only_faults_that_happened_are_recorded(monkeypatch: pytest.MonkeyPatch, waits: list[bool],
                                                alive: list[str], seen: set[str]) -> None:
    """A copy that ended before any fault counted as one that had survived them."""
    task = SimpleNamespace(options=lambda **_: SimpleNamespace(remote=lambda *_: "ref"))
    monkeypatch.setattr(faults, "kill_raylet", task)
    monkeypatch.setattr(faults, "degrade", task)
    monkeypatch.setattr(faults, "on_node", lambda _: None)
    monkeypatch.setattr(faults, "alive_nodes", lambda: alive)
    monkeypatch.setattr(faults.ray, "get", lambda *_, **__: "qdisc netem loss 10%")
    answers, events = iter(waits), dict[str, Any]()
    over: Any = SimpleNamespace(wait=lambda _: next(answers))
    faults.inject(["a", "b"], 0.0, over, events)
    assert events.keys() == seen


def test_a_fault_that_fails_is_recorded_as_that(monkeypatch: pytest.MonkeyPatch) -> None:
    def away(**_: Any) -> Any:
        raise RuntimeError("no such node")

    monkeypatch.setattr(faults, "kill_raylet", SimpleNamespace(options=away))
    monkeypatch.setattr(faults, "on_node", lambda _: None)
    events = dict[str, Any]()
    over: Any = SimpleNamespace(wait=lambda _: False)
    faults.inject(["a", "b"], 0.0, over, events)
    assert "no such node" in events["injector_error"] and "node_lost_at" not in events
