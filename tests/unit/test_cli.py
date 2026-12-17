"""Parsing the command line, and the summary people read."""

import argparse
import json
import os
from typing import Any

import pytest

from rayferry import cli
from rayferry.cli import describe, duration, eta, size


@pytest.mark.parametrize(("text", "expected"), [
    ("512", 512), ("64K", 64 << 10), ("64k", 64 << 10), ("1.5G", 3 << 29), ("10MiB", 10 << 20),
    ("2TB", 2 << 40), ("100b", 100)])
def test_sizes_are_binary(text: str, expected: int) -> None:
    assert size(text) == expected


@pytest.mark.parametrize(("text", "expected"), [
    ("90", 90), ("30s", 30), ("15m", 900), ("2h", 7200), ("7d", 604800), ("1w", 604800)])
def test_durations(text: str, expected: float) -> None:
    assert duration(text) == expected


@pytest.mark.parametrize("bad", ["", "ten", "5X", "-1K"])
def test_bad_sizes_say_what_was_expected(bad: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="not a size"):
        size(bad)


def test_one_line_summary() -> None:
    s = {"files": 1200, "bytes": 5e9, "seconds": 10.0, "bytes_per_s": 5e8, "files_planned": 1200,
         "bytes_planned": 5e9, "same": 30, "failed": 2, "skipped": 0, "state_dir": "/tmp/st"}
    assert describe(s) == ("rayferry: copied 1,200 files, 5.0 GB in 10 s (4.00 Gbit/s); "
                           "30 same, 2 failed; see /tmp/st/failures.parquet")
    assert describe({**s, "failed": 0, "special": 4}).endswith(
        "30 same, 4 left out; see /tmp/st/failures.parquet")
    assert describe({**s, "dry_run": True, "failed": 0}) == (
        "rayferry: would copy 1,200 files, 5.0 GB; 30 same")
    assert describe({**s, "failed": 0, "removed": 3}).endswith(
        "30 same, 3 removed; see /tmp/st/removed.parquet")


def test_a_mistake_in_an_option_exits_2_and_says_so(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        cli.main(["copy", "a", "b", "--dst-opt", "storage_class"])
    assert stopped.value.code == 2 and "not KEY=VALUE" in capsys.readouterr().err

    def refuse(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        assert kw["dst_options"] == {"ssse": "a=b"}
        raise ValueError("s3://b has no option ssse")

    monkeypatch.setattr(cli, "transfer", refuse)
    assert cli.main(["copy", "a", "b", "--dst-opt", "ssse=a=b"]) == 2
    assert "no option ssse" in capsys.readouterr().err


def test_time_left_follows_whichever_of_bytes_and_files_is_slower() -> None:
    p = {"bytes": 8e9, "bytes_resumed": 90e9, "bytes_planned": 100e9,
         "bytes_per_s": 1e9,  # bytes: 2 s left, as an earlier attempt sent 90 GB
         "files": 400_000, "files_planned": 1_000_000}  # files at 2,000/s: 300 s left
    assert eta(p, 2000.0) == "  ~5 min left"
    assert eta(p, 0.0) == "  ~2 s left"
    assert eta({**p, "files": 1_000_000}, 2000.0) == ""


def test_only_the_summary_reaches_stdout(monkeypatch: pytest.MonkeyPatch,
                                         capfd: pytest.CaptureFixture[str]) -> None:
    """Something wrote to stdout ahead of the summary on an 8-node run, and the JSON no
    longer parsed. Whatever writes to file descriptor 1 during a run now goes to stderr."""
    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        os.write(1, b"native library chatter\n")
        print("a stray print")
        return {"files": 1, "bytes": 1, "seconds": 1.0, "bytes_per_s": 1.0, "failed": 0,
                "files_planned": 1, "bytes_planned": 1, "state_dir": "/tmp/st",
                "status": "complete"}

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "/a", "/b"]) == 0
    out, err = capfd.readouterr()
    assert json.loads(out)["files"] == 1
    assert "native library chatter" in err and "a stray print" in err


@pytest.mark.parametrize(("status", "code"), [("complete", 0), ("partial", 1)])
def test_the_exit_code_says_whether_everything_was_copied(
        status: str, code: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """A folder that could not be read left its files behind, and the command exited 0."""
    s = {"files": 1, "bytes": 1, "seconds": 1.0, "bytes_per_s": 1.0, "failed": 0, "special": 1,
         "files_planned": 1, "bytes_planned": 1, "state_dir": "/tmp/st", "status": status}
    monkeypatch.setattr(cli, "transfer", lambda src, dst, **kw: s)
    assert cli.main(["copy", "/a", "/b", "-q"]) == code
    assert cli.main(["copy", "/a", "/b", "-q", "--dry-run"]) == code
    assert cli.main(["scan", "/a", "-q"]) == 0  # nothing was to be copied


def test_limits_reach_the_transfer(monkeypatch: pytest.MonkeyPatch) -> None:
    given: dict[str, Any] = {}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        given.update(kw)
        raise ValueError("enough")

    monkeypatch.setattr(cli, "transfer", fake)
    cli.main(["copy", "/a", "/b", "--max-connections", "7", "--manifest"])
    assert given["max_connections"] == 7 and given["manifest"] is True
