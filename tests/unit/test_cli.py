"""Parsing the command line, and the summary people read."""

import argparse
import ast
import json
import logging
import os
import shlex
import subprocess
from pathlib import Path
from typing import Any, cast

import pytest

from rayferry import TransferError, cli, config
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
    assert describe({**s, "failed": 0, "vanished": 1}).endswith(
        "30 same, 1 vanished; see /tmp/st/failures.parquet")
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
    p = {"listing": False, "bytes": 8e9, "bytes_resumed": 90e9, "bytes_planned": 100e9,
         "bytes_per_s": 1e9,  # bytes: 2 s left, as an earlier attempt sent 90 GB
         "files": 400_000, "files_planned": 1_000_000}  # files at 2,000/s: 300 s left
    assert eta(p, 2000.0) == "  ~5 min left"
    assert eta(p, 0.0) == "  ~2 s left"
    assert eta({**p, "files": 1_000_000}, 2000.0) == ""
    assert eta({**p, "listing": True}, 2000.0) == "  still listing"  # the totals still grow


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


DONE = {"files": 1, "bytes": 1, "seconds": 1.0, "bytes_per_s": 1.0, "failed": 0,
        "files_planned": 1, "bytes_planned": 1, "state_dir": "/tmp/st", "status": "complete"}


def test_every_line_of_json_progress_says_what_it_is(
        monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    """The summary came last in many lines, so a program could not read the output by line."""
    def fake(src: str, dst: str, progress: Any, **kw: Any) -> dict[str, Any]:
        progress({"t": 1.0, "files": 0})
        return DONE

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "/a", "/b", "--json-progress"]) == 0
    assert [json.loads(line) for line in capfd.readouterr().out.splitlines()] == [
        {"event": "progress", "t": 1.0, "files": 0}, {"event": "summary", **DONE}]


@pytest.mark.parametrize("as_json", [False, True])
@pytest.mark.parametrize("terminated", [False, True])
def test_a_run_that_stops_still_prints_its_summary(
        as_json: bool, terminated: bool, monkeypatch: pytest.MonkeyPatch,
        capfd: pytest.CaptureFixture[str]) -> None:
    stopped = {**DONE, "status": "stopped"}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        error = TransferError("stopped: interrupted", stopped)
        if terminated:
            raise SystemExit(15) from error
        raise error

    monkeypatch.setattr(cli, "transfer", fake)
    args = ["copy", "/a", "/b", *(["--json-progress"] if as_json else [])]
    if terminated:
        with pytest.raises(SystemExit):
            cli.main(args)
    else:
        assert cli.main(args) == 1
    out, err = capfd.readouterr()
    assert json.loads(out) == ({"event": "summary", **stopped} if as_json else stopped)
    assert "copied 1 files" in err


def test_a_missing_package_is_no_traceback(monkeypatch: pytest.MonkeyPatch,
                                           capfd: pytest.CaptureFixture[str]) -> None:
    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        raise ModuleNotFoundError("boto3 is not installed")

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "s3://a", "/b"]) == 1
    assert capfd.readouterr().err == "rayferry: boto3 is not installed\n"


def test_a_list_of_files_has_one_to_a_line(monkeypatch: pytest.MonkeyPatch,
                                           tmp_path: Path) -> None:
    given: dict[str, Any] = {}
    monkeypatch.setattr(cli, "transfer", lambda src, dst, **kw: given.update(kw) or DONE)
    (tmp_path / "list").write_bytes("# wanted\r\n a b \r\n\n./#c\nd\u2028e\n".encode())
    cli.main(["copy", "/a", "/b", "--files-from", str(tmp_path / "list")])
    assert given["files_from"] == ["a b", "./#c", "d\u2028e"]


def test_limits_reach_the_transfer(monkeypatch: pytest.MonkeyPatch) -> None:
    given: dict[str, Any] = {}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        given.update(kw)
        raise ValueError("enough")

    monkeypatch.setattr(cli, "transfer", fake)
    cli.main(["copy", "/a", "/b", "--max-connections", "7", "--manifest"])
    assert given["max_connections"] == 7 and given["manifest"] is True


def test_python_m_runs_main_once_everything_is_defined() -> None:
    """Run as python -m rayferry.cli, the module runs top to bottom: a summary described by a
    function defined below the main guard was a NameError."""
    tree = ast.parse(Path(cli.__file__).read_text())
    last = tree.body[-1]
    assert isinstance(last, ast.If) and "__main__" in ast.unparse(last.test)



def test_every_option_says_what_it_does() -> None:
    """--overwrite, --verify, --server-side, --include, --exclude and --symlinks said nothing
    in --help, and the choices alone don't say what each does or which is the default."""
    sub = next(a for a in cli._parser()._actions if isinstance(a, argparse._SubParsersAction))
    silent = [f"{name} {a.option_strings[0]}" for name, p in sub.choices.items()
              for a in p._actions if a.option_strings and not a.help]
    assert silent == []


def test_vv_shows_the_workers_output_and_log_file_keeps_the_log(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Hundreds of failed uploads went unseen: Ray's workers printed them, and nothing showed what
    they print."""
    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        logging.getLogger("rayferry").warning("a node is slow")
        return {"files": 1, "bytes": 1, "seconds": 1.0, "bytes_per_s": 1.0, "failed": 0,
                "files_planned": 1, "bytes_planned": 1, "state_dir": "/tmp/st",
                "status": "complete"}

    monkeypatch.setattr(cli, "transfer", fake)
    monkeypatch.setenv("RAYFERRY_WORKER_LOGS", "")  # unset by teardown, as main sets it
    log = tmp_path / "run.log"
    root = logging.getLogger()
    before = list(root.handlers)
    try:
        assert cli.main(["copy", "/a", "/b", "-q", "-vv", "--log-file", str(log)]) == 0
    finally:
        for h in set(root.handlers) - set(before):
            root.removeHandler(h)
            h.close()
    assert os.environ["RAYFERRY_WORKER_LOGS"] == "1"
    assert "WARNING a node is slow" in log.read_text()


def test_bash_completion_completes_commands_options_and_their_choices(
        tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["completion", "bash"]) == 0
    script = tmp_path / "rayferry.bash"
    script.write_text(capfd.readouterr().out)

    def complete(*words: str) -> list[str]:
        line = " ".join(shlex.quote(w) for w in ("rayferry", *words))
        run = subprocess.run(["bash", "-c", f'source "$0"; COMP_WORDS=({line}); '
                              f'COMP_CWORD={len(words)}; _rayferry; echo "${{COMPREPLY[*]}}"',
                              str(script)], capture_output=True, text=True, check=True)
        return run.stdout.split()

    assert {"copy", "compact", "convert"} <= set(complete("co"))
    assert complete("copy", "--overw") == ["--overwrite"]
    assert complete("copy", "--overwrite", "") == ["never", "if-different", "if-size-differs",
                                                    "always"]
    assert complete("sync", "--max-del") == ["--max-delete"]
    # --overwrite=<TAB>: bash splits the word at "="
    assert complete("copy", "--overwrite", "=") == ["never", "if-different",
                                                     "if-size-differs", "always"]
    assert complete("copy", "--overwrite", "=", "if") == ["if-different", "if-size-differs"]
    assert complete("completion", "") == ["bash", "zsh", "fish"]


def test_zsh_and_fish_completion(capfd: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["completion", "zsh"]) == 0
    assert capfd.readouterr().out.startswith("autoload -U +X bashcompinit && bashcompinit\n")
    assert cli.main(["completion", "fish"]) == 0
    fish = capfd.readouterr().out
    assert ("complete -c rayferry -n '__fish_seen_subcommand_from copy' -l overwrite -xa "
            "'never if-different if-size-differs always'") in fish
    assert "complete -c rayferry -n __fish_use_subcommand -a 'scan copy move sync" in fish
    assert ("complete -c rayferry -n '__fish_seen_subcommand_from completion' -xa "
            "'bash zsh fish'") in fish


def test_a_named_store_expands_and_given_options_win(tmp_path: Path,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "config.toml").write_text(
        '[stores.lake]\nuri = "s3://data-lake/events/"\nregion = "us-west-2"\n'
        'profile = "prod"\nanonymous = false\n')
    monkeypatch.setenv("RAYFERRY_CONFIG", str(tmp_path / "config.toml"))
    got: dict[str, Any] = {}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        got.update(src=src, dst=dst, **kw)
        return {"files": 0, "bytes": 0, "seconds": 1.0, "bytes_per_s": 0.0, "failed": 0,
                "files_planned": 0, "bytes_planned": 0, "state_dir": "/tmp/st",
                "status": "complete"}

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "lake:2025/01", "s3://other/x", "-q",
                     "--src-opt", "region=eu-west-1"]) == 0
    assert (got["src"], got["dst"]) == ("s3://data-lake/events/2025/01", "s3://other/x")
    assert got["src_options"] == {"region": "eu-west-1", "profile": "prod", "anonymous": "false"}
    assert got["dst_options"] == {}


def test_a_named_store_without_a_uri_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                capfd: pytest.CaptureFixture[str]) -> None:
    (tmp_path / "config.toml").write_text('[stores.lake]\nregion = "us-west-2"\n')
    monkeypatch.setenv("RAYFERRY_CONFIG", str(tmp_path / "config.toml"))
    assert cli.main(["copy", "lake:a", "/b", "-q"]) == 2
    assert "[stores.lake] needs a uri" in capfd.readouterr().err


def test_only_a_configured_name_followed_by_a_path_is_a_store() -> None:
    named = {"lake": {"uri": "s3://b/p"}}
    assert config.resolve("lake:", named) == ("s3://b/p", {})
    assert config.resolve("lake:/", named) == ("s3://b/p/", {})  # a folder stays one
    assert config.resolve("s3://b/p", named) == ("s3://b/p", {})
    assert config.resolve("ocean:x", named) == ("ocean:x", {})
    assert config.resolve("/data/lake:x", named) == ("/data/lake:x", {})


def test_overwrite_if_size_differs_reaches_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        got.update(kw)
        return {"files": 0, "bytes": 0, "seconds": 1.0, "bytes_per_s": 0.0, "failed": 0,
                "files_planned": 0, "bytes_planned": 0, "state_dir": "/tmp/st",
                "status": "complete"}

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "/a", "/b", "-q", "--overwrite", "if-size-differs"]) == 0
    assert got["overwrite"] == "if-size-differs"


@pytest.mark.parametrize(("flags", "warned"), [(["--perf-profile", "learned.json"], False),
                                               (["--profile", "learned.json"], True)])
def test_perf_profile_and_the_old_profile_flag(flags: list[str], warned: bool,
                                               monkeypatch: pytest.MonkeyPatch,
                                               capfd: pytest.CaptureFixture[str]) -> None:
    """aws and s5cmd read --profile as credentials: `--profile prod` loaded a speed profile from
    a file named prod, with the default credentials. --perf-profile is that now; --profile still
    is, and says what it will become."""
    got: dict[str, Any] = {}

    def fake(src: str, dst: str, **kw: Any) -> dict[str, Any]:
        got.update(kw)
        return {"files": 0, "bytes": 0, "seconds": 1.0, "bytes_per_s": 0.0, "failed": 0,
                "files_planned": 0, "bytes_planned": 0, "state_dir": "/tmp/st",
                "status": "complete"}

    monkeypatch.setattr(cli, "transfer", fake)
    assert cli.main(["copy", "/a", "/b", "-q", *flags]) == 0
    assert got["profile"] == "learned.json"
    assert ("AWS credentials profile in a later release" in capfd.readouterr().err) == warned


def test_perf_profile_and_profile_together_are_refused(capfd: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["copy", "/a", "/b", "--perf-profile", "a", "--profile", "b"]) == 2
    assert "--perf-profile alone" in capfd.readouterr().err


@pytest.mark.parametrize(("ray_up", "started_here", "client", "fast"), [
    (True, False, False, True),  # joined a running cluster: out at once
    (True, True, False, False),  # Ray started here: its shutdown stops it
    (True, False, True, False),  # through Ray Client: the server would wait for it to return
    (False, False, False, False),  # Ray never used
])
def test_the_command_leaves_a_cluster_it_joined_at_once(
        monkeypatch: pytest.MonkeyPatch, ray_up: bool, started_here: bool, client: bool,
        fast: bool) -> None:
    """Ray's shutdown and Python's of pyarrow, boto3 and Ray took 0.85 s more of every run."""
    import sys
    from types import SimpleNamespace

    from ray.util.client import ray as client_ray

    from rayferry import cluster

    monkeypatch.setattr(client_ray, "is_connected", lambda: client)

    class Left(Exception):
        pass

    def left(code: int) -> None:
        raise Left(code)

    monkeypatch.setattr(cli, "main", lambda: 3)
    monkeypatch.setattr(cli.os, "_exit", left)
    monkeypatch.setattr(cluster, "started_here", started_here)
    monkeypatch.setitem(sys.modules, "ray", SimpleNamespace(is_initialized=lambda: ray_up))
    with pytest.raises((Left, SystemExit)) as ended:
        cli.entry()
    assert isinstance(ended.value, Left) is fast
    assert (ended.value.args[0] if fast else cast(SystemExit, ended.value).code) == 3
