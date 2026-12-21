"""rayferry stage: a copy on each node by that node alone, onto a directory of its own."""

import io
from pathlib import Path
from typing import Any, cast

import pytest
import ray

import rayferry
from rayferry import cli, cluster


def test_a_node_alone_when_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    nodes = [{"NodeID": n, "Alive": True, "Resources": {"CPU": 4}, "NodeManagerAddress": ip}
             for n, ip in (("a", "10.0.0.1"), ("b", "10.0.0.2"))]
    monkeypatch.setattr(cluster.ray, "nodes", lambda: nodes)
    assert list(cluster.alive_nodes()) == ["a", "b"]
    assert list(cluster.alive_nodes("b")) == ["b"]
    assert cluster.alive_nodes("gone") == {}


def fake_nodes(monkeypatch: pytest.MonkeyPatch, roots: dict[str, Path]) -> None:
    """Each node runs what it is sent here, at the directory it has at root."""
    monkeypatch.setattr(ray, "get", lambda refs: refs)
    monkeypatch.setattr(rayferry, "_on", lambda i, fn, root, *args: fn(str(roots[i]), *args))


def test_a_directory_of_its_own_on_each_node(monkeypatch: pytest.MonkeyPatch,
                                             tmp_path: Path) -> None:
    roots = {"a": tmp_path / "a" / "staged", "b": tmp_path / "b" / "staged"}
    fake_nodes(monkeypatch, roots)
    rayferry._not_shared({"a": None, "b": None}, {"a": "10.0.0.1", "b": "10.0.0.2"}, "/x")
    assert [list(r.iterdir()) for r in roots.values()] == [[], []]  # made, and left empty


def test_a_directory_the_nodes_share_is_refused(monkeypatch: pytest.MonkeyPatch,
                                                tmp_path: Path) -> None:
    shared = tmp_path / "nfs"
    fake_nodes(monkeypatch, {"a": shared, "b": shared, "c": tmp_path / "own"})
    with pytest.raises(ValueError, match=r"one directory that nodes share \(10.0.0.1, 10.0.0.2"):
        rayferry._not_shared(dict.fromkeys("abc"), {"a": "10.0.0.1", "b": "10.0.0.2",
                                                    "c": "10.0.0.3"}, "/x")
    assert list(shared.iterdir()) == []


def test_a_node_that_cannot_write_there_is_named(monkeypatch: pytest.MonkeyPatch,
                                                 tmp_path: Path) -> None:
    (tmp_path / "file").write_bytes(b"")
    fake_nodes(monkeypatch, {"a": tmp_path / "ok", "b": tmp_path / "file" / "staged"})
    with pytest.raises(ValueError, match=r"cannot write to /x on every node: 10.0.0.2: "):
        rayferry._not_shared({"a": None, "b": None}, {"a": "10.0.0.1", "b": "10.0.0.2"}, "/x")


@pytest.mark.parametrize(("kw", "match"), [
    ({"dst": "s3://b/x"}, "not a local directory"),
    ({"overwrite": "sometimes"}, "overwrite must be"),
    ({"max_cpus": 0}, "max_cpus must be"),
])
def test_refused_before_any_node_is_asked(kw: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        rayferry.stage(**{"src": "s3://b/models", "dst": "/mnt/x", **kw})


def test_options_that_make_sense_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every check of the options runs, then the cluster is asked for its nodes."""
    monkeypatch.setattr(cluster, "connect", lambda: (_ for _ in ()).throw(RuntimeError("asked")))
    with pytest.raises(RuntimeError, match="asked"):
        rayferry.stage("s3://b/models", "/mnt/x", min_size=1, max_size=2, max_cpus=4)


def test_the_command(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    def fake(*places: str, **kw: Any) -> dict[str, Any]:
        got.update(places=places, **kw)
        return {"status": "partial", "seconds": 61.0, "files": 20, "bytes": 3e9, "same": 0,
                "nodes": {"10.0.0.1": {"status": "complete"},
                          "10.0.0.2": {"status": "failed", "error": "the node died"},
                          "10.0.0.3": {"status": "partial", "failed": 2, "state_dir": "/st"}}}

    monkeypatch.setattr(cli, "stage", fake)
    err = io.StringIO()
    monkeypatch.setattr(cli.sys, "stderr", err)
    assert cli._main(["stage", "s3://b/models", "/mnt/w", "--max-cpus", "8",
                      "--include", "*.safetensors"], io.StringIO()) == 1
    assert (got["places"], got["max_cpus"], got["include"]) == (
        ("s3://b/models", "/mnt/w"), 8.0, ["*.safetensors"])
    assert "progress" not in got
    assert err.getvalue().strip() == (
        "rayferry: copied 20 files (3.0 GB) in all onto 3 nodes in 61 s; not complete on "
        "10.0.0.2: failed (the node died); 10.0.0.3: partial, 2 failed: see "
        "/st/failures.parquet")
    assert cli.describe(cast(Any, {"dry_run": True, "files_planned": 9, "bytes_planned": 1e9,
                                   "nodes": {"a": {}}}), "stage") == (
        "rayferry: would copy 9 files (1.0 GB) in all onto 1 node")
