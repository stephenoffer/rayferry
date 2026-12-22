"""rayferry rewrite: what it leaves, and what it refuses."""

from pathlib import Path
from typing import Any, cast

import pytest

import rayferry
from rayferry import cli
from rayferry.meta import FileMeta
from rayferry.scan import ScanConfig, needs_copy


def test_an_object_already_in_the_class_asked_for_is_left() -> None:
    cfg = ScanConfig("always", 0, keep_class="standard_ia")
    there = FileMeta("a", 5, type_key="text|standard_ia|")
    assert not needs_copy(there, there, cfg)
    other = FileMeta("a", 5, type_key="text|standard|")
    assert needs_copy(other, other, cfg)
    assert needs_copy(there, there, ScanConfig("always", 0))  # sse asked too: all of them


def test_rewrite_refuses_nothing_to_change_and_a_local_disk(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="something to change"):
        rayferry.rewrite(str(tmp_path), options={})
    (tmp_path / "f").write_text("x")
    with pytest.raises(ValueError, match="inside a store that copies"):
        rayferry.rewrite(str(tmp_path), options={"storage_class": "x"})
    assert (tmp_path / "f").read_text() == "x"


@pytest.mark.parametrize("options", [{"cache_control": "max-age=60"},
                                     {"storage_class": "STANDARD_IA", "meta.owner": "team"}])
def test_rewrite_refuses_headers_it_cannot_set(options: dict[str, str]) -> None:
    """They would have turned the store's own copy off, and streamed each object onto its own
    key, a route rewrite never takes."""
    with pytest.raises(ValueError, match="can't be changed so"):
        rayferry.rewrite("s3://bucket/prefix", options=options)


def test_the_rewrite_command_and_its_summary() -> None:
    args = cli._parser().parse_args(["rewrite", "s3://b/p", "--set", "storage_class=GLACIER_IR",
                                     "--set", "acl=private", "--dry-run"])
    assert (args.uri, dict(args.set), args.dry_run) == (
        "s3://b/p", {"storage_class": "GLACIER_IR", "acl": "private"}, True)
    assert not hasattr(args, "symlinks")
    s = cast(dict[str, Any], {"files": 3, "bytes": 3e9, "seconds": 3.0, "bytes_per_s": 1e9,
                              "files_planned": 3, "bytes_planned": 3e9, "same": 2,
                              "state_dir": "/st"})
    assert cli.describe(s, "rewrite").startswith("rayferry: rewrote 3 files, 3.0 GB in 3 s")
    assert "2 same" in cli.describe(s, "rewrite")
