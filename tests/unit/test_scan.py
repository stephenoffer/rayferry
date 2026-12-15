import itertools
import random
from dataclasses import replace
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.posixfs import Posix
from rayferry.meta import FileMeta, Spec
from rayferry.scan import (
    LIMITS,
    ScanConfig,
    _Collector,
    _wanted,
    from_table,
    needs_copy,
    pieces,
    to_table,
)

chars = st.characters(min_codepoint=0x20, max_codepoint=0x7E) | st.characters(
    min_codepoint=0xA0, max_codepoint=0x3000, blacklist_categories=("Cs",))
keys = st.text(alphabet=chars, min_size=1, max_size=24)
CFG = ScanConfig(overwrite="if-different", run_start=1e12)


@given(st.lists(keys, min_size=1, max_size=100, unique=True), st.none() | keys,
       st.lists(keys, max_size=200))
@settings(max_examples=400, deadline=None)
def test_pieces_partition_the_rest_of_the_range(listed: list[str], hi: str | None,
                                                probes: list[str]) -> None:
    listed.sort()
    first, last = listed[0], listed[-1]
    if hi is not None and hi <= last:
        hi = None
    ranges = pieces(first, last, hi)
    assert ranges[0][0] == last and ranges[-1][1] == hi
    for (a, b), (c, _) in itertools.pairwise(ranges):
        assert b is not None and a < b and b == c
    for key in probes:
        if key > last and (hi is None or key <= hi):
            homes = [r for r in ranges if r[0] < key and (r[1] is None or key <= r[1])]
            assert len(homes) == 1


def test_pieces_follow_key_density() -> None:
    ranges = pieces("data/000000", "data/019999", None)
    assert len(ranges) == 16
    assert all(b is None or b.startswith("data/0") for _, b in ranges[:-1])


def test_pieces_without_spread_do_not_split() -> None:
    assert pieces("a", "a", None) == [("a", None)]


def meta(rel: str, size: int = 10, mtime: float = 100.0, crc: int | None = None,
         changed: float = 100.0) -> FileMeta:
    return FileMeta(rel, size, mtime=mtime, changed=changed, crc32c=crc)


def test_overwrite_policy() -> None:
    never = ScanConfig(overwrite="never", run_start=1e12)
    always = ScanConfig(overwrite="always", run_start=1e12)
    src = meta("a", 10, mtime=100.0)
    assert needs_copy(src, None, CFG)
    assert not needs_copy(src, meta("a", 99), never)
    assert needs_copy(src, meta("a", 10), always)
    assert needs_copy(src, meta("a", 11), CFG)
    assert not needs_copy(src, meta("a", 10, mtime=200.0), CFG)
    assert needs_copy(meta("a", 10, mtime=500.0), meta("a", 10, mtime=200.0), CFG)
    assert needs_copy(meta("a", 10, crc=1), meta("a", 10, crc=2, mtime=999.0), CFG)
    assert not needs_copy(meta("a", 10, crc=1), meta("a", 10, crc=1), CFG)
    resumed = ScanConfig(overwrite="always", run_start=150.0)
    assert not needs_copy(src, meta("a", 10, changed=160.0), resumed)  # written by this run


file_lists = st.lists(st.tuples(st.text("abc/", min_size=1, max_size=6),
                                st.integers(0, 300 * 2**20), st.integers(0, 3)),
                      max_size=60, unique_by=lambda t: t[0])


@given(file_lists, st.data())
@settings(max_examples=200, deadline=None)
def test_decide_matches_a_reference_join(entries: list[tuple[str, int, int]],
                                         data: st.DataObject) -> None:
    src = [meta(rel, size, mtime=float(m)) for rel, size, m in entries]
    dst = [meta(f.rel, data.draw(st.sampled_from([f.size, f.size + 1])),
                mtime=data.draw(st.sampled_from([0.0, 50.0, 200.0])))
           for f in src if data.draw(st.booleans())]
    out = _Collector()
    out.decide(src, dst, CFG)
    chosen = {f.rel for f in out.small} | {f.rel for f in out.info.large}
    by_rel = {f.rel: f for f in dst}
    expected = {f.rel for f in src if _wanted(f.rel, CFG) and needs_copy(f, by_rel.get(f.rel), CFG)}
    assert chosen == expected
    assert all(f.size >= LIMITS[-1] for f in out.info.large)
    assert out.info.same + len(chosen) == len([f for f in src if _wanted(f.rel, CFG)])


def test_posix_destination_conflicts_and_markers() -> None:
    cfg = ScanConfig(overwrite="if-different", run_start=1e12, dst_posix=True, mkdirs=True,
                     case_insensitive=True, max_key=4095)
    src = [meta("a"), meta("a/b"), meta("dir/"), meta("X"), meta("x"), meta("n" * 300)]
    out = _Collector()
    out.decide(src, [], cfg)
    problems = dict(out.info.special)
    assert problems == {"a": "file-dir-conflict", "x": "case-conflict",
                        "n" * 300: "name-too-long"}
    assert {f.rel for f in out.small} == {"a/b", "X"}
    assert "dir" in out.parents


@pytest.mark.parametrize("rel", ["/etc/cron.d/x", "../x", "a/../../x", "a//b", "./a", "a/.",
                                 "..", "/", "../../etc/", "a\0b"])
def test_a_name_that_leaves_the_destination_is_reported(rel: str, tmp_path: Path) -> None:
    """The S3 key "train//etc/cron.d/x" copied to a directory was written to /etc/cron.d/x."""
    cfg = ScanConfig("always", 0, dst_posix=True, dst_dirs=True, max_key=4095)
    out = _Collector()
    out.decide([meta(rel), meta("a/b..c/.d")], [], cfg)
    assert out.info.special == [(rel, "unsafe-name")]
    assert out.parents == {"a/b..c"}  # no directory is made for the bad name
    for backend in (Posix(Spec(str(tmp_path / "root"))), Fsspec(Spec("memory://root"))):
        with pytest.raises(ValueError, match="not a path under the root"):
            backend.path(rel)
        with pytest.raises(ValueError, match="not a path under the root"):
            backend.mkdir(rel)
    object_store = _Collector()
    object_store.decide([meta(rel)], [], ScanConfig("always", 0))
    assert [f.rel for f in object_store.small] == [rel]  # an ordinary key there


def test_filters_and_own_files() -> None:
    cfg = ScanConfig(overwrite="if-different", run_start=0, include=("*.txt",),
                     exclude=("skip/*",), skip=("out", "state"))
    assert _wanted("a/b.txt", cfg)
    assert not _wanted("a/b.bin", cfg)
    assert not _wanted("skip/c.txt", cfg)
    assert not _wanted("out/c.txt", cfg) and not _wanted("state/c.txt", cfg)
    assert _wanted("outer.txt", cfg) and _wanted("OUT/c.txt", cfg)
    assert not _wanted("OUT/c.txt", replace(cfg, case_insensitive=True))
    assert not _wanted("a/.b.txt.rayferry-1234.tmp", ScanConfig("always", 0))
    assert not _wanted(".rayferry-mark-abc", ScanConfig("always", 0))
    assert _wanted("a/.hidden", ScanConfig("always", 0))


def test_nothing_is_written_over_the_source_or_the_run_state() -> None:
    """Copying /r/child to /r, the file child/x would land in the source."""
    out = _Collector()
    out.decide([meta("child/x"), meta("children")], [],
               ScanConfig("always", 0, reserved=("child",)))
    assert out.info.special == [("child/x", "reserved")]
    assert [f.rel for f in out.small] == ["children"]


def test_a_single_file_obeys_the_filters() -> None:
    one = ScanConfig("always", 0, single="a.log")
    assert _wanted("a.log", one) and not _wanted("b.log", one)
    for kw in ({"exclude": ("*.log",)}, {"include": ("*.txt",)}, {"files": frozenset({"b"})}):
        assert not _wanted("a.log", replace(one, **kw))


def test_size_age_and_list_filters() -> None:
    """--min-size/--max-size, --min-age/--max-age (as mtime bounds) and --files-from."""
    cfg = ScanConfig(overwrite="always", run_start=0, min_size=10, max_size=100,
                     modified_after=50.0, modified_before=150.0,
                     files=frozenset({"keep", "small", "big", "old", "new"}))
    src = [meta("keep", 50), meta("small", 9), meta("big", 101), meta("old", 50, mtime=49.0),
           meta("new", 50, mtime=151.0), meta("unlisted", 50)]
    out = _Collector()
    out.decide(src, [], cfg)
    assert [f.rel for f in out.small] == ["keep"]
    assert not out.info.special  # filtered out, not reported as problems


def test_table_round_trip() -> None:
    rng = random.Random(0)
    files = [FileMeta(f"d/{i}", rng.randrange(1 << 40), mtime=rng.random(), changed=1.5,
                      version=None if i % 2 else f"v{i}", type_key="text||",
                      crc32c=None if i % 3 else rng.randrange(1 << 32), sparse=bool(i % 2),
                      mode=None if i % 4 else 0o644,
                      attrs=(("content_type", "text/plain"),) if i % 5 == 0 else ())
             for i in range(50)]
    assert from_table(to_table(files)) == files


def test_empty_table_round_trip() -> None:
    assert from_table(to_table([])) == []

