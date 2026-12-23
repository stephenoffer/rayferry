import itertools
import os
import random
import tempfile
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pyarrow as pa
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from rayferry import _filters
from rayferry.backends import posixfs
from rayferry.backends.base import shown
from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import Classified, FileMeta, Kind, Scope, Spec
from rayferry.scan import (
    FILTERED,
    LIMITS,
    Page,
    ScanConfig,
    Work,
    _among,
    _before,
    _beside,
    _Collector,
    _look,
    covers,
    from_table,
    needs_copy,
    pages,
    pieces,
    refused,
    starts,
    to_table,
    wanted,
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


def test_a_copy_in_an_archive_class_is_there() -> None:
    """With storage_class=DEEP_ARCHIVE at the destination, every rerun sent every file again."""
    copy = replace(meta("a", 10, mtime=200.0), special="archived")
    assert not needs_copy(meta("a", 10), copy, CFG)
    assert needs_copy(meta("a", 11), copy, CFG)
    assert needs_copy(meta("a", 10), replace(copy, special="permission-denied"), CFG)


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


def test_if_size_differs_compares_sizes_alone() -> None:
    """As --size-only in aws and rclone: a newer source, or another checksum, at one size is the
    same file."""
    sizes = ScanConfig(overwrite="if-size-differs", run_start=1e12)
    assert needs_copy(meta("a", 10), None, sizes)
    assert needs_copy(meta("a", 10), meta("a", 11), sizes)
    assert not needs_copy(meta("a", 10, mtime=500.0), meta("a", 10, mtime=200.0), sizes)
    assert not needs_copy(meta("a", 10, crc=1), meta("a", 10, crc=2), sizes)


def test_only_a_resumed_attempt_trusts_what_the_run_wrote() -> None:
    """The destination's clock was enough: a file that someone else had just written passed
    for this run's, even with --overwrite always, with another checksum or an older source."""
    for overwrite in ("always", "if-different"):
        resumed = ScanConfig(overwrite=overwrite, run_start=150.0, resumed=True)
        written = meta("a", mtime=160.0, changed=160.0)
        assert not needs_copy(meta("a"), written, resumed)
        assert needs_copy(meta("a", crc=1), replace(written, crc32c=2), resumed)
        assert needs_copy(meta("a", mtime=200.0), written, resumed)  # changed since its copy
        assert needs_copy(meta("a", 11), written, resumed)
    always = ScanConfig(overwrite="always", run_start=150.0)
    assert needs_copy(meta("a"), meta("a", changed=160.0), always)  # this run's first attempt
    resumed = replace(always, resumed=True)
    assert needs_copy(meta("a"), meta("a", changed=140.0), resumed)  # from before the run
    assert needs_copy(meta("a", changed=158.0), meta("a", changed=160.0), resumed)  # too close
    # a copy that keeps the source's old mtime, and a source whose content changed since: the
    # times a filesystem keeps for itself tell
    assert needs_copy(meta("a", changed=200.0), meta("a", changed=160.0), resumed)


def test_a_file_the_filters_leave_out_is_another_runs_business() -> None:
    cfg = ScanConfig("always", 0, include=("a*",), min_size=10, max_size=20)
    assert covers("a1", 15, cfg) and not covers("b1", 15, cfg)
    assert not covers("a1", 9, cfg) and not covers("a1", 21, cfg)
    assert not covers("a1", 15, replace(cfg, modified_after=1.0))  # its age is not known
    assert not covers("a1", 15, replace(cfg, modified_before=1.0))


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
    expected = {f.rel for f in src if wanted(f.rel, CFG) and needs_copy(f, by_rel.get(f.rel), CFG)}
    assert chosen == expected
    assert all(f.size >= LIMITS[-1] for f in out.info.large)
    assert out.info.same + len(chosen) == len([f for f in src if wanted(f.rel, CFG)])


def test_posix_destination_conflicts_and_markers() -> None:
    cfg = ScanConfig(overwrite="if-different", run_start=1e12, dst_dirs=True,
                     case_insensitive=True, max_key=4095)
    src = [meta("a"), meta("a/b"), meta("dir/", 0), meta("data/"), meta("X"), meta("x"),
           meta("n" * 300)]
    out = _Collector()
    out.decide(src, [], cfg)
    problems = dict(out.info.special)
    assert problems == {"a": "file-dir-conflict", "x": "case-conflict",
                        "data/": "file-dir-conflict", "n" * 300: "name-too-long"}
    assert {f.rel for f in out.small} == {"a/b", "X"}
    assert "dir" in out.parents


def test_a_folder_whose_name_a_file_has_is_reported(tmp_path: Path) -> None:
    """A key "a" and a key "a/b" can be pages apart: "a" was copied, and then the folder for "a/b"
    could not be made, which stopped the whole run."""
    (tmp_path / "a").write_text("x")
    big = LIMITS[-1]
    out, cfg = _Collector(), ScanConfig("always", 0, dst_dirs=True, max_key=4095)
    out.decide([meta("a/b"), meta("a/big", big), meta("a/c/d"), meta("e/f"), meta("e/big", big)],
               [], cfg)
    table, info = out.result(Posix(Spec(str(tmp_path))), cfg)
    assert sorted(info.special) == [(rel, "file-dir-conflict") for rel in ("a/b", "a/big", "a/c/d")]
    assert [f.rel for f in from_table(table)] == ["e/f"] and sum(c for c, _ in info.hist) == 1
    assert [f.rel for f in info.large] == ["e/big"] and (tmp_path / "e").is_dir()


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write anywhere")
def test_a_folder_that_may_not_be_made_stops_only_what_goes_in_it(tmp_path: Path) -> None:
    (tmp_path / "closed").mkdir(mode=0o500)
    out, cfg = _Collector(), ScanConfig("always", 0, dst_dirs=True, max_key=4095)
    out.decide([meta("closed/new/a"), meta("open/b")], [], cfg)
    table, info = out.result(Posix(Spec(str(tmp_path))), cfg)
    assert info.special == [("closed/new/a", "cannot-make-folder")]
    assert [f.rel for f in from_table(table)] == ["open/b"]


def test_names_that_differ_in_case_are_found_side_by_side() -> None:
    """In a bucket, "Data/x" and "data/x" can be a million keys apart. Each was fine by itself,
    and the second was written over the first."""
    below = {"": (["Read", "read"], ["Data", "data"]), "Data": (["Data/x"], []),
             "data": (["data/x"], [])}

    def list_some(at: str, *_: Any) -> Any:
        files, dirs = below[at]
        return [meta(rel) for rel in files], dirs, []

    store = cast(Any, SimpleNamespace(caps=SimpleNamespace(seekable=True), list_some=list_some))
    cfg = replace(CFG, dst_dirs=True, case_insensitive=True)
    out, todo = _Collector(), starts(store, cfg)
    while todo:
        for page in pages(store, todo.pop(), cfg, todo):
            out.decide(page.files, [], cfg, tuple(page.dirs))
    assert {f.rel for f in out.small} == {"Read", "Data/x"}
    assert dict(out.info.special) == {"read": "case-conflict", "data/": "case-conflict"}


@pytest.mark.parametrize(("kw", "reported"), [
    ({}, True), ({"include": ("*.csv",)}, True), ({"include": ("a/shut/x*",)}, True),
    ({"include": ("a/*",)}, True), ({"include": ("b/*",)}, False),
    ({"exclude": ("*.log",)}, True), ({"exclude": ("a/shut/*",)}, False),
    ({"skip": ("a",)}, False), ({"folders": frozenset({"a", "a/shut"})}, True),
    ({"folders": frozenset({"a"})}, False)])
def test_a_folder_that_cannot_be_read_is_reported_if_files_in_it_may_be_wanted(
        kw: dict[str, Any], reported: bool) -> None:
    """With --include '*.csv' it was not, since its own name does not match: the files in it were
    left behind, and the run ended as complete."""
    shut = [FileMeta("a/shut/", 0, special="permission-denied")]
    out = _Collector()
    out.decide(shut, [], replace(CFG, **kw))
    assert out.info.special == ([("a/shut/", "permission-denied")] if reported else [])
    out.decide([FileMeta("./", 0, special="permission-denied")], [], replace(CFG, **kw))
    assert out.info.special[-1][0] == "./"  # the root itself, always


def test_a_file_that_has_changed_is_judged_again() -> None:
    cfg = replace(CFG, max_size=99, modified_before=500.0)
    assert refused(meta("a", 99), cfg) == ""
    assert refused(meta("a", 100), cfg) == refused(meta("a", mtime=501.0), cfg) == FILTERED
    assert refused(replace(meta("a"), special="archived"), cfg) == "archived"


@pytest.mark.parametrize("rel", ["/etc/cron.d/x", "../x", "a/../../x", "a//b", "./a", "a/.",
                                 "..", "/", "../../etc/", "a\0b"])
def test_a_name_that_leaves_the_destination_is_reported(rel: str, tmp_path: Path) -> None:
    """The S3 key "train//etc/cron.d/x" copied to a directory was written to /etc/cron.d/x."""
    cfg = ScanConfig("always", 0, dst_dirs=True, max_key=4095)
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


@pytest.mark.parametrize("rel", ["train//etc/cron.d/x", "a/../../x", "n" * 300 + "/x"])
def test_a_name_that_cannot_be_written_is_not_looked_for(rel: str, tmp_path: Path) -> None:
    """Looking for its folder at the destination failed, and one such key stopped the run."""
    cfg = ScanConfig("always", 0, dst_dirs=True, max_key=4095)
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "f").write_text("x")
    src = [meta(rel), meta("a/f")]
    disk = Posix(Spec(str(tmp_path)))
    assert [f.rel for f in _beside(disk, Page(src, []), Work(ranged=True), cfg)] == ["a/f"]
    assert _beside(disk, Page(src[:1], [], at=rel.rpartition("/")[0]), Work(), cfg) == []
    walked = Fsspec(Spec(f"local://{tmp_path}"))
    found = _beside(walked, Page(src, []), Work(ranged=True), cfg)
    assert [f.rel for f in found] == ["a/f"]


class Listed:
    """A store listed by key range that counts its requests."""

    def __init__(self, names: list[str]) -> None:
        self.names, self.requests, self.prefix = sorted(names), 0, "p"
        self.caps = SimpleNamespace(seekable=True, key_limit=1024)

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        self.requests += 1
        found = [n for n in self.names if n > lo and (hi is None or n <= hi)]
        return [meta(n) for n in found[:limit]], len(found) >= limit

    def folders_after(self, rel_dir: str, after: str) -> list[str]:
        self.requests += 1
        base = f"{rel_dir}/" if rel_dir else ""
        found = {base + n[len(base):].partition("/")[0] + "/" for n in self.names
                 if n.startswith(base) and "/" in n[len(base):]}
        return sorted(f for f in found if f > after)  # as S3 and GCS: not the one holding it


def rounds(store: Any, first: int, budget: int, cfg: ScanConfig = CFG) -> tuple[list[Page], int]:
    """Every page a listing finds, and in how many rounds: each round lists, side by side, what
    the one before handed back."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("rayferry.scan.FIRST", first)
        patch.setattr("rayferry.scan.BUDGET", budget)
        todo, seen, n = starts(store, cfg), list[Page](), 0
        while todo:
            n, now, todo = n + 1, todo, []
            for work in now:
                seen += pages(store, work, cfg, todo)
    return seen, n


def listed(found: list[Page]) -> list[str]:
    return sorted(f.rel for page in found for f in page.files)


# "-" sorts before "/": "a-1" lies between "a" and "a/x", so a page can end between them.
folder_trees = st.lists(st.lists(st.text("ab-0", min_size=1, max_size=3), min_size=1,
                                 max_size=3).map("/".join), unique=True, max_size=80)


class Truncated(Listed):
    """A store's folders come a page at a time, and the listing reads only the first."""

    def folders_after(self, rel_dir: str, after: str) -> list[str]:
        return super().folders_after(rel_dir, after)[:2]


@given(folder_trees, st.integers(1, 6), st.booleans())
@settings(max_examples=300, deadline=None)
def test_ranges_split_at_folders_still_list_each_key_once(names: list[str], budget: int,
                                                          truncated: bool) -> None:
    found, _ = rounds((Truncated if truncated else Listed)(names), budget, 4 * budget)
    assert listed(found) == sorted(names)


@given(folder_trees, st.integers(1, 6))
@settings(max_examples=300, deadline=None)
def test_a_file_named_as_a_folder_is_reported_however_the_listing_splits(
        names: list[str], budget: int) -> None:
    """"a" and "a/b", on two pages: the folder was made, then "a" written over it or not, as
    the two tasks fell. A cut at each folder, "a/" among them, put them on two pages always."""
    cfg = replace(CFG, dst_dirs=True)
    whole, split = _Collector(), _Collector()
    whole.decide([meta(n) for n in names], [], cfg)
    found, _ = rounds(Listed(names), budget, 4 * budget, cfg)
    for page in found:
        split.decide(page.files, [], cfg, tuple(page.dirs))
    assert sorted(split.info.special) == sorted(whole.info.special)


def test_keys_numbered_within_folders_are_listed_side_by_side(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Keys such as tiny/0012/0012345.bin: the first page's density said nothing past its own
    folder, so one task listed what was left page by page while the others found nothing. A
    copy of 47,342 files with nothing to do spent ten seconds so."""
    names = [f"{g}/{i // 20:04d}/{i:07d}.bin" for g in ("giant", "large", "small", "tiny")
             for i in range(600)]
    found, by_folders = rounds(Listed(names), 10, 160)
    assert listed(found) == sorted(names) and by_folders <= 4
    monkeypatch.setattr(Listed, "folders_after", lambda *_: [])  # as before: no folders
    found, by_density = rounds(Listed(names), 10, 160)
    assert listed(found) == sorted(names) and by_density >= 10


def test_a_folder_of_exactly_one_budget_is_listed_by_one_task() -> None:
    """Folders of 1,000 files, as the first budget is: each filled its budget, could not tell it
    had ended, and split the rest into tasks that found nothing, 430 tasks where 62 had done."""
    names = [f"g{g}/{f:02d}/{i:03d}" for g in range(3) for f in range(4) for i in range(10)]
    found, _ = rounds(Listed(names), 10, 160)
    assert listed(found) == names
    assert len(found) == 1 + 3 + 12  # the root, each group and each folder: one page each


def test_ten_thousand_folders_make_a_few_dozen_ranges() -> None:
    """One task a folder would make ten thousand tasks of a key each, where a range across
    many folders lists a thousand keys a request."""
    names = [f"d{i:05d}/x" for i in range(10_000)]
    store = Listed(names)
    [work] = starts(cast(Any, store), CFG)
    left: list[Work] = []
    list(pages(cast(Any, store), work, CFG, left))
    assert 32 <= len(left) <= 64
    found, _ = rounds(store, 1000, 20_000)
    assert listed(found) == names


@pytest.mark.parametrize("ranged", [True, False])
def test_the_first_listing_is_one_page_and_what_it_hands_back_lists_more(
        ranged: bool, tmp_path: Path) -> None:
    """The first task listed 20,000 keys, 4 to 5 seconds of S3 pages, before any file could be
    copied. Now it lists a page; each piece handed back lists four times more, up to BUDGET."""
    names = [f"d{i % 7}/{i:05d}" for i in range(3000)]
    if ranged:
        store: Any = Listed(names)
    else:
        for name in names:
            (tmp_path / name).parent.mkdir(exist_ok=True)
            (tmp_path / name).touch()
        store = Posix(Spec(str(tmp_path)))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("rayferry.scan.FIRST", 10)
        patch.setattr("rayferry.scan.BUDGET", 160)
        [work] = starts(store, CFG)
        todo, seen, firsts, budgets = [work], list[str](), list[int](), list[int]()
        while todo:
            work = todo.pop(0)
            budgets.append(work.budget)
            listed = [f.rel for page in pages(store, work, CFG, todo) for f in page.files]
            firsts += [] if firsts else [len(listed)]
            seen += listed
    assert sorted(seen) == sorted(names)  # each once
    assert budgets[0] == 10 and set(budgets) <= {10, 40, 160} and 160 in budgets
    assert firsts[0] <= (10 if ranged else 3000 // 7 + 1)  # a folder comes whole


def _listed(store: Any, cfg: ScanConfig) -> list[str]:
    todo, seen = starts(store, cfg), list[str]()
    while todo:
        seen += [f.rel for page in pages(store, todo.pop(), cfg, todo) for f in page.files]
    return seen


def test_an_include_lists_only_the_keys_its_fixed_beginning_can_match() -> None:
    """--include 'test_0000*' in a folder of 100,000 listed all of them to find 10,000: 10 s."""
    store = Listed([f"k/test_{i:06d}" for i in range(100_000)])
    assert len(_listed(store, replace(CFG, include=("k/test_00*",)))) == 10_000
    assert len(_listed(store, replace(CFG, include=("k/test_00*", "k/test_09*")))) == 20_000
    assert len(_listed(store, replace(CFG, include=("*/test_00*",)))) == 100_000  # all of them


ALPHABET = "ab/~\x7f\xe9"  # around _before's edges


@settings(max_examples=400, deadline=None)
@given(st.lists(st.text(ALPHABET, min_size=1, max_size=5), unique=True),
       st.lists(st.tuples(st.text(ALPHABET, max_size=3), st.sampled_from(["", "*", "?*", "[a~]"])),
                min_size=1, max_size=3))
def test_the_ranges_an_include_lists_hold_each_file_it_matches_once(
        names: list[str], patterns: list[tuple[str, str]]) -> None:
    """Each range begins a little before its prefix: with 'a*' and 'b*', the key 'a~x' could
    have been in both."""
    cfg = replace(CFG, include=tuple(a + b for a, b in patterns))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("rayferry.scan.FIRST", 2)  # and the ranges are split as they are listed
        patch.setattr("rayferry.scan.BUDGET", 4)
        seen = _listed(Listed(names), cfg)
    assert len(seen) == len(set(seen))
    assert {n for n in seen if wanted(n, cfg)} == {n for n in names if wanted(n, cfg)}


class Throttled(Listed):
    """A store listed by key range that refuses its first requests with a SlowDown."""

    def __init__(self, names: list[str], refusals: int) -> None:
        super().__init__(names)
        self.refusals = refusals

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        if self.refusals:
            self.refusals -= 1
            raise OSError("SlowDown")
        return super().list_range(lo, hi, limit)

    def classify(self, exc: BaseException) -> Classified:
        return Classified(Kind.THROTTLED, Scope.ENDPOINT)


def test_listing_waits_out_a_throttled_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """One SlowDown failed a scan task, which Ray ran again at once: a few in a row, as a
    destination busy with the run's own writes sends, failed the listing and stopped the run."""
    monkeypatch.setattr("rayferry.worker.time.sleep", lambda _: None)
    src = Throttled(["a", "b", "c"], refusals=4)
    [page] = pages(cast(Any, src), Work(ranged=True), CFG, [])
    assert [f.rel for f in page.files] == ["a", "b", "c"] and src.refusals == 0
    dst = Throttled(["b", "c"], refusals=4)
    assert [f.rel for f in _among(cast(Any, dst), "", ["a", "b", "c"])] == ["b", "c"]


@given(st.lists(keys, unique=True, max_size=40), st.lists(keys, unique=True, max_size=40),
       st.integers(1, 5))
@settings(max_examples=300, deadline=None)
def test_the_names_found_beside_a_page_are_those_both_sides_have(
        src: list[str], dst: list[str], leap: int) -> None:
    both = sorted({*src[:len(src) // 2], *dst})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("rayferry.scan.LEAP", leap)
        store = Listed(both)
        found = [f.rel for f in _among(cast(Any, store), "", sorted(src))] if src else []
    assert found == sorted(set(src) & set(both))


@given(keys)
def test_a_leap_lands_before_the_name_it_is_for(name: str) -> None:
    assert _before(name) < name


def test_what_lies_between_two_source_keys_is_not_listed() -> None:
    """Every key of the destination up to the end of the range was listed and kept, though the
    source had a handful there, or none."""
    store = Listed([f"k/{i:07d}" for i in range(50_000)])
    page = Page([meta("k/0000000"), meta("k/0049999"), meta("z")], [])
    assert [f.rel for f in _beside(cast(Any, store), page, Work(ranged=True), CFG)] == [
        "k/0000000", "k/0049999"]
    assert store.requests <= 3
    store.requests = 0
    only = replace(CFG, include=("*.txt",))
    assert _beside(cast(Any, store), page, Work(ranged=True), only) == []
    assert _beside(cast(Any, store), Page([], []), Work(ranged=True), CFG) == []
    assert store.requests == 0


def test_a_list_of_files_is_looked_up_and_not_filtered_out_of_everything(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Three files out of a bucket of a billion took a listing of the billion."""
    names = frozenset({"k/0000007", "k/0040000", "none", "x" * 1100, "odd\udce9"})
    store = Listed([f"k/{i:07d}" for i in range(50_000)])
    cfg = replace(CFG, files=names)
    [work] = starts(cast(Any, store), cfg)
    [page] = pages(cast(Any, store), work, cfg, left := [])
    assert [f.rel for f in page.files] == ["k/0000007", "k/0040000"]
    assert store.requests <= 3 and not left
    monkeypatch.setattr("rayferry.scan.NAMES", 2)
    assert [w.names for w in starts(cast(Any, store), cfg)] == [
        ("k/0000007", "k/0040000"), ("none",)]
    # Elsewhere, only the directories on the way to them are listed.
    for rel in ("a/b/wanted", "a/c/other", "d/other", "top"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("")
    cfg = ScanConfig("always", 0, **_filters([], [], 0, None, None, None, ["a/b/wanted", "top"]))
    [work] = starts(tree := Posix(Spec(str(tmp_path))), cfg)
    assert sorted(p.at for p in pages(tree, work, cfg, [])) == ["", "a", "a/b"]


def test_one_file_is_looked_up_and_its_folder_not_listed(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "f").write_text("xyz")
    (tmp_path / "link").symlink_to("f")
    monkeypatch.setattr(Posix, "list_some", None)
    for name, options, special in (("f", (), ""), ("link", (), ""),
                                   ("link", (("symlinks", "skip"),), "symlink")):
        store, cfg = Posix(Spec(str(tmp_path), options)), replace(CFG, single=name)
        [work] = starts(store, cfg)
        [page] = pages(store, work, cfg, [])
        assert [(f.rel, f.special) for f in page.files] == [(name, special)]
        assert [f.rel for f in _beside(store, page, work, cfg)] == ([] if special else [name])


def test_files_are_looked_up_by_name_in_a_destination_folder(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The whole folder was listed for each page of keys that had a file in it."""
    (tmp_path / "big").mkdir()
    (tmp_path / "big" / "f").write_text("xyz")
    (tmp_path / "file").write_text("")
    looked: list[str] = []
    head = Posix.head

    def counted(self: Posix, rel: str) -> FileMeta | None:
        looked.append(rel)
        return head(self, rel)

    monkeypatch.setattr(Posix, "head", counted)
    monkeypatch.setattr(Posix, "list_some", None)
    src = [meta("big/f"), meta("big/g"), meta("file/x"),
           *(meta(f"none/{i}") for i in range(100)), meta("zz")]
    cfg = ScanConfig("if-different", 0, dst_dirs=True, max_key=4095)
    found = _beside(Posix(Spec(str(tmp_path))), Page(src, []), Work(ranged=True), cfg)
    assert [(f.rel, f.size) for f in found] == [("big/f", 3)]
    assert len(looked) < 50  # a folder that is not there is not asked about for each file


def test_files_are_found_in_a_store_that_has_no_folders() -> None:
    """Azure has no "a" to find when "a/new" is not there, so "a/old" was taken to be missing
    too, and copied again."""
    class Flat:
        caps = SimpleNamespace(seekable=False, dirs=False)

        def __init__(self, names: list[str]) -> None:
            self.names, self.looked = names, 0

        def head(self, rel: str) -> FileMeta | None:
            self.looked += 1
            return meta(rel) if rel in self.names else None

        def list_some(self, at: str, rest: Any, limit: int) -> Any:
            self.looked += 1
            return [meta(n) for n in self.names[:limit]], [], [("more",)] if len(
                self.names) > limit else []

    few, many = ["a/new", "a/old"], [f"a/{i:04d}" for i in range(50)]
    for there, asked, looks in ((["a/old"], few, 2), (many[:3], many, 1),
                                ([f"a/{i:04d}" for i in range(2000)], many, 51)):
        store = Flat(there)
        found = _look(cast(Any, store), asked)
        assert [f.rel for f in found] == [n for n in asked if n in there]
        assert store.looked == looks


@given(st.sets(st.text("abcXYZ019_.", min_size=1, max_size=6).filter(lambda n: n.strip(".")),
               max_size=60), st.integers(1, 20))
@settings(max_examples=60, deadline=None)
def test_a_huge_directory_is_shared_out_and_nothing_is_left_out(
        names: set[str], split: int) -> None:
    """Ten million files in one directory were one task's work, and all in its memory."""
    with tempfile.TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as patch:
        have = {n.lower(): n for n in names}.values()  # a Mac's disk ignores case
        for i, name in enumerate(have):
            (Path(tmp) / name).mkdir() if i % 5 == 0 else (Path(tmp) / name).touch()
        patch.setattr("rayferry.scan.SPLIT", split)
        patch.setattr(posixfs, "SAMPLED", 2)
        store, cfg = Posix(Spec(tmp)), replace(CFG, dst_dirs=True)
        todo, seen, parts = [Work(dirs=("",))], list[str](), 0
        while todo:
            for page in pages(store, todo.pop(), cfg, todo):
                seen += [f.rel for f in page.files] + page.dirs
                parts += page.part
        assert sorted(seen) == sorted(have)
        assert bool(parts) == (len(have) > split)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read and write anything")
def test_a_folder_that_cannot_be_searched_does_not_stop_the_listing(tmp_path: Path) -> None:
    (tmp_path / "shut").mkdir()
    (tmp_path / "shut").chmod(0)
    cfg = ScanConfig("if-different", 0, dst_dirs=True, max_key=4095)
    try:
        [found] = _beside(Posix(Spec(str(tmp_path))), Page([meta("shut/f")], []),
                          Work(ranged=True), cfg)
    finally:
        (tmp_path / "shut").chmod(0o700)
    assert found.special == "permission-denied" and needs_copy(meta("shut/f"), found, cfg)


def test_only_blocks_that_are_all_zeros_are_left_as_holes(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    block, written, write = posixfs._BLOCK, list[int](), posixfs._write_all

    def noted(fd: int, data: Any, offset: int) -> None:
        written.append(offset // block)
        write(fd, data, offset)

    monkeypatch.setattr(posixfs, "_write_all", noted)
    data = bytearray(6 * block + 10)  # blocks 0, 3, 5 and the short last one stay zeros
    data[2 * block - 1] = data[2 * block] = data[4 * block + 7] = 1
    with open(tmp_path / "f", "w+b") as out:
        out.truncate(len(data))
        posixfs._write_holes(out.fileno(), bytes(data), 0)
    assert written == [1, 2, 4] and (tmp_path / "f").read_bytes() == data


def test_a_name_that_is_not_utf8_is_reported_in_a_form_that_is() -> None:
    """Names from old file servers, in Latin-1 for example: one stopped the whole run."""
    odd = b"caf\xe9.txt".decode("utf-8", "surrogateescape")
    out = _Collector()
    out.decide([meta(odd), meta("caf\u00e9.txt")], [], CFG)
    assert out.info.special == [(odd, "not-utf8")]
    assert [f.rel for f in out.small] == ["caf\u00e9.txt"]
    ledger = Ledger(cast(Any, None))
    ledger.record(odd, "special", f"cannot read {odd}")
    assert pa.Table.from_pylist(ledger.failures.first).to_pylist() == [
        {"rel": "caf\\xe9.txt", "outcome": "special", "detail": "cannot read caf\\xe9.txt"}]
    assert shown("half \ud83d") == "half \\ud83d" and shown("caf\u00e9") == "caf\u00e9"


def test_filters_and_own_files() -> None:
    cfg = ScanConfig(overwrite="if-different", run_start=0, include=("*.txt",),
                     exclude=("skip/*",), skip=("out", "state"))
    assert wanted("a/b.txt", cfg)
    assert not wanted("a/b.bin", cfg)
    assert not wanted("skip/c.txt", cfg)
    assert not wanted("out/c.txt", cfg) and not wanted("state/c.txt", cfg)
    assert wanted("outer.txt", cfg) and wanted("OUT/c.txt", cfg)
    assert not wanted("OUT/c.txt", replace(cfg, case_insensitive=True))
    every = ScanConfig("always", 0)
    assert wanted("a/.hidden", every)
    tag = "0123456789ab"
    for ours in (f".rayferry-{tag}.tmp", f".rayferry-old-{tag}cdef.tmp", f".rayferry-mark-{tag}",
                 f".rayferry-probe-{tag}", f".b.txt.rayferry-{tag}cdef.tmp"):  # the last is 0.1's
        assert not wanted(ours, every) and not wanted(f"a/{ours}", every)
    for theirs in (".notes.rayferry-ideas", ".rayferry-mark-notes", f"b.rayferry-{tag}.tmp",
                   f".rayferry-{tag}.tmp.gz"):  # any dotfile with .rayferry- in it was left out
        assert wanted(theirs, every)


def test_nothing_is_written_over_the_source_or_the_run_state() -> None:
    """Copying /r/child to /r, the file child/x would land in the source."""
    out = _Collector()
    out.decide([meta("child/x"), meta("children")], [],
               ScanConfig("always", 0, reserved=("child",)))
    assert out.info.special == [("child/x", "reserved")]
    assert [f.rel for f in out.small] == ["children"]


def test_a_single_file_obeys_the_filters() -> None:
    one = ScanConfig("always", 0, single="a.log")
    assert wanted("a.log", one) and not wanted("b.log", one)
    for kw in ({"exclude": ("*.log",)}, {"include": ("*.txt",)}, {"files": frozenset({"b"})}):
        assert not wanted("a.log", replace(one, **kw))


def test_size_age_and_list_filters() -> None:
    """--min-size/--max-size, --min-age/--max-age (as mtime bounds) and --files-from."""
    cfg = ScanConfig(overwrite="always", run_start=0, min_size=10, max_size=100,
                     modified_after=50.0, modified_before=150.0,
                     files=frozenset({"keep", "small", "big", "old", "new", "missing"}))
    src = [meta("keep", 50), meta("small", 9), meta("big", 101), meta("old", 50, mtime=49.0),
           meta("new", 50, mtime=151.0), meta("unlisted", 50)]
    out = _Collector()
    out.decide(src, [], cfg)
    assert [f.rel for f in out.small] == ["keep"]
    assert not out.info.special  # filtered out, not reported as problems
    assert out.info.found == ["keep", "small", "big", "old", "new"]  # there, if not copied


def test_table_round_trip() -> None:
    rng = random.Random(0)
    files = [FileMeta(f"d/{i}", rng.randrange(1 << 40), mtime=rng.random(), changed=1.5,
                      mtime_ns=None if i % 2 else rng.randrange(1 << 62),
                      version=None if i % 2 else f"v{i}", type_key="text||",
                      crc32c=None if i % 3 else rng.randrange(1 << 32), sparse=bool(i % 2),
                      mode=None if i % 4 else 0o644, link=i % 7 == 0,
                      attrs=(("content_type", "text/plain"),) if i % 5 == 0 else ())
             for i in range(50)]
    assert from_table(to_table(files)) == files


def test_empty_table_round_trip() -> None:
    assert from_table(to_table([])) == []

