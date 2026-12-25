import math
from dataclasses import replace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from rayferry.backends.base import Caps, GiB, MiB, TiB
from rayferry.meta import FileMeta, Op, OpKind, Stats
from rayferry.model import Model
from rayferry.packer import (
    LADDER,
    LIMITS,
    MAX_PART,
    META,
    MIN_PART,
    PIPED_FROM,
    RANGE,
    Candidate,
    Large,
    Queues,
    Route,
    candidate,
    cost_of,
    delete_cost,
    files_candidate,
    ladder,
    mem_round,
    meta_candidate,
    num_cpus,
    op_cost,
    queue_of,
    range_candidate,
    short_of,
    take_files,
    take_meta,
)
from rayferry.pipe import HELD

S3 = Caps(multipart=True, min_part=5 * MiB, max_part=5 * GiB, max_parts=10_000,
          max_object=5 * TiB, seekable=True, conditional=True, native_crc=True,
          key_limit=1024, delete_batch=1000, copy_part=True)
AZURE = Caps(multipart=True, min_part=1, max_part=4000 * MiB, max_parts=50_000,
             max_object=190 * TiB, seekable=False, conditional=True, native_crc=False,
             key_limit=1024, delete_batch=256, copy_part=True)
POSIX = Caps(multipart=True, min_part=1, max_part=1 << 62, max_parts=1 << 31,
             max_object=1 << 62, seekable=False, conditional=True, native_crc=False,
             key_limit=4095, delete_batch=1000, copy_part=True)


def carve_all(size: int, targets: list[int], caps: Caps) -> list[tuple[int, int, int]]:
    large = Large(FileMeta("f", size))
    parts = []
    while large.offset < size:
        parts.append(large.carve(targets[len(parts) % len(targets)], caps))
        assert len(parts) <= caps.max_parts
    return parts


def check(parts: list[tuple[int, int, int]], size: int, caps: Caps) -> None:
    offset = 0
    for i, (number, start, end) in enumerate(parts):
        assert number == i + 1
        assert start == offset and end > start
        assert end - start <= caps.max_part
        if i < len(parts) - 1:
            assert end - start >= caps.min_part
        offset = end
    assert offset == size
    assert len(parts) <= caps.max_parts


targets = st.lists(st.integers(MIN_PART, MAX_PART), min_size=1, max_size=20)


@given(size=st.integers(1, 64 * GiB), targets=targets,
       caps=st.sampled_from([S3, AZURE, POSIX]))
@settings(max_examples=300, deadline=None)
def test_parts_cover_the_file_within_limits(size: int, targets: list[int], caps: Caps) -> None:
    check(carve_all(size, targets, caps), size, caps)


@given(size=st.integers(1 * TiB, 5 * TiB), target=st.integers(MIN_PART, MAX_PART),
       caps=st.sampled_from([S3, AZURE]))
@settings(max_examples=20, deadline=None)
def test_huge_files_fit_the_part_count(size: int, target: int, caps: Caps) -> None:
    check(carve_all(size, [target], caps), size, caps)


def test_redo_returns_the_same_range() -> None:
    large = Large(FileMeta("f", 100 * MiB))
    first = large.carve(16 * MiB, S3)
    large.carve(16 * MiB, S3)
    large.redo.append(first[0])
    assert large.carve(64 * MiB, S3) == first


@given(st.floats(0, 64), st.sampled_from([1.0, 2.0, 8.0, 32.0, 96.0]))
def test_ladder_rounds_to_the_nearest_of_a_few_values(x: float, cpu: float) -> None:
    """To the nearest, not up: units that kept a core busy each were given 1.41 CPUs for the
    1.11 they asked, and 22 of them held every CPU of a 32-CPU node."""
    level = ladder(x, cpu)
    assert level <= cpu
    assert level in LADDER or level == cpu or (level > LADDER[-1] and level == int(level))
    if LADDER[0] <= x <= min(cpu, LADDER[-1]):
        assert abs(math.log(level / x)) <= math.log(2) / 8 + 1e-9
    if x > LADDER[-1]:
        assert level >= min(x, cpu) - 1e-9


@given(st.integers(0, 1 << 40))
def test_memory_rounds_to_a_power_of_two(n: int) -> None:
    m = mem_round(n)
    assert m >= max(n, 1) and m >= 64 * MiB
    assert m & (m - 1) == 0


def test_queue_boundaries() -> None:
    assert queue_of(0) == 0
    assert queue_of(LIMITS[0] - 1) == 0
    assert queue_of(LIMITS[0]) == 1
    assert queue_of(LIMITS[-1]) == RANGE
    assert math.isclose(LADDER[0], 1 / 64) and LADDER[-1] == 16


def test_a_big_file_at_the_head_of_a_queue_is_a_unit_of_its_own() -> None:
    """Units are sized from the queue's average file; the head can be far bigger."""
    queues = Queues()
    for i in range(100):
        queues.push(Op(OpKind.COPY, FileMeta(f"small{i}", 20 * MiB)))
    queues.push(Op(OpKind.COPY, FileMeta("huge", 4 * GiB)), front=True)
    route = Route("gs://a", "gs://b", True, True, True, False, False, S3)
    cand = Candidate(queue=3, n=40, threads=8, seconds=5.0, demand={}, memory=0)
    unit = take_files(queues, cand, route, Model(), 1 << 30)
    assert [op.file.rel for op in unit.ops if op.file] == ["huge"]
    cand = Candidate(queue=3, n=40, threads=8, seconds=5.0, demand={}, memory=0)
    assert len(take_files(queues, cand, route, Model(), 1 << 30).ops) == 40


def test_copies_inside_a_store_run_whole_waves_on_many_threads() -> None:
    """11,651 copies of ~96 MB inside S3, ~4 s each, went in units of ~16 copies: each lasted
    as long as its slowest, its other threads idle. Such ops only wait on the store, so a
    unit runs 128 threads, and only whole waves."""
    route = Route("s3://a", "s3://b", True, True, True, False, False, S3)
    queues = Queues()
    for i in range(1000):
        queues.push(Op(OpKind.COPY, FileMeta(f"f{i}", 96_000_000)))
    cand = files_candidate(queues, 3, route, Model(), 5.0, 1 << 30, 5e8)
    assert cand.threads == 128
    assert cand.n % 128 == 0


@pytest.mark.parametrize("kind", [OpKind.PART, OpKind.COPY_PART])
def test_a_part_through_a_node_is_sized_by_half_the_mean_time_a_byte_at_least(
        kind: OpKind) -> None:
    """Parts of 2.4 GB files grew from 24 to 40 MiB as fewer ran at once, all about as slow:
    the slope of their time on size was just above none, and the next part was the largest
    there is, 512 MiB, which one connection on a shared card carried in 37 s. A store's own
    copies share no card, and are sized by the slope."""
    copy = kind is OpKind.COPY_PART
    route = Route("s3://a", "s3://b", True, True, copy, False, False, S3)
    model = Model(n0=1.0)
    for ep, side in (("s3://a", "r"), ("s3://b", "w"), ("s3://b", "c")):
        st = Stats()
        for i in range(100):
            st.add((24 + 16 * i / 100) * MiB, 0.65 + 0.001 * i / 100, 0.001)
        model.update({(ep, side, "binary||"): st}, 0.0)
    queues = Queues()
    queues.open["big"] = Large(FileMeta("big", 2_400_000_000), upload_id="u")
    queues.reheap("big")
    cand = range_candidate(queues, kind, route, model, 5.0, 1 << 30, 5e8)
    assert cand is not None
    sides = 1 if copy else 2
    floored = 5.0 / (sides * 0.5 * 0.65 / (32 * MiB) * model.unit_scale(RANGE))
    assert cand.part == MAX_PART if copy else cand.part <= floored + MiB


def test_a_piped_file_takes_as_long_as_its_slower_side_and_holds_little() -> None:
    """Its write starts with the read's first bytes, and then each waits for the slower."""
    model, size = Model(), 200 * MiB
    plain = Route("s3://a", "file:///d", True, False, False, False, False, POSIX)
    piped = replace(plain, piped=True)
    f = FileMeta("f", size, version="v")
    big = Op(OpKind.FILE, f)
    tr, cr = model.predict("s3://a", "r", f.type_key, size)
    tw, cw = model.predict("file:///d", "w", f.type_key, size)
    first, _ = model.predict("s3://a", "r", f.type_key, 0)
    assert op_cost(big, plain, model)[:4] == (tr + tw, cr + cw, size, size)
    assert op_cost(big, piped, model)[:4] == (max(tr, first + tw), cr + cw, size, HELD)
    # A small file comes in a read or two; a size without a version is only a guess.
    for op in (Op(OpKind.FILE, FileMeta("f", PIPED_FROM - 1, version="v")),
               Op(OpKind.FILE, FileMeta("f", size))):
        assert op_cost(op, piped, model) == op_cost(op, plain, model)
    part = Op(OpKind.PART, FileMeta("f", 2 * size), start=size, end=2 * size)
    assert op_cost(part, piped, model)[0] < op_cost(part, plain, model)[0]


def test_a_unit_reserves_the_cpus_it_uses_not_its_share_of_the_network() -> None:
    """An eighth of a 32-CPU node's card, at a tenth of a core, reserved 4 CPUs: eight such
    units held every CPU of a node while its card was at 80%."""
    caps = {"rx": 1.6e9, "disk_w": 1.2e9, "cpu": 28.8}
    cand = Candidate(queue=3, n=10, threads=2, seconds=5.0, memory=0,
                     demand={"rx": 0.2e9, "disk_w": 0.2e9, "cpu": 0.1})
    assert num_cpus(cand, 32, caps) == ladder(32 * 0.1 / 28.8, 32) < 0.2
    assert short_of(cand, caps, {}) == set()  # a node running nothing takes any unit
    assert short_of(cand, caps, {"rx": 1.0, "disk_w": 1.1e9, "cpu": 1.0}) == {"disk_w"}


def test_a_unit_of_a_quarter_of_an_estimate_or_more_goes_where_half_of_it_fits() -> None:
    """Units hashing huge files read 0.55 GB/s each against a card's estimate of 1.44 GB/s:
    held to whole units, two fit, and the card ran at three quarters for 8 s. Smaller units
    still need all of their demand to fit."""
    caps = {"rx": 1.44e9, "cpu": 28.8}
    coarse = Candidate(queue=0, n=1, threads=8, seconds=5.0, memory=0,
                       demand={"rx": 0.55e9, "cpu": 1.0})
    assert short_of(coarse, caps, {"rx": 1.1e9, "cpu": 2.0}) == set()  # 0.34 of 0.55 fits
    assert short_of(coarse, caps, {"rx": 1.2e9, "cpu": 2.0}) == {"rx"}  # 0.24: not half
    fine = Candidate(queue=0, n=1, threads=8, seconds=5.0, memory=0,
                     demand={"rx": 0.3e9, "cpu": 1.0})
    assert short_of(fine, caps, {"rx": 1.2e9, "cpu": 2.0}) == {"rx"}  # 0.24 of 0.3: all of it


def test_each_key_of_a_delete_is_a_request_that_changes_its_store() -> None:
    """S3 counts every key against its 3,500 writes a second. A batch of 1,000 counted as one
    request, against the source's reads."""
    route, model = Route("s3://a", "s3://b", True, True, False, False, False, S3), Model()
    spent = tuple(FileMeta(f"f{i}", 1, version="v") for i in range(1000))
    t, _, _, _, reqs = delete_cost(Op(OpKind.DELETE, spent=spent), route, model)
    assert reqs == (("s3://a|w", 1000),) and t == model.predict("s3://a", "d", "", 1000)[0]
    _, _, _, _, reqs = delete_cost(Op(OpKind.DELETE, spent=spent, mirror=True), route, model)
    assert reqs == (("s3://b|w", 1000), ("s3://a|r", 1))  # deleted there, looked for here
    _, _, _, _, reqs = delete_cost(Op(OpKind.DELETE, spent=spent, check=True), route, model)
    assert reqs == (("s3://a|w", 1000), ("s3://b|r", 1000))  # each copy looked at first
    cand = candidate(META, cost_of([Op(OpKind.DELETE, spent=spent)], route, model), 1, route,
                     model)
    assert cand.demand["s3://a|w|ops"] == pytest.approx(1000 / cand.seconds)


def test_a_unit_of_deletes_asks_its_store_for_a_quarter_of_what_it_takes() -> None:
    """16 deletes of 1,000 keys on 16 threads asked S3 for 29,000 a second, where it takes
    3,500, and one alone left the estimate half used; four units now fill it, each running about
    a second. A batch is split where one alone would ask for more than that: at the 950 keys a
    second S3 deletes a request each from one process, a thousand keys would ask for some 900.
    Starts, which uploads wait for, go in units of their own."""
    route, model, q = Route("s3://a", "s3://b", True, True, False, False, False, S3), Model(), \
        Queues()
    spent = tuple(FileMeta(f"f{i}", 1, version="v") for i in range(1000))
    start = Op(OpKind.START, FileMeta("big", 1 << 30, version="v"))
    q.meta.extend([start, *[Op(OpKind.DELETE, spent=spent)] * 20])
    cand = meta_candidate(q, route, model, caps={"s3://a|w|ops": 3500.0})
    assert cand.ops == [start]
    take_meta(q, cand)
    cand = meta_candidate(q, route, model, caps={"s3://a|w|ops": 3500.0})
    keys = [len(op.spent) for op in cand.ops]
    assert cand.threads == 1 and len(keys) == 1 and 500 < keys[0] < 1000  # its batch split
    assert 0.5 < cand.seconds < 2.0
    assert cand.demand["s3://a|w|ops"] <= 3500 / 4 * 1.01
    cand = meta_candidate(q, route, model, caps={"s3://a|w|ops": 1000.0})  # an estimate cut
    keys = [len(op.spent) for op in cand.ops]
    assert cand.threads == 1 and max(keys) < 100  # batches split smaller still
    assert 0.5 < cand.seconds < 2.0 and cand.demand["s3://a|w|ops"] <= 1000 / 4 * 1.01
    assert cand.demand["s3://a|w|ops"] <= 1000 / 4
    assert sum(len(op.spent) for op in q.meta) == 20_000  # nothing lost in the split
    q.meta.clear()
    q.meta.extend([Op(OpKind.DELETE, spent=spent)] * 20)
    cand = meta_candidate(q, route, model, caps={"s3://a|w|ops": 35_000.0})
    assert cand.threads == 8 and len(cand.ops) == 8  # 8,000 keys of the 8,750 a second room
    assert 1.0 < cand.seconds < 2.0 and cand.demand["s3://a|w|ops"] <= 35_000 / 4


@pytest.mark.parametrize(("gather", "caps", "streamed"), [
    ("pack", replace(S3, pipe_to=True), True),  # tar into a pipe
    ("pack", S3, False),  # made whole, then written
    ("compact", S3, True),  # in parts of a multipart upload
    ("compact", replace(POSIX, dirs=True), False),  # to a disk: made whole
])
def test_a_group_written_as_read_holds_its_files_read_ahead(
        gather: str, caps: Caps, streamed: bool) -> None:
    """Costed as made whole until its units said, 17 units of a pack took a node's memory for
    6 s where it had room for 40: one holds READERS of its files and what waits to be sent."""
    from rayferry.meta import MapJob
    from rayferry.model import MAP_HELD
    from rayferry.packer import READERS, STREAM_HELD, written_as_read

    job = MapJob(f"rayferry.shards:{'tar' if gather == 'pack' else 'join'}", "fn://x",
                 writes=True, gather=gather)
    route = replace(Route("s3://a", "s3://b", True, True, False, False, False, caps), job="map",
                    map=job)
    members = tuple(FileMeta(f"{i:04d}", MiB) for i in range(1000))
    op = Op(OpKind.MAP, FileMeta("out", 1000 * MiB), members=members)
    held = op_cost(op, route, Model())[3]
    assert written_as_read(job, caps) is streamed
    assert held == (int(READERS * MiB * MAP_HELD) + STREAM_HELD if streamed
                    else int(1000 * MiB * MAP_HELD))
