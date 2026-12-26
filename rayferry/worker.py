"""The Ray task that moves bytes: one unit's ops on a thread pool, with retries and timing."""

from __future__ import annotations

import contextlib
import hashlib
import io
import itertools
import logging
import math
import random
import resource
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field, replace
from typing import Any, Protocol, TypeVar, cast

import google_crc32c
import ray

from rayferry import maps, shards
from rayferry.backends import open_backend
from rayferry.backends.base import (
    MISREAD,
    Backend,
    Pipes,
    SourceChanged,
    kept_ns,
    mtime_text,
    named_type,
    put_on_write,
    typed,
)
from rayferry.meta import (
    AGAIN,
    BATCHED,
    NO_COPY,
    STILL_THERE,
    Classified,
    FileMeta,
    Kind,
    MapJob,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Scope,
    StatKey,
    Stats,
    Unit,
    UnitResult,
    past,
)
from rayferry.packer import (
    HASH_AHEAD,
    LIMITS,
    MAP_MOST,
    MAP_RANGE,
    MIN_PART,
    PIPED_FROM,
    READERS,
    STREAM_CHUNK,
    batch_key,
    hash_key,
    map_ranges,
    pipes,
    written_as_read,
)
from rayferry.pipe import Pipe
from rayferry.roots import RootLost, confirm

log = logging.getLogger("rayferry")
ATTEMPTS = 8
BACKOFF_BASE, BACKOFF_CAP = 0.1, 20.0
RETRY_WINDOW = 600.0  # no new attempt this long after an op first started
# A read may take this many seconds, and one more for each CRAWL bytes. A timeout only notices a
# connection that has gone silent, not one that delivers a few bytes now and then.
PATIENCE, CRAWL = 300.0, 10_000
LOOK = 5.0  # seconds between looks for reads that have taken longer
REPORT = 1.0  # seconds between what a running unit tells its node's probe
T = TypeVar("T")


def retry_delay(attempt: int, started: float, c: Classified) -> float | None:
    """How long to wait after a failed attempt, or None to give up."""
    delay = max(random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt)),
                c.retry_after or 0.0)
    late = time.monotonic() + delay - started > RETRY_WINDOW
    return None if late or attempt + 1 == ATTEMPTS else delay


def patiently(b: Backend, fn: Callable[..., T], *args: Any) -> T:
    """Call a backend outside a unit, retried as a unit's ops are: one SlowDown must not
    exclude a node or fail a run."""
    started = time.monotonic()
    for attempt in range(ATTEMPTS):
        try:
            return fn(*args)
        except Exception as exc:
            c = b.classify(exc)
            delay = retry_delay(attempt, started, c)
            if not c.retryable or c.scope is Scope.RUN or delay is None:
                raise
            time.sleep(delay)
    raise AssertionError("unreachable")


class PhaseError(Exception):
    def __init__(self, side: str, endpoint: str, classified: Classified, exc: BaseException):
        super().__init__(f"{side}:{endpoint}: {type(exc).__name__}: {exc}"[:500])
        self.side, self.endpoint, self.classified = side, endpoint, classified


class TokenBucket:
    """Limits op starts per second across the unit's threads. The burst is a second's worth
    and at least one op per thread, so the first wave starts at once, as predicted."""

    def __init__(self, rate: float, threads: int) -> None:
        self.rate, self.burst = rate, max(rate, threads, 1.0)
        self.tokens, self.stamp = self.burst, time.monotonic()
        self.lock = threading.Lock()

    def take(self) -> None:
        if math.isinf(self.rate):
            return
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.burst, self.tokens + (now - self.stamp) * self.rate)
                self.stamp = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait = (1.0 - self.tokens) / self.rate
            time.sleep(wait)


class Pace:
    """Limits bytes per second across the unit's threads, for --max-gbps. An op pays for its
    bytes before it reads them, up to a second ahead, and settle() waits for the rest."""

    def __init__(self, rate: float) -> None:
        self.rate, self.paid, self.waited = rate, time.monotonic(), 0.0
        self.lock = threading.Lock()

    def pay(self, nbytes: int, ahead: float = 1.0) -> float:
        """Returns how long it waited."""
        if math.isinf(self.rate):
            return 0.0
        with self.lock:
            now = time.monotonic()
            self.paid = max(self.paid, now) + nbytes / self.rate
            wait = max(0.0, self.paid - ahead - now)
            self.waited += wait
        time.sleep(wait)
        return wait

    def settle(self) -> float:
        return self.pay(0, ahead=0.0)


class Timed(Protocol):
    """What the meter times: a store, or a map's function."""

    endpoint: str

    def classify(self, exc: BaseException) -> Classified: ...


class Meter:
    """Thread-safe counters a unit returns: per-key sufficient statistics and error counts."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stats: dict[StatKey, Stats] = {}
        self.requests: dict[tuple[str, str], int] = {}
        self.throttled: dict[tuple[str, str], float] = {}  # when, the last time
        self.read = self.written = self.transient = 0
        self.new: dict[StatKey, Stats] = {}  # what no report has carried yet
        self.told = -math.inf  # when it last reported

    def timed(self, backend: Timed, side: str, tkey: str, size: int,
              fn: Callable[..., T], *args: Any, requests: int = 1) -> T:
        """fn(*args), timed under (backend, side, tkey) and counted as requests to the store:
        a delete of many keys is that many, as the store counts them."""
        key = (backend.endpoint, side)
        with self.lock:
            self.requests[key] = self.requests.get(key, 0) + requests
        t, c = time.perf_counter(), time.thread_time()
        try:
            result = fn(*args)
        except PhaseError:
            raise
        except Exception as exc:
            raise PhaseError(side, backend.endpoint, backend.classify(exc), exc) from exc
        self.record(backend.endpoint, side, tkey, size, time.perf_counter() - t,
                    time.thread_time() - c)
        return result

    def record(self, endpoint: str, side: str, tkey: str, size: int, seconds: float,
               cpu: float) -> None:
        """A timing taken outside timed(): an archive's unpacking, between its reads."""
        with self.lock:
            for into in (self.stats, self.new):
                into.setdefault((endpoint, side, tkey), Stats()).add(size, seconds, cpu)
            if side == "r":
                self.read += size
            elif side == "w":
                self.written += size

    def spent(self, backend: Timed, side: str, tkey: str, size: int, cpu: float) -> None:
        """CPU spent on what a timed request read, after it: a digest made in order. Counted
        with the request, as if spent in it, so the model learns what such reads cost."""
        with self.lock:
            for into in (self.stats, self.new):
                st = into.setdefault((backend.endpoint, side, tkey), Stats())
                st.c += cpu
                st.sc += size * cpu

    def failed(self, err: PhaseError) -> None:
        """A throttle is the store's answer to the whole cluster, which slows down for it. It
        says nothing about this node, so it must not count toward pausing the node."""
        with self.lock:
            if err.classified.kind is Kind.THROTTLED:
                self.throttled[err.endpoint, err.side] = time.monotonic()
            else:
                self.transient += 1

    def news(self) -> tuple[dict[StatKey, Stats], dict[tuple[str, str], float]]:
        """What finished since it was last asked, and how long ago each store last throttled
        the unit, if it did since then."""
        now = time.monotonic()
        with self.lock:
            new, self.new, told, self.told = self.new, {}, self.told, now
            return new, {k: now - t for k, t in self.throttled.items() if t > told}


@contextlib.contextmanager
def _reporting(meter: Meter, probe: Any) -> Iterator[None]:
    """Tell the node's probe what the unit has finished, each REPORT s while it runs, for the
    dispatcher to hear with the node's counters, rather than all of it as the unit ends."""
    if probe is None:
        yield
        return
    done = threading.Event()

    def report() -> None:
        while not done.wait(REPORT):
            stats, throttles = meter.news()
            if stats or throttles:
                probe.heard.remote(stats, throttles)

    thread = threading.Thread(target=report, name="rayferry-report", daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()


class GivenUp(Exception):
    """This read took too long, and its op has been reported as one to try again: whatever it
    still brings must not be written."""


@dataclass(eq=False)
class Watch:
    """A read under way, by an op's thread. Its own object, not its thread: a piped read can
    outlast its op's attempt, and must not end the watch on the next attempt's read."""

    deadline: float


def _crc(data: bytes, verify: bool) -> int | None:
    return google_crc32c.value(data) if verify else None


@dataclass(frozen=True, slots=True)
class Ctx:
    unit: Unit
    src: Backend
    dst: Backend
    meter: Meter
    pace: Pace
    due: dict[int, Watch] = field(default_factory=dict)  # by op thread, its read under way
    put: dict[str, str] = field(default_factory=dict)  # set on every write: put_on_write
    keep: bool = False  # keep_mtime at the destination
    lock: threading.Lock = field(default_factory=threading.Lock)
    ran: set[int] = field(default_factory=set)  # ops through the map's function: see _ran
    tell_ran: Callable[[], Any] | None = None  # called once all of them are


def tells_ran(job: MapJob | None) -> bool:
    """Whether a unit tells its node's probe once it has run the map's function on all its
    files: a function run here on each file, whose output is then written. What is left of
    the unit holds no core, and the dispatcher gives the node a unit more for it."""
    return job is not None and job.writes and not (
        job.invoked or job.gather or job.unpacks)


def _ran(x: Ctx, i: int) -> None:
    """Op i is through the map's function, or has ended: the unit says so once all its ops are.
    An op tried again runs it again, at worst on a core that is taken."""
    if x.tell_ran is None:
        return
    with x.lock:
        if i in x.ran:
            return
        x.ran.add(i)
        if len(x.ran) < len(x.unit.ops):
            return
    x.tell_ran()


def _watch(x: Ctx, size: int) -> tuple[int, Watch]:
    """Start the clock on a read by this thread's op: _results gives the op up past it."""
    me, w = threading.get_ident(), Watch(time.monotonic() + PATIENCE + size / CRAWL)
    x.due[me] = w
    return me, w


def _take(x: Ctx, me: int, w: Watch) -> bool:
    """End the watch on a read, if it is still on: the read when it ends, or _results when it
    gives up on it. Only the first of the two gets it."""
    with x.lock:
        if x.due.get(me) is not w:
            return False
        del x.due[me]
        return True


def _read(x: Ctx, f: FileMeta, start: int = 0, end: int | None = None,
          at: Backend | None = None, key: str = "") -> tuple[bytes, dict[str, str]]:
    """Read from the source, as it was listed; or, for a check, from the destination: timed
    under key, or the file's type."""
    store = at or x.src
    size = (f.size if end is None else end) - start
    x.pace.pay(size)
    me, w = _watch(x, size)
    try:
        data, attrs = x.meter.timed(store, "r", key or f.type_key, size, store.read, f.rel,
                                    start, end, f.version if store is x.src else None)
    finally:
        if not _take(x, me, w):  # taken by _results
            raise GivenUp
    if len(data) != size and (end is not None or f.version):  # without one, size is a guess
        raise PhaseError("r", store.endpoint, Classified(Kind.PRECONDITION),
                         ValueError(f"got {len(data)} bytes, not {size}"))
    return data, attrs


def _in_order(x: Ctx, f: FileMeta, start: int, end: int, at: Backend | None = None,
              key: str = "") -> Iterator[bytes]:
    """A range of a file in chunks, HASH_AHEAD of them read side by side, given in order. The
    next is asked for once the caller lets go of the last (del), so no more than HASH_AHEAD
    are held."""
    offsets = iter(range(start, end, STREAM_CHUNK))
    with ThreadPoolExecutor(HASH_AHEAD) as pool:

        def begin(off: int) -> Future[tuple[bytes, dict[str, str]]]:
            return pool.submit(_read, x, f, off, min(off + STREAM_CHUNK, end), at, key)

        reading = deque(begin(off) for off in itertools.islice(offsets, HASH_AHEAD))
        while reading:
            data = reading.popleft().result()[0]
            yield data
            del data
            if (off := next(offsets, None)) is not None:
                reading.append(begin(off))


def _check(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    """Read a range of a file at both ends, HASH_AHEAD chunks side by side, and compare their
    CRC32Cs. A destination that lacks it now, or has it at another size, differs: that is no
    error. A chunk at a time, one connection read a piece of 256 MiB at both ends: a check
    of 10 huge files ran 3 s past the rest on its last pieces, at 89% of what its card
    allows in tests/sim.py, and at 98% side by side."""
    crcs = []
    for at in (x.src, x.dst):
        crc = 0
        try:
            for data in _in_order(x, f, op.start, op.end, at):
                crc = google_crc32c.extend(crc, data)
                del data
        except PhaseError as err:
            if at is x.src or err.classified.kind not in (Kind.NOT_FOUND, Kind.PRECONDITION):
                raise
            return OpResult(i, Outcome.DONE, f"at the destination: {err}"[:300])
        crcs.append(crc)
    return OpResult(i, Outcome.DONE, "" if crcs[0] == crcs[1] else (
        f"bytes {op.start:,} to {op.end:,} differ: CRC32C {crcs[0]:08x} at the source, "
        f"{crcs[1]:08x} at the destination"))


def _hash(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    """Read a range of a file in chunks, HASH_AHEAD of them side by side, and digest them in
    order as they arrive."""
    crc = 0
    others = {a: hashlib.new(a) for a in op.algos if a != "crc32c"}
    key = hash_key(f.type_key, op.algos)
    for data in _in_order(x, f, op.start, op.end, key=key):
        began = time.thread_time()
        if "crc32c" in op.algos:
            crc = google_crc32c.extend(crc, data)
        for h in others.values():
            h.update(data)
        x.meter.spent(x.src, "r", key, len(data), time.thread_time() - began)
        del data  # before the next read, so that no more than HASH_AHEAD chunks are held
    return OpResult(i, Outcome.DONE, crc32c=crc if "crc32c" in op.algos else None,
                    attrs=tuple((a, h.hexdigest()) for a, h in others.items()))


def _restore(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    """Ask for an archived object to be made readable: its detail says if it was already."""
    days, tier = x.unit.restore
    asked = x.meter.timed(x.src, "u", "restore", 0, x.src.restore, f.rel, days, tier)
    return OpResult(i, Outcome.DONE, asked)


def _map(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    """Give a file to the map's function. Bytes it returns are written as the file's output;
    anything else but None is kept, as text, for results.parquet."""
    job = cast(MapJob, x.unit.map)
    if job.invoked:
        return _invoke(i, f, job, x)
    if op.members:
        return _gather(i, op, f, x, job)
    if job.unpacks and op.check:  # unpacked by an earlier run: left, if its last file is there
        there = dict(op.attrs)["there"]
        if x.meter.timed(x.dst, "m", "head", 0, x.dst.head, there) is not None:
            return OpResult(i, Outcome.SKIPPED)
        return OpResult(i, Outcome.CHANGED, f"{there} is gone")
    if job.unpacks:
        return _unpack(i, f, x, job)
    suffix = job.suffix
    if op.end:  # a part of a line file: its lines, after the file's first if that names columns
        data = _lines(x, f, op.start, op.end, op.end - op.start)
        head = _lines(x, f, 0, 1, job.split) if op.start and maps.kind_of(f.rel)[0] in (
            maps.HEADED) else b""
        if data is None or head is None:
            return OpResult(i, Outcome.FAILED, "a line longer than the split size: raise "
                            f"--split-size above {job.split:,} bytes")
        data = head + data  # no lines at all, if a long one began in an earlier part
        suffix = f".part{op.part:05d}{suffix}"
    else:
        data = _whole(x, f)
    fn = maps.Function(job)
    try:
        got = x.meter.timed(fn, "f", f.type_key, len(data), fn, data, f)
    except PhaseError as err:  # anything else it raises is this file's failure
        if isinstance(err.__cause__, maps.TryAgain):
            return OpResult(i, Outcome.RETRY, f"the function asked to try again: {err.__cause__}")
        raise
    finally:
        _ran(x, i)  # its output's write needs no core
    if got is None:
        return OpResult(i, Outcome.DONE)
    if not isinstance(got, (bytes, bytearray, memoryview)):
        return OpResult(i, Outcome.DONE, attrs=(("result", str(got)[:RESULT_MOST]),))
    if not job.writes:
        return OpResult(i, Outcome.FAILED, "the function returned bytes, and there is no "
                        "destination to write them to")
    rel, out = maps.out_name(f.rel, suffix, job.swap), bytes(got)
    crc = _crc(out, x.unit.verify)
    made = replace(f, rel=rel, size=len(out), crc32c=crc, sparse=False)
    x.meter.timed(x.dst, "w", f.type_key, len(out), x.dst.write, rel, out,
                  {**named_type(rel), **x.put}, made, x.unit.no_clobber, crc)
    return OpResult(i, Outcome.DONE, crc32c=crc, attrs=(("output", rel),))


def _whole(x: Ctx, f: FileMeta) -> bytes:
    """A map's file, read whole: in ranges of MAP_RANGE, HASH_AHEAD side by side, if larger."""
    n = map_ranges(f)
    if n == 1:
        return _read(x, f)[0]
    with ThreadPoolExecutor(min(n, HASH_AHEAD)) as pool:
        return b"".join(pool.map(lambda at: _read(x, f, at, min(at + MAP_RANGE, f.size))[0],
                                 range(0, f.size, MAP_RANGE)))


def _gather(i: int, op: Op, out: FileMeta, x: Ctx, job: MapJob) -> OpResult:
    """A group's files, read READERS at a time, made one output by the function: rayferry pack
    and compact. Not if the output is there already and newer than every one of them (a
    shard, at the size it would be): SKIPPED. out's time is the newest of theirs. compact
    without --replace names an output for its number and its files: one there by that name
    holds these files, and once it is there, the outputs it replaces go (shards.stale)."""
    numbered = shards.NUMBERED.fullmatch(out.rel)
    found: list[FileMeta] = []
    last = dict(op.attrs).get("last") == "1"
    if numbered is not None:  # the outputs of its folder, name and kind, or of its number too
        found = _beginning(x, f"{numbered['stem']}-" + ("" if last else f"{numbered['n']}-"))
        there = any(f.rel == out.rel for f in found)
        if job.overwrite == "never" and (there or shards.stale(found, out.rel, False)):
            return OpResult(i, Outcome.SKIPPED)
        if job.overwrite == "if-different" and there:
            return _replaced(i, Outcome.SKIPPED, out, x, found, last)
    elif job.overwrite != "always":
        there = x.meter.timed(x.dst, "m", "head", 0, x.dst.head, out.rel)
        # On a disk an output takes its newest file's time, which can come back a nanosecond
        # earlier: as for a map's output, older means older by more than a second.
        if there is not None and (job.overwrite == "never" or (
                there.mtime + 1.0 >= out.mtime and (job.gather != "pack" or there.size == (
                    shards.tar_size(op.members))))):
            return OpResult(i, Outcome.SKIPPED)
    if not written_as_read(job, x.dst.caps):
        crc = _gathered(x, op, out, job)
    elif job.gather == "pack":
        crc = _tar_piped(x, op, out, job)
    else:
        crc = _compacted(x, op, out, job)
    if numbered is not None:
        return _replaced(i, Outcome.DONE, out, x, found, last, crc)
    return OpResult(i, Outcome.DONE, crc32c=crc, attrs=(("output", out.rel),))


def _made(x: Ctx, op: Op, out: FileMeta, job: MapJob) -> bytes:
    """A group's output made from all its files, read READERS at a time."""
    with ThreadPoolExecutor(min(READERS, len(op.members))) as pool:
        datas = list(pool.map(lambda m: _member(x, m), op.members))
    fn = maps.Function(job)
    return bytes(x.meter.timed(fn, "f", out.type_key, out.size, fn, datas, list(op.members)))


def _gathered(x: Ctx, op: Op, out: FileMeta, job: MapJob) -> int | None:
    """A group's output made from all its files, then written whole. Returns its CRC32C, if
    the unit keeps them."""
    body = _made(x, op, out, job)
    crc = _crc(body, x.unit.verify)
    _folders(x, [out.rel])
    made = replace(out, size=len(body), crc32c=crc, version=None, sparse=False)
    x.meter.timed(x.dst, "w", out.type_key, len(body), x.dst.write, out.rel, body,
                  {**named_type(out.rel), **x.put}, made, False, crc)
    return crc


def _compacted(x: Ctx, op: Op, out: FileMeta, job: MapJob) -> int | None:
    """rayferry compact's output, as _gathered makes it, written as its files are read: READERS
    at a time and in order, joined a file at a time (shards.Joining), and sent in parts of a
    multipart upload once there is more than a part of it. Read whole and only then written, a
    node's card carried the reads and the writes in turn, the units side by side reading
    together and then writing together, as rayferry pack's did before _tar_piped. Parquet files
    that can't be joined a file at a time are joined whole, read again, and sent the same way:
    on Azure a blob with blocks of ours staged takes only blocks named as ours are, and its
    client names its own otherwise. Returns the output's CRC32C, if the unit keeps them."""
    members = op.members
    fn = maps.Function(job)  # the join's own failures are the group's, as when joined whole
    joining = x.meter.timed(fn, "f", out.type_key, 0, lambda: shards.Joining(
        members[0], **dict(job.args)))  # a --level the codec refuses, too
    up = _Upload(x, out, sum(m.size for m in members))
    pool = ThreadPoolExecutor(min(READERS, len(members)))

    def parsed(m: FileMeta) -> Any:  # decoded on its reader's thread, side by side
        data = _member(x, m)
        return x.meter.timed(fn, "f", out.type_key, len(data), joining.parse, data, m)

    try:
        ahead = deque(pool.submit(parsed, m) for m in members[:READERS])
        for k, m in enumerate(members):
            got = ahead.popleft().result()
            if k + READERS < len(members):
                ahead.append(pool.submit(parsed, members[k + READERS]))
            up.write(x.meter.timed(fn, "f", out.type_key, 0, joining.put, got, m))
        up.write(x.meter.timed(fn, "f", out.type_key, 0, joining.end))
        return up.commit()
    except PhaseError as err:
        up.abort()
        if not isinstance(err.__cause__, shards.Whole):
            raise
    except BaseException:
        up.abort()
        raise
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    body = _made(x, op, out, job)
    up = _Upload(x, out, len(body))
    try:
        up.write(body)
        return up.commit()
    except BaseException:
        up.abort()
        raise


UPLOADS = 4  # parts of one output sent at once, while the output goes on being made


class _Upload:
    """A file whose length is known only once it is made, written as it is made: in parts of a
    multipart upload once there is a part of it, UPLOADS at once behind the making, else whole
    at the end. Sent one at a time by the thread that joined them, a group of 2,000 Parquet
    files waited on 36 parts in turn, and took as long as joined whole and written at once."""

    def __init__(self, x: Ctx, out: FileMeta, about: int) -> None:
        caps = x.dst.caps
        self.x, self.out = x, out
        self.attrs = {**named_type(out.rel), **x.put}
        # Parts of MIN_PART, or more if twice what its files hold would take too many.
        self.part = min(caps.max_part,
                        max(caps.min_part, MIN_PART, -(-2 * about // caps.max_parts)))
        self.held: list[bytes] = []  # made, not yet sent
        self.n = self.sent = 0  # bytes held; bytes sent in parts
        self.parts: list[tuple[int, str, int, int | None]] = []
        self.sending: deque[Future[tuple[int, str, int, int | None]]] = deque()
        self.pool: ThreadPoolExecutor | None = None
        self.upload: str | None = None
        self.crc: int | None = 0 if x.unit.verify else None

    def write(self, data: bytes) -> None:
        if not data:
            return
        if self.crc is not None:
            self.crc = google_crc32c.extend(self.crc, data)
        self.held.append(data)
        self.n += len(data)
        if self.n < self.part:
            return
        held = b"".join(self.held) if len(self.held) > 1 else self.held[0]
        view, at = memoryview(held), 0
        while self.n - at >= self.part and self._count() + 1 < self.x.dst.caps.max_parts:
            self._send(bytes(view[at:at + self.part]))  # the last part takes the rest, past
            at += self.part  # the store's most
        rest = held[at:]
        self.held, self.n = ([rest] if rest else []), len(rest)

    def _count(self) -> int:
        return len(self.parts) + len(self.sending)

    def _send(self, data: bytes) -> None:
        x, rel = self.x, self.out.rel
        if self.upload is None:
            _folders(x, [rel])
            self.upload = x.meter.timed(x.dst, "u", "start", 0, x.dst.mpu_start, rel, self.attrs,
                                        self.out, x.unit.verify)
            self.pool = ThreadPoolExecutor(UPLOADS)
        while len(self.sending) >= UPLOADS:  # what is held waits for a part to go
            self.parts.append(self.sending.popleft().result())
        assert self.pool is not None
        self.sending.append(self.pool.submit(self._part, self.upload, self._count() + 1,
                                             self.sent, data))
        self.sent += len(data)

    def _part(self, upload: str, number: int, offset: int, data: bytes,
              ) -> tuple[int, str, int, int | None]:
        x, crc = self.x, _crc(data, self.x.unit.verify)
        etag = x.meter.timed(x.dst, "w", self.out.type_key, len(data), x.dst.mpu_part,
                             self.out.rel, upload, number, offset, data, crc)
        return number, etag, len(data), crc

    def commit(self) -> int | None:
        x, rel, rest = self.x, self.out.rel, b"".join(self.held)
        made = replace(self.out, size=self.sent + len(rest), crc32c=self.crc, version=None,
                       sparse=False)
        if self.upload is None:
            _folders(x, [rel])
            x.meter.timed(x.dst, "w", self.out.type_key, len(rest), x.dst.write, rel, rest,
                          self.attrs, made, False, self.crc)
            return self.crc
        if rest:
            self._send(rest)
        while self.sending:
            self.parts.append(self.sending.popleft().result())
        self._stop()
        x.meter.timed(x.dst, "u", "finalize", len(self.parts), x.dst.mpu_complete, rel,
                      self.upload, tuple(self.parts), self.attrs, made, self.crc, False)
        return self.crc

    def _stop(self) -> None:
        if self.pool is not None:
            self.pool.shutdown(wait=True)
            self.pool = None

    def abort(self) -> None:
        for sending in self.sending:  # those not begun never are; the rest end, then it goes
            sending.cancel()
        self.sending.clear()
        self._stop()
        if self.upload is not None:
            try:
                self.x.dst.mpu_abort(self.out.rel, self.upload)
            except Exception as exc:  # it stays until the bucket's lifecycle rule drops it
                log.warning("could not abort the upload of %s: %s", self.out.rel, exc)
            self.upload = None


def _tar_piped(x: Ctx, op: Op, out: FileMeta, job: MapJob) -> int | None:
    """rayferry pack's shard, as _gather makes it, written as its files are read: READERS at a
    time, in order, on a thread of their own. Read whole and only then written, a node's card
    carried the reads and the writes in turn, the units side by side reading together and then
    writing together: a pack of 300 kB files took 50 s in tests/sim.py where the card allowed
    30, and 38 s written as read. The packer still costs a shard as read, made, then written;
    the queue's unit scale learns what the overlap saves. Costed as the slower of its reads and
    its write, the pack took 34 s, but one of 22 kB files, each shard a run's length of
    requests, started 10 of its 17 at once where it had started all, and took twice as long.
    Returns the shard's CRC32C, if the unit keeps them."""
    members, size = op.members, shards.tar_size(op.members)
    _folders(x, [out.rel])
    pipe = Pipe(size, x.unit.verify)
    fn = maps.Function(job)  # each file's entry is timed as the function's work: untimed, the
    # planner kept costing a shard's CPU at its prior for a function, 40 times what tar takes

    def pump() -> None:
        pool = ThreadPoolExecutor(min(READERS, len(members)))
        try:
            ahead = deque(pool.submit(_member, x, m) for m in members[:READERS])
            for k, m in enumerate(members):
                data = ahead.popleft().result()
                if k + READERS < len(members):
                    ahead.append(pool.submit(_member, x, members[k + READERS]))
                for piece in x.meter.timed(fn, "f", out.type_key, len(data), shards.entry,
                                           data, m):  # tar's failure is the function's
                    pipe.put(piece)
            pipe.put(bytes(shards.END))
        except BaseException as exc:
            pipe.end(exc)
        else:
            pipe.end()
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    threading.Thread(target=pump, name="rayferry-pack", daemon=True).start()
    made = replace(out, size=size, crc32c=None, version=None, sparse=False)
    try:
        x.meter.timed(x.dst, "w", out.type_key, size, cast(Pipes, x.dst).write_from, out.rel,
                      pipe, {**named_type(out.rel), **x.put}, made, False, None)
    except BaseException as exc:
        if pipe.error is not None and pipe.error is not exc:  # a read failed first
            raise pipe.error from exc
        raise
    finally:
        pipe.stop()
    return pipe.crc


def _beginning(x: Ctx, prefix: str) -> list[FileMeta]:
    """The destination's files whose names begin with prefix, all in one folder."""
    if not x.dst.caps.seekable:
        files, _ = x.meter.timed(x.dst, "m", "list", 0, x.dst.list_dir,
                                 prefix.rpartition("/")[0])
        return [f for f in files if f.rel.startswith(prefix)]
    found: list[FileMeta] = []
    at, more = prefix, True
    while more:
        got, more = x.meter.timed(x.dst, "m", "list", 0, x.dst.list_range, at, past(prefix),
                                  1000)
        found += [f for f in got if f.rel.startswith(prefix)]
        if not got:
            break
        at = got[-1].rel
    return found


def _replaced(i: int, outcome: Outcome, out: FileMeta, x: Ctx, found: list[FileMeta],
              last: bool, crc: int | None = None) -> OpResult:
    """compact's output out is there: delete the outputs it replaces, each only as listed
    before it was written. One kept would hold some of its rows twice, so the op fails with
    why, and a rerun, finding out there, tries again."""
    old = {f.rel: f.version for f in shards.stale(found, out.rel, last)}
    kept = x.meter.timed(x.dst, "m", "delete", len(old), x.dst.delete, old,
                         requests=len(old)) if old else {}
    if kept:
        rel, why = next(iter(kept.items()))
        return OpResult(i, Outcome.FAILED, f"written, but an output it replaces, {rel}, was "
                        f"kept: {why}")
    if outcome is Outcome.SKIPPED:
        return OpResult(i, outcome)
    return OpResult(i, outcome, crc32c=crc, attrs=(("output", out.rel),))


def _member(x: Ctx, m: FileMeta) -> bytes:
    """One of a group's files, tried again as an op is: one throttle must not cost the group
    every file it has read."""
    started = time.monotonic()
    for attempt in range(ATTEMPTS):
        try:
            return _read(x, m)[0]
        except PhaseError as err:
            delay = retry_delay(attempt, started, err.classified) if (
                err.classified.retryable and err.classified.scope is not Scope.RUN) else None
            if delay is None or attempt == ATTEMPTS - 1:
                raise
            x.meter.failed(err)
            time.sleep(delay)
    raise AssertionError("unreachable")


def _folders(x: Ctx, rels: list[str]) -> None:
    """Where a store has folders, those these files go in: a file there is written only into
    one that is there."""
    if x.dst.caps.dirs:
        for folder in sorted({rel.rpartition("/")[0] for rel in rels} - {""}):
            x.meter.timed(x.dst, "m", "mkdir", 0, x.dst.mkdir, folder)


IN_FLIGHT = 256 << 20  # an archive's files read and not yet written: one larger goes alone


class _Window(io.RawIOBase):
    """A file as a file object, read a window of STREAM_CHUNK at a time where it is asked for:
    on the op's own thread, so that a read that hangs is given up as any other is."""

    def __init__(self, x: Ctx, f: FileMeta) -> None:
        super().__init__()
        self.x, self.f, self.pos, self.at, self.data = x, f, 0, 0, b""
        self.seconds = self.cpu = 0.0  # spent reading

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.pos

    def seek(self, pos: int, whence: int = 0) -> int:
        self.pos = pos + (0, self.pos, self.f.size)[whence]
        return self.pos

    def readinto(self, b: Any) -> int:
        if self.pos >= self.f.size:
            return 0
        if not self.at <= self.pos < self.at + len(self.data):
            t, c = time.perf_counter(), time.thread_time()
            self.data = b""  # not two windows held at once
            self.data, _ = _read(self.x, self.f, self.pos,
                                 min(self.pos + STREAM_CHUNK, self.f.size))
            self.at = self.pos
            self.seconds += time.perf_counter() - t
            self.cpu += time.thread_time() - c
        got = self.data[self.pos - self.at:self.pos - self.at + len(b)]
        b[:len(got)] = got
        self.pos += len(got)
        return len(got)


def _unpack(i: int, f: FileMeta, x: Ctx, job: MapJob) -> OpResult:
    """rayferry unpack: each of an archive's files written beside it as the archive is read,
    READERS at a time and IN_FLIGHT bytes held at most, so an archive of any size streams
    through. Each file is held whole: one over MAP_MOST fails the archive, as a name that lands
    outside its folder does, and what came before it is written."""
    folder = f.rel.rpartition("/")[0]
    src, done = _Window(x, f), threading.Condition()
    held, writing, names, folders, last = 0, set[str](), set[str](), set[str](), ""
    broken: list[BaseException] = []
    waited = 0.0

    def put(rel: str, body: bytes) -> None:
        nonlocal held
        try:
            crc = _crc(body, x.unit.verify)
            made = replace(f, rel=rel, size=len(body), crc32c=crc, version=None, sparse=False)
            x.meter.timed(x.dst, "w", made.type_key, len(body), x.dst.write, rel, body,
                          {**named_type(rel), **x.put}, made, x.unit.no_clobber, crc)
        except BaseException as exc:
            broken.append(exc)
        finally:
            with done:
                held -= len(body)
                writing.discard(rel)
                done.notify_all()

    t, c = time.perf_counter(), time.thread_time()
    pool = ThreadPoolExecutor(READERS)
    try:
        try:
            for name, size, got in shards.members(io.BufferedReader(src, 1 << 20), f):
                if size > MAP_MOST:
                    raise ValueError(f"{f.rel} holds {name}, over 1 GiB: each file of an "
                                     "archive is held whole while it is written")
                rel = f"{folder}/{name}" if folder else name
                waiting = time.perf_counter()
                with done:  # room for it, and a name twice in it written in turn
                    while not broken and (rel in writing or (held and held + size > IN_FLIGHT)):
                        done.wait()
                waited += time.perf_counter() - waiting
                if broken:
                    break
                body = got.read()
                parent = rel.rpartition("/")[0]
                if x.dst.caps.dirs and parent and parent not in folders:
                    x.meter.timed(x.dst, "m", "mkdir", 0, x.dst.mkdir, parent)
                    folders.add(parent)
                with done:
                    held += len(body)
                    writing.add(rel)
                names.add(rel)
                last = rel  # looked for when a later run finds this archive unchanged
                pool.submit(put, rel, body)
        except (PhaseError, GivenUp):
            raise
        except Exception as exc:  # in the archive: its failure, as a function's would be
            raise PhaseError("f", job.endpoint, maps.Function.classify(exc), exc) from exc
    finally:
        waiting = time.perf_counter()
        pool.shutdown(wait=True)
        waited += time.perf_counter() - waiting
    if broken:
        raise broken[0]
    x.meter.record(job.endpoint, "f", f.type_key, f.size,
                   max(time.perf_counter() - t - src.seconds - waited, 0.0),
                   max(time.thread_time() - c - src.cpu, 0.0))
    return OpResult(i, Outcome.DONE, attrs=(("result", f"{len(names)} files"),
                                            ("outputs", str(len(names))),
                                            *((("output", last),) if last else ())))


RESULT_MOST = 4096  # characters of a function's result kept for results.parquet
TAIL = 1 << 20  # a part's last line is read past its end this much at a time


def _lines(x: Ctx, f: FileMeta, start: int, end: int, most: int) -> bytes | None:
    """The lines of a line file that start in bytes [start, end): from the first after a line
    break at or after start - 1, to the line break at or after end - 1, or the file's end.
    None if the last runs on more than `most` bytes past end."""
    data, _ = _read(x, f, max(start - 1, 0), end)
    if start:
        first = data.find(b"\n")
        if first < 0:  # the line it is in began in an earlier part
            return b""
        data = data[first + 1:]
    at = end
    while data and not data.endswith(b"\n"):  # the last line goes on
        if at >= f.size:
            return data
        if at >= end + most:
            return None
        more, _ = _read(x, f, at, min(at + TAIL, f.size, end + most))
        cut = more.find(b"\n")
        if cut >= 0:
            return data + more[:cut + 1]
        data, at = data + more, at + len(more)
    return data


def _invoke(i: int, f: FileMeta, job: MapJob, x: Ctx) -> OpResult:
    """Give an object to a Lambda function, or to its handler here, as S3 Batch Operations
    would. A TemporaryFailure is tried again later; a PermanentFailure, or the function raising,
    fails the object."""
    fn = maps.lambda_for(cast(str, job.fn)) if job.remote else maps.Handler(job)
    src = cast(Any, x.src)  # S3: other stores are refused before the run
    try:
        code, text = x.meter.timed(fn, "w", f.type_key, f.size, fn.invoke, src.bucket,
                                   src.key(f.rel), dict(job.args), job.run)
    except PhaseError as err:  # a handler run here may ask, as a map's function may
        if isinstance(err.__cause__, maps.TryAgain):
            return OpResult(i, Outcome.RETRY, f"the function asked to try again: {err.__cause__}")
        raise
    if code == "Succeeded":
        return OpResult(i, Outcome.DONE, attrs=(("result", text[:RESULT_MOST]),))
    if code == "TemporaryFailure":
        return OpResult(i, Outcome.RETRY, f"TemporaryFailure: {text}"[:1000])
    return OpResult(i, Outcome.FAILED, f"{code}: {text}"[:1000])


def _piped(x: Ctx, f: FileMeta, start: int, end: int | None,
           write: Callable[[Pipe, dict[str, str]], T]) -> tuple[T, int | None]:
    """Read bytes [start, end) of f on a thread of their own, and write them as they arrive:
    write(body, attrs). As with _read, nothing is written from a read given up on; and a whole
    file is checked, as _file checks one, before its last bytes go. Returns what write did and
    the CRC32C of the bytes, if the unit keeps them."""
    size = (f.size if end is None else end) - start
    x.pace.pay(size)
    me, w = _watch(x, size)  # on the op's thread, which _results watches
    pipe, heard = Pipe(size, x.unit.verify), Future[dict[str, str]]()

    def read() -> None:
        pieces, attrs = cast(Pipes, x.src).read_chunks(f.rel, start, end, f.version)
        heard.set_result(attrs)
        got = 0
        try:
            for piece in pieces:
                got += len(piece)
                if got > size:
                    break
                pipe.put(piece)
        finally:
            close = getattr(pieces, "close", None)
            if close is not None:
                close()
        if got != size:
            raise PhaseError("r", x.src.endpoint, Classified(Kind.PRECONDITION),
                             ValueError(f"got {got:,} bytes or more, not {size:,}"))

    def pump() -> None:
        try:
            try:
                x.meter.timed(x.src, "r", f.type_key, size, read)
            finally:
                if not _take(x, me, w):  # taken by _results, or the op has moved on
                    raise GivenUp
            if end is None:
                _compare(f, pipe.crc, x)
                _unchanged(f, x)
        except BaseException as exc:
            if not heard.done():
                heard.set_exception(exc)
            pipe.end(exc)
        else:
            pipe.end()

    threading.Thread(target=pump, name="rayferry-read", daemon=True).start()
    try:
        return write(pipe, heard.result()), pipe.crc
    except BaseException as exc:
        if pipe.error is not None and pipe.error is not exc:  # the read failed first
            raise pipe.error from exc
        raise
    finally:
        pipe.stop()


def _compare(f: FileMeta, crc: int | None, x: Ctx) -> None:
    """Raise if a whole file that was read is not what the source says it holds."""
    if crc is not None and f.crc32c is not None and f.version and crc != f.crc32c:
        raise PhaseError("r", x.src.endpoint, Classified(Kind.TRANSIENT), ValueError(MISREAD))


def _unchanged(f: FileMeta, x: Ctx) -> None:
    """In a move, just before a copy goes in place: raise unless the source is still the
    version that was read. A unit given up for lost may still run, and write long after; by
    then a newer version may have been copied and its source deleted, and only that copy is
    left. A read pins the version, but only while it reads."""
    if not (x.unit.move and f.version):
        return
    now = x.meter.timed(x.src, "m", "head", 0, x.src.head, f.rel)
    if now is None or now.version != f.version:
        raise PhaseError("r", x.src.endpoint, Classified(
            Kind.NOT_FOUND if now is None else Kind.PRECONDITION), SourceChanged(f.rel))


def _pipes(op: Op, size: int, x: Ctx) -> bool:
    """As the packer assumed, unless this node lacks what one of the stores needs to."""
    return size >= PIPED_FROM and pipes(op, size, x.src.caps.pipe_from and x.dst.caps.pipe_to)


def _with_time(f: FileMeta, attrs: dict[str, str], x: Ctx) -> tuple[dict[str, str], FileMeta]:
    """keep_mtime: an object keeps its file's time in meta:mtime, or the time its source kept,
    in the form rclone writes on that store; and a disk gives a file the time its object kept."""
    if not x.keep:
        return attrs, f
    if x.dst.caps.dirs:
        ns = kept_ns(attrs)
        return attrs, f if ns is None else replace(f, mtime=ns / 1e9, mtime_ns=ns)
    ns = kept_ns(attrs)  # a time the source kept, in whatever form, goes in this store's form
    kept = f if ns is None else replace(f, mtime=ns / 1e9, mtime_ns=ns)
    return {**attrs, "meta:mtime": mtime_text(kept, getattr(x.dst, "mtime_rfc3339", False))}, f


def _file(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    tkey = f.type_key
    if _pipes(op, f.size, x):
        known = f.crc32c if x.unit.verify and f.version else None  # for the store to check
        _, crc = _piped(x, f, 0, None, lambda body, attrs: x.meter.timed(
            x.dst, "w", tkey, f.size, cast(Pipes, x.dst).write_from, f.rel, body,
            *_with_time(f, typed(f.rel, f.attrs, attrs, x.put, named=x.src.caps.dirs), x),
            x.unit.no_clobber, known))
        return OpResult(i, Outcome.DONE, crc32c=crc)
    # Nothing to read in an empty file, unless its attributes are still to come, as from S3.
    bare = f.size == 0 and f.version and (f.attrs or not (x.src.network and x.dst.network))
    data, attrs = (b"", {}) if bare else _read(x, f)
    crc = _crc(data, x.unit.verify)
    _compare(f, crc, x)
    _unchanged(f, x)
    x.meter.timed(x.dst, "w", tkey, len(data), x.dst.write, f.rel, data,
                  *_with_time(f, typed(f.rel, f.attrs, attrs, x.put, named=x.src.caps.dirs), x),
                  x.unit.no_clobber, crc)
    return OpResult(i, Outcome.DONE, crc32c=crc)


def _part(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    size = op.end - op.start
    if _pipes(op, size, x):
        etag, crc = _piped(x, f, op.start, op.end, lambda body, _: x.meter.timed(
            x.dst, "w", f.type_key, size, cast(Pipes, x.dst).part_from, f.rel, op.upload_id,
            op.part, op.start, body, None))
        return OpResult(i, Outcome.DONE, etag=etag, crc32c=crc)
    data, _ = _read(x, f, op.start, op.end)
    crc = _crc(data, x.unit.verify)
    etag = x.meter.timed(x.dst, "w", f.type_key, len(data), x.dst.mpu_part, f.rel,
                         op.upload_id, op.part, op.start, data, crc)
    return OpResult(i, Outcome.DONE, etag=etag, crc32c=crc)


def _inside(f: FileMeta, x: Ctx, how: Callable[..., None]) -> None:
    """Have the store copy or rename a file. Its "not found" may be of the destination's folder,
    or of a source it may not read: the source is gone only if looking for it says so."""
    try:
        x.meter.timed(x.dst, "c", f.type_key, f.size, how, x.src, f.rel, f, x.unit.no_clobber)
    except PhaseError as err:
        if err.classified.kind is Kind.NOT_FOUND and x.meter.timed(
                x.src, "m", "head", 0, x.src.head, f.rel) is not None:
            raise PhaseError("c", x.dst.endpoint, Classified(Kind.TRANSIENT), FileNotFoundError(
                f"the store did not find the source, which is there: {err}")) from err
        raise


def _copy(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    x.pace.pay(f.size)
    _inside(f, x, x.dst.copy)
    return OpResult(i, Outcome.DONE)


def _copy_part(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    x.pace.pay(op.end - op.start)
    etag = x.meter.timed(x.dst, "c", f.type_key, op.end - op.start, x.dst.copy_part, x.src,
                         f.rel, op.upload_id, op.part, op.start, op.end, f.version)
    return OpResult(i, Outcome.DONE, etag=etag)


def _rename(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    _inside(f, x, x.dst.rename_from)
    return OpResult(i, Outcome.DONE)


def _start(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    fresh = x.meter.timed(x.src, "m", "head", 0, x.src.head, f.rel)
    if fresh is None:
        return OpResult(i, Outcome.VANISHED)
    if fresh.size < LIMITS[-1]:  # it shrank, and is copied whole
        return OpResult(i, Outcome.DONE, meta=fresh)
    # Kept for the end too: Azure sets them as it commits the blocks.
    attrs = tuple(sorted(_with_time(fresh, typed(f.rel, fresh.attrs or f.attrs, x.put,
                                                 named=x.src.caps.dirs), x)[0].items()))
    upload = x.meter.timed(x.dst, "u", "start", 0, x.dst.mpu_start, f.rel, dict(attrs), fresh,
                           x.unit.verify)
    return OpResult(i, Outcome.DONE, etag=upload, meta=fresh, attrs=attrs)


def _finalize(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    _unchanged(f, x)
    x.meter.timed(x.dst, "u", "finalize", len(op.parts), x.dst.mpu_complete, f.rel, op.upload_id,
                  op.parts,
                  *_with_time(f, dict(op.attrs), x), op.crc32c, x.unit.no_clobber)
    return OpResult(i, Outcome.DONE)


def _abort(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    x.meter.timed(x.dst, "u", "abort", 0, x.dst.mpu_abort, f.rel, op.upload_id)
    return OpResult(i, Outcome.DONE)


def _stream_op(i: int, op: Op, f: FileMeta, x: Ctx) -> OpResult:
    return OpResult(i, Outcome.DONE, crc32c=_stream(f, x))


HANDLERS: dict[OpKind, Callable[[int, Op, FileMeta, Ctx], OpResult]] = {
    OpKind.FILE: _file, OpKind.PART: _part, OpKind.STREAM: _stream_op, OpKind.COPY: _copy,
    OpKind.COPY_PART: _copy_part, OpKind.RENAME: _rename, OpKind.START: _start,
    OpKind.FINALIZE: _finalize, OpKind.ABORT: _abort, OpKind.CHECK: _check,
    OpKind.HASH: _hash, OpKind.RESTORE: _restore, OpKind.MAP: _map,
}


def _delete(i: int, op: Op, x: Ctx) -> OpResult:
    """Delete a batch of files, each only as the version listed. A move's are its sources, once
    copied, looked for at the destination first if an earlier attempt left them (check). A
    mirror's are at the destination, and looked for at the source first. An undelete's are
    brought back at the source, as it listed them."""
    at, kept = x.dst if op.mirror else x.src, dict[str, str]()
    call = at.undelete if op.kind is OpKind.UNDELETE else at.delete
    if op.mirror:
        kept = _found(op, x)
    elif op.check:
        with ThreadPoolExecutor(16) as pool:
            heads = pool.map(lambda f: x.meter.timed(
                x.dst, "m", "head", 0, x.dst.head, f.rel), op.spent)
            kept = {f.rel: NO_COPY
                    for f, copy in zip(op.spent, heads, strict=True)
                    if copy is None or copy.size != f.size}
    doomed = {f.rel: f.version for f in op.spent if f.rel not in kept}
    started, attempt = time.monotonic(), 0
    while doomed:
        try:
            kept |= x.meter.timed(at, "d", batch_key(op), len(doomed), call, doomed,
                                  requests=len(doomed))
            break
        except PhaseError as err:  # partly done: try again with only what is left
            left, c = getattr(err.__cause__, "left", None), err.classified
            if left is not None and c.kind is Kind.THROTTLED and c.scope is not Scope.RUN:
                # Back to the dispatcher, which paces them once it has heard. Retried here,
                # 13 units held their keys for 18 s while S3's estimate fell from 3,500 keys a
                # second to 840, and 100,000 deletes took 171 s.
                x.meter.failed(err)
                kept |= getattr(err.__cause__, "kept", {}) | dict.fromkeys(left, AGAIN)
                break
            delay = None if left is None or c.scope is Scope.RUN else retry_delay(
                attempt, started, c)
            if delay is None:
                raise
            x.meter.failed(err)
            kept |= getattr(err.__cause__, "kept", {})
            doomed, attempt = left, attempt + 1
            time.sleep(delay)
    return OpResult(i, Outcome.DONE, kept=tuple(kept.items()))


def _found(op: Op, x: Ctx) -> dict[str, str]:
    """Of a mirror's deletes, those the source has now, or may: they stay. None goes if the
    source's root has gone, from where everything would look missing."""
    from rayferry.sync import lacking, still_there  # which uses this module

    rels = sorted(f.rel for f in op.spent)  # a batch may span pieces of the listing
    gone, _ = x.meter.timed(x.src, "m", "lookup", len(rels), lacking, x.src, rels, x.unit.fold)
    still_there(x.src, x.dst)
    lacks = set(gone)
    return {rel: STILL_THERE for rel in rels if rel not in lacks}


def _execute(i: int, op: Op, x: Ctx, bucket: TokenBucket) -> OpResult:
    bucket.take()
    if op.kind in BATCHED:
        return _delete(i, op, x)
    assert op.file is not None
    return HANDLERS[op.kind](i, op, op.file, x)


def _stream(f: FileMeta, x: Ctx) -> int | None:
    """Sequential ranges into a destination that has no multipart upload."""
    dst, meter = x.dst, x.meter
    writer = meter.timed(dst, "u", "open", 0, dst.open_write, f.rel,
                         *_with_time(f, typed(f.rel, f.attrs, x.put, named=x.src.caps.dirs), x))
    crc: int | None = 0 if x.unit.verify else None
    try:
        for off in range(0, f.size, STREAM_CHUNK):
            data, _ = _read(x, f, off, min(off + STREAM_CHUNK, f.size))
            if crc is not None:
                crc = google_crc32c.extend(crc, data)
            meter.timed(dst, "w", f.type_key, len(data), writer.write, data)
        _compare(f, crc, x)
        _unchanged(f, x)
        meter.timed(dst, "u", "commit", 0, writer.commit, x.unit.no_clobber)
    except BaseException:
        with contextlib.suppress(Exception):
            writer.abort()
        raise
    return crc


def _outcome(i: int, op: Op, err: PhaseError, stop: threading.Event, no_clobber: bool,
             ) -> OpResult:
    c, detail = err.classified, str(err)
    if c.scope is Scope.RUN:
        stop.set()
        return OpResult(i, Outcome.FATAL, detail)
    if c.kind is Kind.EXISTS:  # asked to replace it, the store refused
        return OpResult(i, Outcome.SKIPPED if no_clobber else Outcome.FAILED, detail)
    if c.kind is Kind.NOT_FOUND:
        if err.side == "r" or op.kind in (OpKind.COPY, OpKind.RENAME):
            return OpResult(i, Outcome.VANISHED, detail)  # the source
        # An upload that is gone is started again; else the folder to write to is missing.
        return OpResult(i, Outcome.CHANGED if op.upload_id else Outcome.RETRY, detail)
    if c.kind is Kind.PRECONDITION:
        return OpResult(i, Outcome.CHANGED, detail)
    if c.retryable:  # NODE: this node's credentials, which another may still have
        return OpResult(i, Outcome.DENIED if c.scope is Scope.NODE else Outcome.RETRY, detail)
    return OpResult(i, Outcome.FAILED, detail)


def _run_op(i: int, op: Op, x: Ctx, bucket: TokenBucket, stop: threading.Event) -> OpResult:
    started = time.monotonic()
    for attempt in range(ATTEMPTS):
        if stop.is_set():
            return OpResult(i, Outcome.RETRY, "run stopping")
        try:
            return _execute(i, op, x, bucket)
        except PhaseError as err:
            if not err.classified.retryable or err.classified.scope is Scope.RUN:
                return _outcome(i, op, err, stop, x.unit.no_clobber)
            x.meter.failed(err)
            delay = retry_delay(attempt, started, err.classified)
            if delay is None:
                return _outcome(i, op, err, stop, x.unit.no_clobber)
            time.sleep(delay)
        except RootLost as exc:  # this node may not see it: nothing more is done here
            stop.set()
            return OpResult(i, Outcome.RETRY, str(exc))
        except Exception as exc:  # a defect here must not fail the unit's other ops
            return OpResult(i, Outcome.FAILED, f"internal error: {exc!r}"[:1000])
    return OpResult(i, Outcome.RETRY, "attempts exhausted")


def _results(ops: Sequence[Op], x: Ctx, run: Callable[[int, Op], OpResult]) -> list[OpResult]:
    """Every op's result, from a pool of the unit's threads. A thread cannot be interrupted: one
    whose read takes too long is left behind, and the others go on. Only ops that never started
    are given back when none is left: one that still runs may yet write."""
    threads: dict[int, int] = {}  # by op

    def one(i: int, op: Op) -> OpResult:
        threads[i] = threading.get_ident()
        try:
            return run(i, op)
        finally:
            _ran(x, i)

    results: dict[int, OpResult] = {}
    pool = ThreadPoolExecutor(x.unit.threads)
    futures: dict[Future[OpResult], int] = {
        pool.submit(one, i, op): i for i, op in enumerate(ops)}
    behind: list[Future[OpResult]] = []  # reads given up, whose threads may still come back
    try:
        while futures:
            for future in wait(futures, timeout=LOOK).done:
                results[futures.pop(future)] = future.result()
            for future, i in list(futures.items()):
                me = threads.get(i, 0)
                w = x.due.get(me)
                if w is not None and w.deadline < time.monotonic() and _take(x, me, w):
                    del futures[future]
                    behind.append(future)
                    results[i] = OpResult(i, Outcome.RETRY, "gave up on a read that had taken "
                                          f"over {PATIENCE / 60:.0f} minutes, at under "
                                          f"{CRAWL:,} bytes/s")
            if sum(not f.done() for f in behind) >= x.unit.threads:
                for future, i in list(futures.items()):
                    if future.cancel():  # not if a thread came back just now and took it
                        del futures[future]
                        results[i] = OpResult(i, Outcome.LOST, "every thread of its unit was stuck")
    finally:  # cancelled, too, as the twin that comes second is: it stops between ops
        pool.shutdown(wait=all(f.done() for f in behind), cancel_futures=True)
    return [results[i] for i in range(len(ops))]


def _settle(b: Backend, ops: Sequence[Op], results: list[OpResult]) -> None:
    """Make what the unit did durable. If that fails, what it wrote is written again, the only
    way to be sure of it. Renames and deletes stand: there is nothing left to do again."""
    try:
        patiently(b, b.flush)
    except Exception as exc:
        log.warning("could not make changes under %s durable: %s", b.endpoint, exc)
        for i, r in enumerate(results):
            if r.outcome is Outcome.DONE and ops[i].kind in (
                    OpKind.FILE, OpKind.COPY, OpKind.STREAM, OpKind.FINALIZE):
                results[i] = OpResult(i, Outcome.RETRY, f"could not make it durable: {exc}"[:500])


def _peak_memory(reset: bool = False) -> int:
    """The most memory this process has held, in bytes: since the last reset on Linux, and
    since it started elsewhere."""
    try:
        if reset:
            with open("/proc/self/clear_refs", "w") as f:
                f.write("5")
            return 0
        with open("/proc/self/status") as f:
            return next(int(line.split()[1]) for line in f if line.startswith("VmHWM")) * 1024
    except (OSError, StopIteration):
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024


@ray.remote
def run_unit(unit: Unit, probe: Any) -> UnitResult:
    """Execute a unit. Resources, placement and system retries are set by the dispatcher.
    probe: its node's, told as the unit goes what it has finished; None tells nothing."""
    started = time.monotonic()
    _peak_memory(reset=True)
    confirm(unit.src, unit.dst)
    src, dst = open_backend(unit.src), open_backend(unit.dst)
    if any(op.mirror for op in unit.ops):  # else the node is dropped, as a listing's would be
        from rayferry.sync import still_there

        still_there(src, dst)
    meter, bucket, stop = Meter(), TokenBucket(unit.ops_rate, unit.threads), threading.Event()
    pace = Pace(unit.bytes_rate)
    ctx = Ctx(unit, src, dst, meter, pace, put=put_on_write(unit.dst),
              keep=getattr(dst, "keep_mtime", False),
              tell_ran=(lambda: probe.heard.remote({}, {}, unit.uid)) if (
                  probe is not None and tells_ran(unit.map)) else None)

    with _reporting(meter, probe):
        results = _results(unit.ops, ctx, lambda i, op: _run_op(i, op, ctx, bucket, stop))
    paced = pace.waited / unit.threads  # on average, as they waited side by side
    paced += pace.settle()
    _settle(dst, unit.ops, results)
    kinds = {op.kind for op in unit.ops}
    if kinds & {OpKind.RENAME, OpKind.DELETE}:
        _settle(src, (), [])
    if OpKind.RENAME not in kinds:  # within one filesystem, and cannot be done again
        confirm(unit.src, unit.dst)
    return UnitResult(
        uid=unit.uid, duration=time.monotonic() - started, results=results, stats=meter.stats,
        bytes_read=meter.read, bytes_written=meter.written, requests=meter.requests,
        throttles={k: time.monotonic() - t for k, t in meter.throttled.items()},
        transient=meter.transient, paced=paced, peak=_peak_memory(),
        fresh=meter.news()[0] if probe is not None else None,
    )
