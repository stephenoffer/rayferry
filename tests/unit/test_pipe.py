"""A file's read handed to its write as it arrives (rayferry.pipe), and what the worker and the
disk make of it. What must hold: a write never completes from a read that failed, was misread,
was given up on, or read a source that changed; and neither side waits forever on the other."""

from __future__ import annotations

import io
import math
import os
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import google_crc32c
import pytest

from rayferry import worker
from rayferry.backends.base import PIECE, ChecksumMismatch, SourceChanged
from rayferry.backends.posixfs import Posix
from rayferry.meta import Classified, FileMeta, Kind, Op, OpKind, Outcome, Spec
from rayferry.packer import PIPED_FROM
from rayferry.pipe import DEPTH, Abandoned, Pipe, WrongLength
from rayferry.worker import Ctx, Meter, Pace, PhaseError, TokenBucket

DATA = bytes(range(256)) * (PIPED_FROM // 256) + b"and a tail"  # just big enough to be piped


def reading(pipe: Pipe, n: int = -1) -> tuple[threading.Thread, list[object]]:
    """pipe.read(n) on a thread of its own: the thread, and what the read returned or raised."""
    got: list[object] = []

    def read() -> None:
        try:
            got.append(pipe.read(n))
        except Exception as exc:
            got.append(exc)

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    return thread, got


def test_the_bytes_come_out_as_they_went_in_whatever_the_reads_ask_for() -> None:
    data = bytes(range(256)) * 40
    pipe = Pipe(len(data), crc=True)
    for at in range(0, len(data), 3000):
        pipe.put(data[at:at + 3000])
    pipe.end()
    out = b"".join(pipe.read(n) for n in (1, 7, 2999, 4096, 10**9))
    assert out == data and pipe.read(5) == b"" and pipe.crc == google_crc32c.value(data)


def test_the_last_bytes_wait_for_the_read_to_end_well() -> None:
    """A store keeps an object once it has every byte: the write must not have them all while
    the read can still fail."""
    pipe = Pipe(10)
    pipe.put(b"0123456789")
    assert pipe.read(4) == b"0123"
    thread, got = reading(pipe)
    thread.join(0.3)
    assert thread.is_alive() and got == []
    pipe.end()
    thread.join(5)
    assert got == [b"456789"]


@pytest.mark.parametrize("failure", [OSError("connection reset"), None])  # None: it ends short
def test_a_read_that_fails_fails_its_write(failure: OSError | None) -> None:
    pipe = Pipe(10)
    pipe.put(b"0123456789" if failure else b"01234")
    thread, got = reading(pipe)
    pipe.end(failure)
    thread.join(5)
    assert isinstance(got[0], OSError if failure else WrongLength)


def test_more_bytes_than_promised_are_refused() -> None:
    with pytest.raises(WrongLength):
        Pipe(4).put(b"12345")


def test_a_write_that_stops_lets_its_read_go() -> None:
    """A write the store refused before taking the body must not leave the read waiting for
    room in a full pipe: it holds a connection and a thread."""
    pipe = Pipe(10 * (DEPTH + 1))
    for _ in range(DEPTH):
        pipe.put(b"x" * 10)
    released: list[type[BaseException]] = []

    def more() -> None:
        try:
            pipe.put(b"y" * 10)
        except Abandoned as exc:
            released.append(type(exc))

    thread = threading.Thread(target=more, daemon=True)
    thread.start()
    thread.join(0.3)
    assert thread.is_alive()
    pipe.stop()
    thread.join(5)
    assert released == [Abandoned]
    pipe.end()  # and the read's end does not wait either


# -- the worker ------------------------------------------------------------------------------


def pieces_of(data: bytes, n: int = 4, then: Callable[[int], None] = lambda i: None,
              ) -> Callable[[], Iterator[bytes]]:
    """A source's read_chunks pieces: data in n pieces, calling then(i) after the i-th."""
    step = -(-len(data) // n)

    def pieces() -> Iterator[bytes]:
        for i, at in enumerate(range(0, len(data), step)):
            yield data[at:at + step]
            then(i)

    return pieces


class Store(SimpleNamespace):
    """Both stores of a piped copy: the source reads in pieces, the destination keeps what it
    was sent only once its body has ended well, as S3 does."""

    def __init__(self, pieces: Callable[[], Iterator[bytes]], head: Any = None,
                 wraps: bool = True) -> None:
        super().__init__(endpoint="s3://s", network=True, landed=[], started=threading.Event(),
                         caps=SimpleNamespace(pipe_from=True, pipe_to=True, dirs=False), head=head)
        self.pieces, self.wraps = pieces, wraps

    def read_chunks(self, *_: Any) -> tuple[Iterator[bytes], dict[str, str]]:
        return self.pieces(), {"content_type": "text/csv"}

    def write_from(self, rel: str, body: Any, *_: Any) -> None:
        self.landed.append(self._take(body))

    def part_from(self, rel: str, upload_id: str, number: int, offset: int, body: Any,
                  crc: int | None) -> str:
        self.landed.append(self._take(body))
        return f"etag-{number}"

    def _take(self, body: Any) -> bytes:
        out = []
        try:
            while piece := body.read(65536):
                out.append(piece)
                self.started.set()
        except Exception as exc:
            if self.wraps:  # as botocore does what goes wrong while it sends
                raise ConnectionError("while sending") from exc
            raise
        return b"".join(out)

    def classify(self, exc: BaseException) -> Classified:
        return Classified(Kind.TRANSIENT)


def piping(store: Store, verify: bool = True, move: bool = False) -> Ctx:
    unit = SimpleNamespace(verify=verify, no_clobber=False, move=move, threads=1)
    return Ctx(cast(Any, unit), cast(Any, store), cast(Any, store), Meter(), Pace(math.inf))


F = FileMeta("f", len(DATA), version="v", type_key="text|")


def test_a_large_file_is_written_while_it_is_read() -> None:
    """The point of the pipe: the write has bytes before the read has them all."""
    overlapped: list[bool] = []

    def then(i: int) -> None:
        if i == 0:
            overlapped.append(store.started.wait(5))

    store = Store(pieces_of(DATA, then=then))
    x = piping(store)
    result = worker._file(0, Op(OpKind.FILE, F), F, x)
    assert overlapped == [True] and store.landed == [DATA]
    assert result.crc32c == google_crc32c.value(DATA)
    assert {k[:2] for k in x.meter.stats} == {("s3://s", "r"), ("s3://s", "w")}
    assert x.meter.read == x.meter.written == len(DATA)


def test_a_read_that_fails_part_way_lands_nothing_and_is_the_reads_fault() -> None:
    """botocore reports a body that failed as its own failure to send: what failed is the
    source, and it is the source's error that decides what happens to the file."""
    def then(i: int) -> None:
        if i == 1:
            raise OSError("connection reset by the source")

    store = Store(pieces_of(DATA, then=then))
    with pytest.raises(PhaseError) as err:
        worker._file(0, Op(OpKind.FILE, F), F, piping(store))
    assert err.value.side == "r" and "connection reset" in str(err.value)
    assert store.landed == []


def test_a_whole_file_that_was_misread_never_gets_its_last_bytes_written() -> None:
    f = FileMeta("f", len(DATA), version="v", crc32c=google_crc32c.value(DATA) ^ 1)
    store = Store(pieces_of(DATA))
    with pytest.raises(PhaseError, match="does not match") as err:
        worker._file(0, Op(OpKind.FILE, f), f, piping(store))
    assert err.value.side == "r" and store.landed == []


def test_a_move_writes_nothing_from_a_source_that_changed_while_it_was_read() -> None:
    store = Store(pieces_of(DATA), head=lambda rel: FileMeta(rel, len(DATA), version="v2"))
    with pytest.raises(PhaseError) as err:
        worker._file(0, Op(OpKind.FILE, F), F, piping(store, move=True))
    assert err.value.classified.kind is Kind.PRECONDITION and store.landed == []


def test_a_read_given_up_on_writes_nothing() -> None:
    """_results reports a read that crawls as one to retry, by taking its due time; by then the
    file may have been copied again, and changed."""
    x: list[Ctx] = []
    store = Store(pieces_of(DATA, then=lambda i: x[0].due.clear() if i == 2 else None))
    x.append(piping(store))
    with pytest.raises(worker.GivenUp):
        worker._file(0, Op(OpKind.FILE, F), F, x[0])
    assert store.landed == []


def test_a_read_left_by_a_failed_write_does_not_end_the_next_attempts_read() -> None:
    """A write that fails is tried again on its op's thread while its read may still run. That
    read, ending late, took the next attempt's due time, as _results takes a read's that
    crawls: the next attempt then wrote nothing, and its file failed as an internal error."""
    tries: list[int] = []
    second = threading.Event()

    def pieces() -> Iterator[bytes]:
        tries.append(len(tries))
        if len(tries) == 1:
            yield DATA[:10]
            second.wait(5)  # the first read ends once the second is under way
            return
        second.set()
        while sum(t.name == "rayferry-read" for t in threading.enumerate()) > 1:
            time.sleep(0.01)  # and before the second ends
        yield DATA

    store = Store(pieces)

    def write_from(rel: str, body: Any, *_: Any) -> None:
        if len(tries) == 1:
            body.read(10)
            raise ConnectionError("reset by the destination")
        store.landed.append(store._take(body))

    store.write_from = write_from
    r = worker._run_op(0, Op(OpKind.FILE, F), piping(store), TokenBucket(100.0, 1),
                       threading.Event())
    assert (r.outcome, r.detail, store.landed) == (Outcome.DONE, "", [DATA])


def test_a_write_that_fails_frees_its_read_and_is_the_writes_fault() -> None:
    closed = threading.Event()

    def pieces() -> Iterator[bytes]:
        try:
            for _ in range(10 * DEPTH):  # more than the pipe holds
                yield b"x" * (len(DATA) // (10 * DEPTH))
        finally:
            closed.set()

    store = Store(pieces)

    def refuse(rel: str, body: Any, *_: Any) -> None:
        body.read(10)
        raise PermissionError("denied")

    store.write_from = refuse
    with pytest.raises(PhaseError, match="denied") as err:
        worker._file(0, Op(OpKind.FILE, F), F, piping(store))
    assert err.value.side == "w" and closed.wait(5)


def test_a_part_is_piped_into_its_upload() -> None:
    store = Store(pieces_of(DATA))
    op = Op(OpKind.PART, F, start=0, end=len(DATA), part=3, upload_id="u")
    result = worker._part(0, op, F, piping(store))
    assert (result.etag, result.crc32c) == ("etag-3", google_crc32c.value(DATA))
    assert store.landed == [DATA]


# -- a disk at either end ----------------------------------------------------------------------


def filled(n: int, data: bytes, failure: BaseException | None = None) -> Pipe:
    """A pipe whose read is over: data in four pieces, then the end. It holds them all."""
    pipe, step = Pipe(n, crc=True), -(-len(data) // 4)
    for at in range(0, len(data), step):
        pipe.put(data[at:at + step])
    pipe.end(failure)
    return pipe


def test_a_disk_puts_in_place_a_body_that_ended_well_and_nothing_from_one_that_did_not(
        tmp_path: Path) -> None:
    disk, data = Posix(Spec(str(tmp_path))), b"a body" * 1000
    disk.write_from("f", filled(len(data), data), {}, FileMeta("f", len(data)), False, None)
    assert (tmp_path / "f").read_bytes() == data
    with pytest.raises(OSError, match="reset"):
        disk.write_from("g", filled(len(data), data, OSError("reset")), {},
                        FileMeta("g", len(data)), False, None)
    assert os.listdir(tmp_path) == ["f"]  # and no temp file is left


def test_a_disk_checks_what_landed_against_a_checksum_it_was_given(tmp_path: Path) -> None:
    disk, data = Posix(Spec(str(tmp_path))), b"a body" * 1000
    with pytest.raises(ChecksumMismatch):
        disk.write_from("g", filled(len(data), data), {}, FileMeta("g", len(data)), False,
                        google_crc32c.value(data) ^ 1)
    assert os.listdir(tmp_path) == []


def test_a_disk_writes_a_piped_part_where_it_belongs(tmp_path: Path) -> None:
    disk, data = Posix(Spec(str(tmp_path))), b"0123456789" * 1000
    f = FileMeta("f", 2 * len(data))
    upload = disk.mpu_start("f", {}, f, True)
    disk.part_from("f", upload, 2, len(data), filled(len(data), data[::-1]), None)
    disk.part_from("f", upload, 1, 0, filled(len(data), data), None)
    disk.mpu_complete("f", upload, [], {}, f, None, False)
    assert (tmp_path / "f").read_bytes() == data + data[::-1]


def test_a_disk_reads_in_pieces_and_notices_a_change_while_it_reads(tmp_path: Path) -> None:
    disk, data = Posix(Spec(str(tmp_path))), os.urandom(2 * PIECE + 5)
    (tmp_path / "f").write_bytes(data)
    version = cast(FileMeta, disk.head("f")).version
    pieces, attrs = disk.read_chunks("f", 0, None, version)
    got = list(pieces)
    assert b"".join(got) == data and max(map(len, got)) <= PIECE and attrs == {}
    pieces, _ = disk.read_chunks("f", 0, None, version)
    next(pieces)
    with open(tmp_path / "f", "ab") as more:
        more.write(b"more")
    with pytest.raises(SourceChanged):
        list(pieces)
    with pytest.raises(SourceChanged):
        disk.read_chunks("f", 0, None, version)


def test_a_pipe_goes_back_to_its_start_only_before_it_is_read() -> None:
    """For a request sent again before the store took any of its body; after, it is read again
    from the source, as a whole op."""
    pipe = filled(100, b"y" * 100)
    assert pipe.seek(0) == pipe.tell() == 0
    pipe.read(10)
    with pytest.raises(io.UnsupportedOperation):
        pipe.seek(0)
