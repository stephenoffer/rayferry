"""A copy's bytes handed from its read to its write as they arrive.

Read whole and only then written, a file kept its thread on one direction of the network card
at a time: in the simulated runs of tests/sim.py, eight nodes streaming took 61 s where their
cards allowed 33, and 37 s with reads piped into writes. One thread reads into the pipe; the
op's own thread writes from it, as a file-like body.
"""

from __future__ import annotations

import contextlib
import io
import queue
import threading

import google_crc32c

from rayferry.backends.base import PIECE

DEPTH = 8  # pieces that may wait for the write
HELD = (DEPTH + 2) * PIECE  # bytes an op holds at most: those, one being read, one written
_END = object()


class Abandoned(Exception):
    """The write stopped taking bytes: the read stops too."""


class WrongLength(Exception):
    """The read brought more or fewer bytes than the write was promised."""


class Pipe:
    """Exactly `size` bytes, put by one thread and read by another.

    The last of them go out only once the read has ended well, so a write never completes from
    a read that then fails: a version that changed under it, bytes that do not match the
    source's CRC32C, or a dropped connection. A read that fails fails the write.
    """

    def __init__(self, size: int, crc: bool = False) -> None:
        self.size = size
        self.crc: int | None = 0 if crc else None  # of the bytes put: kept only if asked for
        self.error: BaseException | None = None  # what the read ended with, if it failed
        self._q: queue.Queue[object] = queue.Queue(DEPTH)
        self._piece, self._at = b"", 0  # the piece being read out, and how far
        self._put = self._taken = 0
        self._done = False  # the read ended well, and every byte was read out
        self._stop = threading.Event()

    # -- the reading side ---------------------------------------------------------------------

    def put(self, data: bytes) -> None:
        if not data:
            return
        self._put += len(data)
        if self._put > self.size:
            raise WrongLength(f"more than the {self.size:,} bytes asked for")
        if self.crc is not None:
            self.crc = google_crc32c.extend(self.crc, data)
        self._offer(data)

    def end(self, exc: BaseException | None = None) -> None:
        """The read is over: well, or with exc. Never blocks once the write has stopped."""
        if exc is None and self._put != self.size:
            exc = WrongLength(f"got {self._put:,} bytes, not {self.size:,}")
        self.error = exc
        with contextlib.suppress(Abandoned):
            self._offer(_END if exc is None else exc)

    def _offer(self, item: object) -> None:
        while True:
            if self._stop.is_set():
                raise Abandoned
            try:
                self._q.put(item, timeout=0.2)
                return
            except queue.Full:
                continue

    # -- the writing side ---------------------------------------------------------------------

    def __len__(self) -> int:
        return self.size

    def tell(self) -> int:
        return self._taken

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        """Back to the start, before any of it has been read. A store's client sends a request
        again to the store's own region, which says so before it takes the body; without a
        region of its own, each new client's first write to a bucket went there twice."""
        if offset or whence != io.SEEK_SET or self._taken:
            raise io.UnsupportedOperation("a pipe goes back to its start only before it is read")
        return 0

    def read(self, n: int | None = -1) -> bytes:
        want = self.size - self._taken
        if n is not None and n >= 0:
            want = min(n, want)
        parts: list[bytes | memoryview] = []
        while want:
            if self._at == len(self._piece):
                self._piece, self._at = self._next(), 0
            k = min(want, len(self._piece) - self._at)
            parts.append(self._piece if k == len(self._piece) else  # a whole piece: no copy
                         memoryview(self._piece)[self._at:self._at + k])
            self._at, want = self._at + k, want - k
        data = parts[0] if len(parts) == 1 and isinstance(parts[0], bytes) else b"".join(parts)
        self._taken += len(data)
        if self._taken == self.size and not self._done:
            self._last()  # the last bytes go out only once the read has ended well
        return data

    def _next(self) -> bytes:
        item = self._q.get()
        if isinstance(item, BaseException):
            raise item
        if item is _END:  # put() and end() see to it that this cannot come early
            raise WrongLength(f"got {self._taken:,} bytes, not {self.size:,}")
        assert isinstance(item, bytes)
        return item

    def _last(self) -> None:
        item = self._q.get()
        if isinstance(item, BaseException):
            raise item
        if item is not _END:
            raise WrongLength(f"more than the {self.size:,} bytes asked for")
        self._done = True

    def stop(self) -> None:
        """The write is over, done or not: the read's next put raises Abandoned, within 0.2 s
        if it is waiting for room."""
        self._stop.set()
