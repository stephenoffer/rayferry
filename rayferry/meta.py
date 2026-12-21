"""Records shared by the driver, scan tasks and transfer tasks."""

from __future__ import annotations

import math
import mimetypes
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class Kind(StrEnum):
    """What went wrong, which decides whether retrying can help."""

    TRANSIENT = "transient"
    THROTTLED = "throttled"
    NOT_FOUND = "not_found"
    PRECONDITION = "precondition"
    EXISTS = "exists"
    PERMANENT = "permanent"


class Scope(StrEnum):
    """Who reacts to an error: the op, its node, its endpoint, or the whole run."""

    OP = "op"
    NODE = "node"
    ENDPOINT = "endpoint"
    RUN = "run"


@dataclass(frozen=True, slots=True)
class Classified:
    kind: Kind
    scope: Scope = Scope.OP
    retry_after: float | None = None

    @property
    def retryable(self) -> bool:
        """Worth trying again after a wait: a timeout, a 5xx or a throttle."""
        return self.kind in (Kind.TRANSIENT, Kind.THROTTLED)


class OpKind(StrEnum):
    FILE = "file"  # read a whole file, write it
    PART = "part"  # read a byte range, write one multipart part
    STREAM = "stream"  # sequential ranges into a destination without multipart
    COPY = "copy"  # server-side whole-object copy
    COPY_PART = "copy_part"  # server-side ranged copy into a multipart part
    RENAME = "rename"  # same-filesystem move
    START = "start"  # open a multipart upload
    FINALIZE = "finalize"  # complete a multipart upload
    ABORT = "abort"  # abandon a multipart upload
    DELETE = "delete"  # a batch of deletes: a move's copied sources, sync's extras, rayferry delete
    CHECK = "check"  # read a byte range at both ends, and compare their CRC32Cs: rayferry check
    HASH = "hash"  # read a byte range and digest it: rayferry hash
    RESTORE = "restore"  # ask for an archived object to be made readable: rayferry restore
    UNDELETE = "undelete"  # bring back a batch of deleted objects: rayferry undelete
    MAP = "map"  # a function on a whole file, or a Lambda function on an object: rayferry map


BATCHED = (OpKind.DELETE, OpKind.UNDELETE)  # ops on the many files of Op.spent at once


class Outcome(StrEnum):
    DONE = "done"
    SKIPPED = "skipped"  # destination already has it (no-clobber)
    VANISHED = "vanished"  # source deleted after the scan
    CHANGED = "changed"  # source changed mid-copy; re-plan the file
    RETRY = "retry"  # transient failure that outlived its retries
    FAILED = "failed"  # permanent for this file
    FATAL = "fatal"  # the whole run must stop
    LOST = "lost"  # its node went away or ran out of memory: not the file's fault
    DENIED = "denied"  # its node has no valid credentials just now, which other nodes may have


@dataclass(frozen=True, slots=True)
class Seen:
    """What the driver saw at a POSIX root, for a node to find there too: its marker file or,
    where it may not write one, a few of the entries: (name, type, size, mtime)."""

    mark: str = ""
    entries: tuple[tuple[str, int, int, int], ...] = ()


@dataclass(frozen=True, slots=True)
class Spec:
    """A storage root plus backend options; hashable so each process caches one client."""

    uri: str
    options: tuple[tuple[str, str], ...] = ()
    seen: Seen | None = None  # POSIX roots, once the driver has looked


@dataclass(frozen=True, slots=True)
class FileMeta:
    rel: str  # path relative to the root, '/'-separated
    size: int
    mtime: float = 0.0  # source modification time (POSIX mtime, object LastModified)
    mtime_ns: int | None = None  # the same to the nanosecond, where the store keeps it so
    changed: float = 0.0  # when this entry was last written (POSIX ctime, LastModified)
    version: str | None = None  # etag, generation, or "ino:mtime_ns:size" for POSIX
    type_key: str = "binary||"
    crc32c: int | None = None
    sparse: bool = False
    mode: int | None = None
    attrs: tuple[tuple[str, str], ...] = ()  # content headers and user metadata to carry
    link: bool = False  # a POSIX link to the file the rest describes
    special: str = ""  # non-empty: not copied, and why (fifo, archived, name-too-long, ...)


def past(prefix: str) -> str | None:
    """A key after every key that begins with prefix, and before every other key after them."""
    head = prefix.rstrip(chr(0x10FFFF))
    if not head:
        return None
    nxt = ord(head[-1]) + 1
    return head[:-1] + chr(0xE000 if 0xD800 <= nxt <= 0xDFFF else nxt)  # no surrogate halves


_TEXT = ("json", "xml", "csv", "yaml", "javascript", "x-sh", "toml", "sql")
_ARCHIVE = ("zip", "gzip", "x-tar", "x-bzip2", "x-7z-compressed", "zstd", "x-xz", "x-rar")
_COLUMNAR = (".parquet", ".orc", ".arrow", ".feather", ".avro", ".npy", ".npz", ".safetensors")
_ARCHIVED_CLASSES = {"glacier", "deep_archive", "archive_tier"}


def mime_class(name: str, content_type: str | None) -> str:
    """Coarse MIME class from the content type, falling back to the file extension."""
    lower = name.lower()
    if lower.endswith(_COLUMNAR):
        return "columnar"
    ctype = content_type or mimetypes.guess_type(lower)[0] or ""
    major, _, minor = ctype.partition("/")
    if major in ("image", "video", "audio"):
        return major
    if major == "text" or any(t in minor for t in _TEXT):
        return "text"
    if any(a in minor for a in _ARCHIVE) or lower.endswith((".gz", ".zst", ".tgz", ".bz2")):
        return "archive"
    return "binary"


def type_key(name: str, content_type: str | None, storage_class: str = "", enc: str = "") -> str:
    """The model's type feature: MIME class, storage class and encryption kind."""
    return f"{mime_class(name, content_type)}|{storage_class.lower()}|{enc.lower()}"


def is_archived(storage_class: str) -> bool:
    return storage_class.lower() in _ARCHIVED_CLASSES


@dataclass(slots=True)
class Op:
    kind: OpKind
    file: FileMeta | None = None
    start: int = 0
    end: int = 0
    part: int = 0
    upload_id: str | None = None
    parts: tuple[tuple[int, str, int, int | None], ...] = ()  # (number, etag, size, crc32c)
    crc32c: int | None = None  # whole-object CRC32C for FINALIZE
    attrs: tuple[tuple[str, str], ...] = ()
    spent: tuple[FileMeta, ...] = ()  # DELETE: the files, as they were listed
    check: bool = False  # DELETE: by an earlier attempt, so look at the copies first
    mirror: bool = False  # DELETE: at the destination, what the source lacks: look there first
    algos: tuple[str, ...] = ()  # HASH: the digests to make, crc32c or hashlib's names
    members: tuple[FileMeta, ...] = ()  # MAP of a group: the files of the output file names


@dataclass(slots=True)
class Unit:
    """One Ray task: ops run by `threads` threads in one worker process."""

    uid: int
    queue: int
    ops: list[Op]
    threads: int
    src: Spec
    dst: Spec
    verify: bool
    no_clobber: bool
    ops_rate: float  # op starts per second for this unit; inf means unlimited
    predicted: float  # seconds
    num_cpus: float = 0.0
    memory: int = 0
    node: str = ""
    bytes_rate: float = math.inf  # bytes per second it may write, for --max-gbps
    move: bool = False  # a copy goes in place only while its source is the version it read
    fold: bool = False  # names that differ only in case are one file (a mirror's lookups)
    restore: tuple[int, str] = (0, "")  # rayferry restore: days readable, and how fast
    map: MapJob | None = None  # rayferry map: what each file is given to


class TryAgain(Exception):
    """Raise it from a map's function to have the file tried again later: three tries in all."""


@dataclass(frozen=True, slots=True)
class MapJob:
    """What rayferry map gives each file to, and where what it returns goes."""

    fn: Any  # "module:function", a Ray reference to a callable, or a Lambda function's ARN
    endpoint: str  # where the model learns its cost: fn://module.function or lambda://name
    args: tuple[tuple[str, str], ...] = ()  # keyword arguments, or a Lambda's userArguments
    suffix: str = ""  # added to each output's name
    swap: str = ""  # in place of its extension ("ext") or compression extension ("codec")
    writes: bool = False  # bytes it returns are written to the destination
    run: str = ""  # this run's id: the job id a Lambda function is given
    split: int = 0  # rayferry convert: line files over so many bytes go in parts of it
    gather: str = ""  # rayferry pack or compact: files are grouped so, each group one output
    target: int = 0  # and an output ends once it holds so many bytes
    name: str = ""  # its name, before -NNNNN
    unpacks: bool = False  # rayferry unpack: the function returns (name, bytes) for each file
    overwrite: str = "if-different"  # of a group's output: newer than its files is done
    handler: bool = False  # fn is a Lambda function's handler, run here with Lambda's event

    @property
    def remote(self) -> bool:
        return isinstance(self.fn, str) and self.fn.startswith("arn:") and ":lambda:" in self.fn

    @property
    def invoked(self) -> bool:
        """Each S3 object is given as S3 Batch Operations gives it: to a Lambda function, or to
        its handler run here."""
        return self.remote or self.handler


@dataclass(slots=True)
class Stats:
    """Sufficient statistics for fitting time = a + s/b and cpu = c0 + c1*s."""

    n: float = 0.0
    s: float = 0.0
    t: float = 0.0
    ss: float = 0.0
    st: float = 0.0
    c: float = 0.0
    sc: float = 0.0

    def add(self, size: float, seconds: float, cpu: float) -> None:
        self.n += 1
        self.s += size
        self.t += seconds
        self.ss += size * size
        self.st += size * seconds
        self.c += cpu
        self.sc += size * cpu

    def merge(self, other: Stats, weight: float = 1.0) -> None:
        self.n += other.n * weight
        self.s += other.s * weight
        self.t += other.t * weight
        self.ss += other.ss * weight
        self.st += other.st * weight
        self.c += other.c * weight
        self.sc += other.sc * weight

    def scale(self, factor: float) -> None:
        self.merge(self, factor - 1.0)


# (endpoint, side, type key). Sides: r, w and c (copy) move bytes, under the file's type; m
# looks (head, lookup), u changes metadata (start, finalize, abort, open, commit), d deletes.
# Their type keys name the request; finalize's size is its parts, a lookup's or delete's keys.
StatKey = tuple[str, str, str]
WRITES = ("w", "c", "u", "d")  # sides in the store's class of requests that change it
STILL_THERE = "the source has it, or may"  # a mirror's delete, not done: not a failure
# An earlier attempt's delete, not done: the version it copied is no longer at the destination.
# Not a failure either: a run that lists that version still at the source copies it again.
NO_COPY = "kept: its copy is not at the destination"
# A delete the store throttled: not done, and handed back to be sent again at the pace the
# dispatcher sets once it has heard. Recorded as a failure only if it never got through.
AGAIN = "throttled by the store: not deleted yet"
RESTORING = "already being restored"  # an archived object someone had asked for already


@dataclass(slots=True)
class OpResult:
    index: int
    outcome: Outcome
    detail: str = ""
    etag: str | None = None  # PART/COPY_PART etag, START upload id
    crc32c: int | None = None
    meta: FileMeta | None = None  # START: fresh source metadata
    attrs: tuple[tuple[str, str], ...] = ()
    kept: tuple[tuple[str, str], ...] = ()  # DELETE: (path, why it is still there)


@dataclass(slots=True)
class UnitResult:
    uid: int
    duration: float
    results: list[OpResult]
    stats: dict[StatKey, Stats] = field(default_factory=dict)
    bytes_read: int = 0
    bytes_written: int = 0
    requests: dict[tuple[str, str], int] = field(default_factory=dict)  # failed ones too
    # seconds before the unit's end that each endpoint and side last throttled it
    throttles: dict[tuple[str, str], float] = field(default_factory=dict)
    transient: int = 0  # requests that failed but not for good, throttles aside
    paced: float = 0.0  # seconds of the duration spent waiting for that rate
    peak: int = 0  # the most memory its process held, in bytes


def mark(what: str) -> None:
    """Experiment only: seconds since this process started, at a step of a run's start."""
    import os
    import sys
    import time

    if os.environ.get("RAYFERRY_MARKS"):
        import psutil

        print(f"rayferry-mark {time.time() - psutil.Process().create_time():.3f} {what}",
              file=sys.stderr, flush=True)
