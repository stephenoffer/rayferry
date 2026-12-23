"""The storage contract every backend implements, plus shared error classification."""

from __future__ import annotations

import base64
import calendar
import contextlib
import errno
import hashlib
import mimetypes
import os
import re
import socket
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Protocol

from rayferry.meta import Classified, FileMeta, Kind, Scope, Spec

Attrs = Mapping[str, str]
MiB = 1 << 20
PIECE = MiB  # what read_chunks hands on at a time
POOL = 256  # connections a worker process keeps open: one for each thread a unit can have. With
# 512, one machine copied 11 TB inside S3 more slowly, and 1.1 TB no faster.
GiB = 1 << 30
TiB = 1 << 40


CHANGED = "kept: it has changed since it was read"
UNVERSIONED = "kept: the store gives nothing to tell whether it has changed since it was read"
MISREAD = "what was read does not match the source's own CRC32C"
# Azure's clouds: public, US government, China, accounts in DNS zones, and Fabric OneLake
AZURE_HOST = re.compile(
    r".+\.(blob|dfs)\.(core\.(windows\.net|usgovcloudapi\.net|chinacloudapi\.cn)"
    r"|storage\.azure\.net|fabric\.microsoft\.com)")


class SourceChanged(Exception):
    """The source no longer matches the version the copy was pinned to."""


class ChecksumMismatch(Exception):
    """Bytes written do not match the CRC32C computed while reading."""


@dataclass(frozen=True, slots=True)
class Caps:
    multipart: bool
    min_part: int
    max_part: int
    max_parts: int
    max_object: int
    seekable: bool  # list_range: sorted keys with start-after semantics
    conditional: bool  # race-free "write only if absent"
    native_crc: bool  # the store verifies a CRC32C we send with the write
    key_limit: int  # bytes per key (object stores) or per path (POSIX)
    delete_batch: int
    copy_part: bool = False  # server-side ranged copy into a multipart part
    dirs: bool = False  # names are paths through real directories, where ".." means something
    always_crc: bool = False  # is sent that CRC32C with every write, --verify checksum or not
    checks: bool = True  # a write that comes with a CRC32C fails if something else arrived
    pool: int = POOL  # connections kept: a thread without one makes a new one for each request
    pipe_from: bool = False  # reads a file a piece at a time (read_chunks): see rayferry.pipe
    pipe_to: bool = False  # writes from a body as it arrives (write_from, part_from)
    restores: bool = False  # can make archived objects readable: restore()
    undeletes: bool = False  # can bring deleted objects back: deleted(), undelete()


class Writer(Protocol):
    def write(self, data: bytes) -> None: ...
    def commit(self, no_clobber: bool) -> None: ...
    def abort(self) -> None: ...


class Backend(Protocol):
    """One storage root. Paths are relative to it and use '/'."""

    spec: Spec
    caps: Caps
    endpoint: str  # key for rate limits and the cost model, e.g. "s3://bucket"
    prefix: str  # the root's path within the endpoint
    network: bool  # bytes cross the NIC (False for local disks)

    def stat_root(self) -> str:
        """'file', 'dir' or 'missing' for the root itself."""
        ...

    def peek(self) -> list[FileMeta]:
        """Some of the files under the root, for the price of one request: which ones, and
        whether from below it too, is up to the store."""
        ...

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        """Entries directly under rel_dir ('' for the root) and its subdirectories."""
        ...

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        """list_dir, but of a directory with far more than limit entries only some, or none,
        and what there is besides: each a `rest` to call this with."""
        ...

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        """Keys k with lo < k <= hi in sorted order, at most limit; True if more remain."""
        ...

    def head(self, rel: str) -> FileMeta | None:
        """Fresh metadata, including content headers and user metadata in attrs."""
        ...

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        """Bytes [start, end) (end None: to the end) and any content headers seen."""
        ...

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None: ...

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> Writer: ...

    def mkdir(self, rel_dir: str) -> None: ...

    def flush(self) -> None:
        """Make completed writes, renames and deletes durable (POSIX directory fsync), or
        raise, and have it still to do; no-op elsewhere."""
        ...

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str: ...

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str: ...

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None: ...

    def mpu_abort(self, rel: str, upload_id: str) -> None: ...

    def can_copy_from(self, src: Backend) -> bool: ...

    def copy(self, src: Backend, rel: str, meta: FileMeta, no_clobber: bool) -> None: ...

    def copy_part(
        self, src: Backend, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str: ...

    def rename_from(self, src: Backend, rel: str, meta: FileMeta, no_clobber: bool) -> None: ...

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        """Delete each path if it is still the version given (None: whatever it is now). Raise
        what is worth retrying, marked by partly() with the paths still to delete; return the
        paths that were kept, with why. Missing paths count as deleted."""
        ...

    def restore(self, rel: str, days: int, tier: str) -> str:
        """Ask for an archived object to be made readable, for days where the store keeps a
        copy for a time, at a tier: bulk, standard or expedited. Returns "", or RESTORING where
        that was asked for already. Only where caps.restores."""
        ...

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        """Pages of the deleted objects under rel_dir, in any depth, that undelete() can bring
        back: each with when it was deleted as its mtime, and as its version what undelete()
        needs. Only where caps.undeletes."""
        ...

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        """Bring back each path as deleted() listed it; as delete() does, raise what is worth
        retrying, marked by partly(), and return the paths not brought back, with why."""
        ...

    def classify(self, exc: BaseException) -> Classified: ...


class Body(Protocol):
    """Bytes for a write that arrive as they are read: exactly len(body) of them."""

    # None if no CRC32C is wanted; else that of the bytes, whole once they have all been read
    crc: int | None

    def __len__(self) -> int: ...

    def read(self, n: int | None = -1) -> bytes: ...


class Pipes(Protocol):
    """A backend whose caps say pipe_from reads a file a piece at a time; one whose caps say
    pipe_to writes from a Body. A copy between two such stores uses both directions of the
    network card at once (rayferry.pipe)."""

    def read_chunks(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[Iterator[bytes], dict[str, str]]:
        """read(), as it arrives: content headers at once, then the bytes, in pieces of up to
        PIECE. The pieces raise SourceChanged if the file changed while it was read."""
        ...

    def write_from(
        self, rel: str, body: Body, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        """write(), from a Body. Nothing lands unless every byte came, and, with crc or a
        CRC32C kept by the body, unless what landed matches it."""
        ...

    def part_from(
        self, rel: str, upload_id: str, number: int, offset: int, body: Body, crc: int | None,
    ) -> str:
        """mpu_part(), from a Body."""
        ...


def option(spec: Spec, name: str, default: str | None = None) -> str | None:
    return dict(spec.options).get(name, default)


HEADERS = ("content_type", "content_encoding", "cache_control", "content_disposition",
           "content_language")  # a store's attributes, and options that set them on every write


_RFC3339 = re.compile(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?"
                      r"(Z|[+-]\d\d:\d\d)")


def mtime_text(meta: FileMeta, rfc3339: bool = False) -> str:
    """A file's modification time as user metadata keeps it (meta:mtime), in the form rclone
    writes on that store: Unix seconds with nanoseconds on S3, and RFC 3339 with nanoseconds,
    in UTC, on Google Cloud Storage and Azure."""
    ns = int(meta.mtime * 1e9) if meta.mtime_ns is None else meta.mtime_ns
    seconds, fraction = divmod(ns, 10**9)
    if rfc3339:
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds)) + f".{fraction:09d}Z"
    return f"{seconds}.{fraction:09d}"


def kept_ns(attrs: Mapping[str, str] | Iterable[tuple[str, str]]) -> int | None:
    """The modification time an object keeps, in nanoseconds: meta:mtime in either of rclone's
    forms, else GCS's goog-reserved-file-mtime (Unix seconds). None without one, or with one
    that can't be read."""
    kept = dict(attrs)
    text = kept.get("meta:mtime", "").strip()
    if found := _RFC3339.fullmatch(text):
        year, month, day, hour, minute, second, fraction, zone = found.groups()
        at = calendar.timegm((int(year), int(month), int(day), int(hour), int(minute),
                              int(second)))
        if zone != "Z":
            at -= (1 if zone[0] == "+" else -1) * (int(zone[1:3]) * 3600 + int(zone[4:6]) * 60)
        return at * 10**9 + int(((fraction or "") + "0" * 9)[:9])
    seconds, _, fraction = (text or kept.get("meta:goog-reserved-file-mtime", "")).partition(".")
    if not seconds.isdigit() or (fraction and not fraction.isdigit()):
        return None
    return int(seconds) * 10**9 + int((fraction + "0" * 9)[:9])


def put_on_write(spec: Spec) -> dict[str, str]:
    """What --dst-opt sets on every object written, as attributes: cache_control=..., and
    meta.KEY=VALUE as user metadata (meta:KEY)."""
    return {k if k in HEADERS else f"meta:{k[5:]}": v for k, v in spec.options
            if k in HEADERS or k.startswith("meta.")}


def check_options(spec: Spec, known: frozenset[str], headers: bool = False) -> None:
    """Refuse options the store does not have: `ssse=aws:kms` must not copy unencrypted.
    (`symlinks` is the scan's, and set on every source.) headers: a store that keeps headers and
    metadata also takes HEADERS and meta.KEY, to set them on every write."""
    given = {k for k in dict(spec.options) if not (headers and (
        k in HEADERS or (k.startswith("meta.") and len(k) > 5)))}
    if unknown := sorted(given - known - {"symlinks"}):
        raise ValueError(f"{redact(spec.uri)} has no option {', '.join(unknown)}; it has "
                         f"{', '.join(sorted(known)) or 'none'}")


def flag(spec: Spec, name: str, default: bool = False) -> bool:
    """A true/false option; anything else is refused, not read as false."""
    value = (option(spec, name) or str(default)).lower()
    if value not in ("true", "false"):
        raise ValueError(f"option {name} must be true or false, not {value!r}")
    return value == "true"


def secret(spec: Spec, name: str) -> str | None:
    """Secrets are named by environment variable (`<name>_env`), never passed as values. A
    node without the variable must fail: going on would write without the key."""
    var = option(spec, f"{name}_env")
    if var and not os.environ.get(var):
        raise ValueError(f"environment variable {var} (option {name}_env) is not set on this node")
    return os.environ[var] if var else None


def split_uri(uri: str) -> tuple[str, str, str]:
    """(scheme, netloc, path) with no leading or trailing '/' on path; scheme '' is POSIX."""
    if "://" not in uri:
        return "", "", uri
    scheme, rest = uri.split("://", 1)
    netloc, _, path = rest.partition("/")
    return scheme.lower(), netloc, path.strip("/")


def redact(uri: str) -> str:
    """The address without what may be secret in it: a password, a web address's query, or a SAS
    token wherever it was put. For files and messages that other people may read."""
    chain = re.split(r"::(?=[\w.+-]*://)", uri)  # as in zip://a.csv::https://host/b.zip
    if len(chain) > 1:
        return "::".join(map(redact, chain))
    scheme, sep, rest = uri.partition("://")
    if not sep:
        return uri
    if scheme.lower() in ("http", "https") or re.search(r"\?.*\bsig=", rest):
        rest = rest.partition("?")[0]
    netloc, slash, path = rest.partition("/")
    user, at, host = netloc.rpartition("@")
    return f"{scheme}://{user.partition(':')[0]}{at}{host}{slash}{path}"


def hush(text: str) -> str:
    """An error's text without the passwords and queries of the addresses it quotes."""
    text = re.sub(r"(://[^/\s:]*):[^/\s]*@", r"\1@", text)
    return re.sub(r"(?i)(https?://[^\s?'\"]*)\?[^\s'\"]*", r"\1", text)


def join(prefix: str, rel: str) -> str:
    return f"{prefix}/{rel}" if prefix and rel else prefix or rel


_OURS = re.compile(  # 0.1 put the file's own name in front
    r"\.(?:.+\.)?rayferry-(?:(?:old-)?[0-9a-f]{12,16}\.tmp|(?:mark|probe)-[0-9a-f]{12})", re.DOTALL)


_TYPES = mimetypes.MimeTypes()  # Python's own table, not the machine's: the same on every node
_TYPES.add_type("image/webp", ".webp")  # rayferry convert writes it; Python 3.12 has none


def named_type(rel: str) -> dict[str, str]:
    """The Content-Type a file's name implies. Object stores serve a file as its type: uploaded
    from a disk, which keeps none, every file was binary/octet-stream. None for a compressed
    name (a.csv.gz): its bytes are gzip's, not a table's."""
    kind, encoding = _TYPES.guess_type(rel)
    return {"content_type": kind} if kind and not encoding else {}


def typed(rel: str, *attrs: Attrs | Iterable[tuple[str, str]], named: bool) -> dict[str, str]:
    """The attributes to write a file with: the source's, over the type its name implies if
    named. Named from a filesystem, which keeps no type; an object store's object keeps its own,
    or none, as when the store copies it."""
    out = named_type(rel) if named else {}
    for layer in attrs:
        out.update(dict(layer))
    return out


def ours(name: str) -> bool:
    """Whether a file's name is one that rayferry gives its markers and temporary files."""
    return _OURS.fullmatch(name) is not None


def unsafe(rel: str) -> bool:
    """Whether a name would not stay one path under its root in a real directory tree: object
    stores allow keys such as "a//b", "../x" and "/etc/x"."""
    return "\0" in rel or not {"", ".", ".."}.isdisjoint(rel.removesuffix("/").split("/"))


def shown(text: str) -> str:
    """text as UTF-8 can hold it. Linux allows names that are not, which Python keeps as
    surrogates: a byte such as 0xE9 becomes the four characters \\xe9."""
    try:
        return text.encode("utf-8", "surrogateescape").decode("utf-8", "backslashreplace")
    except UnicodeEncodeError:  # half of a pair, in a server's error message for example
        return text.encode("utf-8", "backslashreplace").decode()


def checked(rel: str) -> str:
    """rel, for joining to a directory; the scan has already reported the unsafe ones."""
    if unsafe(rel):
        raise ValueError(f"not a path under the root: {rel!r}")
    return rel


def b64crc(crc: int) -> str:
    return base64.b64encode(crc.to_bytes(4, "big")).decode()


def crc_from_b64(value: str | None) -> int | None:
    if not value:
        return None
    raw = base64.b64decode(value)
    return int.from_bytes(raw, "big") if len(raw) == 4 else None


_RUN_ERRNO = {errno.ENOSPC, errno.EDQUOT, errno.EROFS}
_TRANSIENT_ERRNO = {
    errno.EIO, errno.EAGAIN, errno.EINTR, errno.ETIMEDOUT, errno.ECONNRESET, errno.ECONNREFUSED,
    errno.ECONNABORTED, errno.EPIPE, errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN,
    errno.ESTALE, errno.EBUSY,
}


def classify_os(exc: BaseException) -> Classified:
    """Classification for exceptions every backend can see: OS, socket and our own."""
    if isinstance(exc, SourceChanged):
        return Classified(Kind.PRECONDITION)
    if isinstance(exc, ChecksumMismatch):
        return Classified(Kind.TRANSIENT)
    if isinstance(exc, FileExistsError):
        return Classified(Kind.EXISTS)
    if isinstance(exc, FileNotFoundError) or (  # smbprotocol's own error is not one
            isinstance(exc, OSError) and exc.errno == errno.ENOENT):
        return Classified(Kind.NOT_FOUND)
    if isinstance(exc, PermissionError):
        return Classified(Kind.PERMANENT)
    if isinstance(exc, (TimeoutError, socket.timeout, ConnectionError)):
        return Classified(Kind.TRANSIENT)
    if isinstance(exc, OSError) and exc.errno is not None:
        if exc.errno in _RUN_ERRNO:
            return Classified(Kind.PERMANENT, Scope.RUN)
        if exc.errno in _TRANSIENT_ERRNO:
            return Classified(Kind.TRANSIENT)
        return Classified(Kind.PERMANENT)
    return Classified(Kind.PERMANENT)


def confirm_version(src: Backend, rel: str, version: str | None) -> None:
    """After a copy that the store could not be held to one version for: if the source still
    is that version, it was throughout."""
    if version:
        now = src.head(rel)
        if now is None or now.version != version:
            raise SourceChanged(rel)


def aside(path: str) -> str:
    """Tag of the temporary name that a delete gives a file. It follows from the file's name, so
    that a retry finds what an earlier try left there."""
    name = path.rpartition("/")[2].encode("utf-8", "surrogateescape")
    return f"old-{hashlib.sha256(name).hexdigest()[:16]}"


def hidden(exc: Exception, taken: str) -> OSError:
    """A file taken aside could not go back: say where it is. Never "not found", which would
    count it as deleted."""
    code = getattr(exc, "errno", None)
    return OSError(errno.EIO if code in (None, errno.ENOENT) else code,
                   f"the file may now be named {taken.rpartition('/')[2]}: {exc}")


def delete_aside(rel: str, version: str, path: str, taken: str, look: Callable[[str], str | None],
                 rename: Callable[[str, str], object], remove: Callable[[str], object],
                 put_back: Callable[[str, str], bool]) -> None:
    """Delete a file if it is still this version, where no request can say so: take it out of
    reach first, then look at what was taken. A file put in its place in between is seen, and
    goes back; so does any file that an error leaves there, or a retry would find nothing at
    path and count it as deleted."""
    put_back(taken, path)  # from an earlier try that was cut short
    if look(path) != version:
        raise SourceChanged(rel)
    same = False
    try:
        with contextlib.suppress(FileNotFoundError):  # NFS can say this of one that worked
            rename(path, taken)
        with contextlib.suppress(FileNotFoundError):  # gone, or a link to nothing: not our file
            same = look(taken) == version
        if same:
            remove(taken)
            return
    except BaseException:
        put_back(taken, path)
        raise
    if not put_back(taken, path):
        look(path)  # not found: someone else deleted it
    raise SourceChanged(rel)


def partly(exc: BaseException, left: Mapping[str, str | None],
           kept: dict[str, str]) -> BaseException:
    """exc, from a delete that did part of its work: left is what it has still to delete, and
    kept what it kept so far. A retry sends only what is left. Sent whole again, a batch of
    1,000 keys with ten throttled counted all 1,000 against the store's limit once more, drew
    more throttles, and S3 deletes fell to a quarter of what it takes."""
    setattr(exc, "left", dict(left))  # noqa: B010
    setattr(exc, "kept", kept)  # noqa: B010
    return exc


def delete_each(b: Backend, old: Mapping[str, str | None],
                one: Callable[[str, str | None], object]) -> dict[str, str]:
    """Backend.delete for stores that delete one path per request."""
    kept: dict[str, str] = {}
    items = list(old.items())
    for i, (rel, version) in enumerate(items):
        try:
            one(rel, version)
        except Exception as exc:
            c = b.classify(exc)
            if c.retryable:
                raise partly(exc, dict(items[i:]), kept) from None
            if c.kind is Kind.PRECONDITION:
                kept[rel] = f"{CHANGED}{f': {exc}' if str(exc) != rel else ''}"[:300]
            elif c.kind is not Kind.NOT_FOUND:
                kept[rel] = f"{type(exc).__name__}: {exc}"[:300]
    return kept


def http_class(status: int, retry_after: float | None = None) -> Classified:
    """Classification by HTTP status, shared by the object-store backends."""
    if status in (429, 503):
        return Classified(Kind.THROTTLED, Scope.ENDPOINT, retry_after)
    if status == 404:
        return Classified(Kind.NOT_FOUND)
    if status == 412:
        return Classified(Kind.PRECONDITION)
    if status == 401:
        return Classified(Kind.TRANSIENT, Scope.NODE)
    if status == 507:  # the store is full, as ENOSPC says of a disk
        return Classified(Kind.PERMANENT, Scope.RUN)
    if status in (408, 409, 500, 502, 504) or status >= 500:
        return Classified(Kind.TRANSIENT)
    return Classified(Kind.PERMANENT)


def retry_after(headers: Mapping[str, str] | None) -> float | None:
    if not headers:
        return None
    for key, value in headers.items():
        if key.lower() == "retry-after":
            try:
                return float(value)
            except ValueError:
                pass
            try:
                return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
            except ValueError:
                return None
    return None
