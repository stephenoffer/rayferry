"""Any other fsspec protocol (HDFS, SFTP, SMB, HTTP, ...): whole-file and streamed writes only."""

from __future__ import annotations

import contextlib
import errno
import os
import posixpath
import re
import uuid
from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import Any

import fsspec

from rayferry.backends.base import (
    Attrs,
    Caps,
    SourceChanged,
    aside,
    checked,
    classify_os,
    delete_aside,
    delete_each,
    hidden,
    named_type,
    secret,
    split_uri,
)
from rayferry.meta import Classified, FileMeta, Kind, Spec, type_key

_NOT_FORWARDED = {"symlinks"}
_SYSTEM_HOSTS = "/etc/ssh/ssh_known_hosts"
_RENAMES = {"sftp", "ssh", "hdfs", "webhdfs", "smb"}  # whose mv is one step, not copy and delete
_SILENT = {"webhdfs"}  # whose mv does not say that the server refused
_KEEPS = {"hdfs", "webhdfs", "smb"}  # whose mv does not replace a file that has the name


def _mtime(info: dict[str, Any]) -> float:
    for key in ("mtime", "LastModified", "last_modified", "updated", "modified", "created"):
        value = info.get(key)
        if isinstance(value, datetime):
            return value.timestamp()
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
            except ValueError:
                continue
    return 0.0


def _version(info: dict[str, Any]) -> str | None:
    """All that stores of every kind say about a file. None if they do not know its size."""
    size = info.get("size")
    return None if size is None else f"{size}:{_mtime(info)}"


def _sftp(uri: str, options: dict[str, Any]) -> tuple[Any, str]:
    """An SFTP filesystem that knows its server. fsspec's own takes whatever key the server
    shows, and sends the password to it."""
    import paramiko
    from fsspec.implementations.sftp import SFTPFileSystem

    policies = {"reject": paramiko.RejectPolicy, "auto_add": paramiko.AutoAddPolicy}
    chosen, known = options.pop("host_key_policy", "reject"), options.pop("known_hosts", None)
    if chosen not in policies:
        raise ValueError(f"host_key_policy must be reject or auto_add, not {chosen!r}")

    class Sftp(SFTPFileSystem):
        def _connect(self) -> None:
            self.client = paramiko.SSHClient()
            if known is None and os.path.exists(_SYSTEM_HOSTS):
                self.client.load_system_host_keys(_SYSTEM_HOSTS)
            self.client.load_system_host_keys(known)  # None: the user's own
            self.client.set_missing_host_key_policy(policies[chosen]())
            try:
                self.client.connect(self.host, **self.ssh_kwargs)
            except paramiko.SSHException as exc:
                if isinstance(exc, paramiko.BadHostKeyException) or "known_hosts" in str(exc):
                    raise ValueError(
                        f"cannot tell that {self.host} is the right server: {exc}. Put its key in"
                        " ~/.ssh/known_hosts on every node, or name a file with known_hosts"
                    ) from exc
                raise
            self.ftp = self.client.open_sftp()

    kwargs = {**Sftp._get_kwargs_from_urls(uri), **options}
    return Sftp(skip_instance_cache=True, **kwargs), Sftp._strip_protocol(uri)


@contextlib.contextmanager
def _not_found() -> Iterator[None]:
    """smbprotocol has an error of its own for a missing file."""
    try:
        yield
    except OSError as exc:
        if exc.errno == errno.ENOENT and not isinstance(exc, FileNotFoundError):
            raise FileNotFoundError(errno.ENOENT, str(exc)) from exc
        raise


class _Writer:
    """Streams into a temp name, then moves it into place."""

    def __init__(self, backend: Fsspec, rel: str) -> None:
        self.backend, self.final, self.size = backend, backend.path(rel), 0
        self.tmp = backend.tmp(self.final)
        self.handle = backend.fs.open(self.tmp, "wb")

    def write(self, data: bytes) -> None:
        while data:
            n = self.handle.write(data)
            if n == 0:
                raise OSError(errno.EIO, "the store takes no more data, and does not say why")
            n = len(data) if n is None else n  # some do not say how much they took
            data, self.size = data[n:], self.size + n

    def commit(self, no_clobber: bool) -> None:
        self.handle.close()
        self.backend.place(self.tmp, self.final, self.size, no_clobber)

    def abort(self) -> None:
        with contextlib.suppress(Exception):
            self.handle.close()
        self.backend.discard(self.tmp)


class Fsspec:
    def __init__(self, spec: Spec) -> None:
        scheme, netloc, _ = split_uri(spec.uri)
        kwargs: dict[str, Any] = {}
        for key, value in spec.options:
            if key.endswith("_env"):  # secrets come from the worker's environment
                kwargs[key[:-4]] = secret(spec, key[:-4])
            elif key not in _NOT_FORWARDED:
                kwargs[key] = value
        self.spec = spec
        if re.search(r"::(sftp|ssh)://", spec.uri.lower()):  # fsspec's own, which trusts anyone
            raise ValueError("an SFTP server's key cannot be checked in a chained address")
        self.fs, root = (_sftp(spec.uri, kwargs) if scheme in ("sftp", "ssh")
                         else fsspec.core.url_to_fs(spec.uri, **kwargs))
        self.root = self.prefix = root.rstrip("/")
        self.endpoint = f"{scheme}://{netloc.rpartition('@')[2]}"
        self.network = True
        self.caps = Caps(
            multipart=False, min_part=1, max_part=1 << 62, max_parts=1, max_object=1 << 62,
            seekable=False, conditional=False, native_crc=False, key_limit=4095, delete_batch=1000,
            dirs=True, checks=False,
        )

    def path(self, rel: str) -> str:
        return f"{self.root}/{checked(rel)}" if rel else self.root

    def tmp(self, final: str, tag: str = "") -> str:
        return f"{posixpath.dirname(final)}/.rayferry-{tag or uuid.uuid4().hex[:12]}.tmp"

    def _there(self, path: str) -> bool:
        """fs.exists, which takes any error for a no."""
        try:
            self._info(path)
        except FileNotFoundError:
            return False
        return True

    def place(self, tmp: str, final: str, size: int, no_clobber: bool) -> None:
        """Give a finished file its final name, if the store says that all of it arrived."""
        got = self._info(tmp).get("size")
        if got is not None and got != size:
            raise OSError(errno.EIO, f"the store has {got} bytes of {size}")
        keeps, there = split_uri(self.spec.uri)[0] in _KEEPS, None
        if no_clobber or keeps:  # best effort: fsspec has no conditional write
            with contextlib.suppress(FileNotFoundError):
                there = self._info(final)
        if there is None:
            self._mv(tmp, final)
            return
        if there.get("type") == "directory":
            raise IsADirectoryError(errno.EISDIR, "a folder has this name", final)
        if no_clobber:
            raise FileExistsError(final)
        old = self.tmp(final)  # for a moment there is no file of this name
        self._mv(final, old)
        try:
            self._mv(tmp, final)
        except BaseException:
            self._put_back(old, final)
            raise
        self.discard(old)

    def discard(self, tmp: str) -> None:
        """Delete a temporary file, if it is there and the store lets us."""
        with contextlib.suppress(Exception):
            if self._there(tmp):
                self.fs.rm(tmp)

    def _mv(self, old: str, new: str) -> None:
        with _not_found():
            self.fs.mv(old, new)
        if split_uri(self.spec.uri)[0] in _SILENT and self._there(old):
            raise OSError(f"the store refused to rename {old} to {new}")

    def _meta(self, rel: str, info: dict[str, Any]) -> FileMeta:
        modified = _mtime(info)
        return FileMeta(rel=rel, size=int(info.get("size") or 0), mtime=modified,
                        changed=modified, version=_version(info),
                        type_key=type_key(rel, info.get("ContentType")),
                        special="" if info.get("type") == "file" else str(info.get("type")))

    def stat_root(self) -> str:
        if self.fs.isfile(self.root):
            return "file"
        return "dir" if self.fs.isdir(self.root) else "missing"

    def peek(self) -> list[FileMeta]:
        return self.list_dir("")[0]

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        path = self.path(rel_dir)
        self.fs.invalidate_cache(path)  # a sync deletes by what is there now
        try:
            with _not_found():
                entries = self.fs.ls(path, detail=True)
        except FileNotFoundError as exc:  # or a file in it went while SMB looked at each
            if self._there(path):
                raise OSError(errno.EAGAIN, f"{path} changed while it was listed") from exc
            return [], []
        files: list[FileMeta] = []
        dirs: list[str] = []
        for info in entries:
            rel = info["name"].rstrip("/")[len(self.root):].lstrip("/")
            if not rel or rel == rel_dir:
                continue
            if info.get("type") == "directory":
                dirs.append(rel)
            else:
                files.append(self._meta(rel, info))
        return files, dirs

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        files, dirs = self.list_dir(rel_dir)  # fsspec has no way to ask for less
        return files, dirs, []

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        raise NotImplementedError("fsspec listings are walked, not ranged")

    def head(self, rel: str) -> FileMeta | None:
        try:
            return self._meta(rel, self._info(self.path(rel)))
        except FileNotFoundError:
            return None

    def _info(self, path: str) -> dict[str, Any]:
        self.fs.invalidate_cache(posixpath.dirname(path))
        with _not_found():
            return self.fs.info(path)

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        data = self.fs.cat_file(self.path(rel), start=start or None, end=end)
        if end is not None and len(data) != end - start:
            raise SourceChanged(f"{rel}: expected {end - start} bytes, got {len(data)}")
        if version and _version(self._info(self.path(rel))) != version:
            raise SourceChanged(rel)  # fsspec cannot pin a read to a version: look afterwards
        return data, named_type(rel)

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        final = self.path(rel)
        tmp = self.tmp(final)
        try:
            self.fs.pipe_file(tmp, data)
            self.place(tmp, final, len(data), no_clobber)
        except BaseException:
            self.discard(tmp)
            raise

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> _Writer:
        return _Writer(self, rel)

    def mkdir(self, rel_dir: str) -> None:
        path = self.path(rel_dir)
        for left in range(path.count("/"), -1, -1):
            try:
                self.fs.makedirs(path, exist_ok=True)
                return
            except Exception as exc:  # another task may have made one of them in between
                if self.fs.isdir(path):
                    return
                if not left:  # SFTP servers do not say why
                    if any(self.fs.isfile(path[:i]) for i, c in enumerate(f"{path}/")
                           if c == "/" and i):
                        raise NotADirectoryError(errno.ENOTDIR, "a file has this name or one "
                                                 "above it", path) from exc
                    raise

    def flush(self) -> None:
        return None

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str:
        raise NotImplementedError

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str:
        raise NotImplementedError

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None:
        raise NotImplementedError

    def mpu_abort(self, rel: str, upload_id: str) -> None:
        raise NotImplementedError

    def can_copy_from(self, src: object) -> bool:
        return False

    def copy(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        raise NotImplementedError

    def copy_part(
        self, src: object, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str:
        raise NotImplementedError

    def rename_from(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        raise NotImplementedError

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        return delete_each(self, old, self._remove)

    def restore(self, rel: str, days: int, tier: str) -> str:
        raise NotImplementedError("this store keeps nothing archived out of reach")

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        raise NotImplementedError("this store keeps nothing deleted to bring back")

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        raise NotImplementedError("this store keeps nothing deleted to bring back")

    def _remove(self, rel: str, version: str | None) -> None:
        """Delete a file if it is still this version. Where a rename is one step, take it out
        of reach first and look at what was taken, as on POSIX; elsewhere only look first."""
        path = self.path(rel)
        if version is not None and split_uri(self.spec.uri)[0] in _RENAMES:
            delete_aside(rel, version, path, self.tmp(path, aside(path)),
                         lambda p: _version(self._info(p)), self._mv, self.fs.rm,
                         self._put_back)
            return
        if version is not None and _version(self._info(path)) != version:
            raise SourceChanged(rel)
        self.fs.rm(path)

    def _put_back(self, taken: str, path: str) -> bool:
        """Give a file that a delete took aside its name back. False if there is none."""
        try:
            if not self._there(taken):
                return False
            if self._there(path):  # another took its place: keep both
                raise SourceChanged(f"a version of it is now named {posixpath.basename(taken)}")
            self._mv(taken, path)
        except SourceChanged:
            raise
        except Exception as exc:
            raise hidden(exc, taken) from exc
        return True

    def classify(self, exc: BaseException) -> Classified:
        name = type(exc).__name__
        if not isinstance(exc, OSError) and ("Timeout" in name or "Connection" in name):
            return Classified(Kind.TRANSIENT)  # e.g. paramiko/SSH and HTTP client errors
        return classify_os(exc)
