"""POSIX filesystems: local disks, NFS, Lustre, GPFS and SMB mounts."""

from __future__ import annotations

import contextlib
import ctypes
import errno
import os
import stat
import sys
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from itertools import chain, islice, pairwise

import google_crc32c
import psutil

from rayferry.backends.base import (
    PIECE,
    Attrs,
    Body,
    Caps,
    ChecksumMismatch,
    SourceChanged,
    Writer,
    aside,
    check_options,
    checked,
    classify_os,
    delete_aside,
    delete_each,
    flag,
    hidden,
    join,
    option,
    split_uri,
)
from rayferry.meta import Classified, FileMeta, Spec, type_key

NETWORK_FS = {
    "nfs", "nfs4", "lustre", "gpfs", "cifs", "smb3", "smbfs", "ceph", "glusterfs", "beegfs",
    "9p", "afpfs", "webdav", "davfs", "fuse.s3fs", "fuse.gcsfuse", "fuse.goofys",
    "fuse.mountpoint-s3", "fuse.juicefs", "fuse.sshfs", "fuse.rclone", "fuse.blobfuse",
    "fuse.blobfuse2", "fuse.glusterfs", "fuse.ceph", "fuse.ceph-fuse", "wekafs", "panfs",
}
_BLOCK = 1 << 16
_ZEROS = bytes(_BLOCK)
_CHUNK = 64 << 20
SAMPLED = 64  # of so many names in a huge directory, one is kept to split it by
RANGES = 64  # into at most so many parts: the task for each reads all of its names
_NO_KERNEL_COPY = {errno.EXDEV, errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.EBADF}
_NO_LINK = {errno.EPERM, errno.EOPNOTSUPP, errno.ENOTSUP, errno.EXDEV, errno.EMLINK}


_LIBC = ctypes.CDLL(None, use_errno=True) if sys.platform.startswith("linux") else None
if _LIBC is not None and hasattr(_LIBC, "sync_file_range"):
    _LIBC.sync_file_range.argtypes = (ctypes.c_int, ctypes.c_int64, ctypes.c_int64, ctypes.c_uint)
else:
    _LIBC = None
_RANGE = 1 | 2 | 4  # SYNC_FILE_RANGE_WAIT_BEFORE | _WRITE | _WAIT_AFTER


def _sync_part(fd: int, offset: int, length: int, network: bool) -> None:
    """Send one part's bytes to the disk and wait for them, before it counts as done. fsync would
    also wait for every other part that threads are writing into the same file: each waited for
    all the others, and a run's network sat idle for seconds at a time. sync_file_range writes
    neither the file's metadata nor the drive's cache, so a power loss or a kernel crash can
    still lose such a part: the whole file is fsynced before it gets its name, and a later run
    starts an unfinished one over (Plan._usable). Network filesystems, and systems without
    sync_file_range, get fsync."""
    if _LIBC is None or network:
        os.fsync(fd)
        return
    if _LIBC.sync_file_range(fd, offset, length, _RANGE) != 0:
        err = ctypes.get_errno()
        if err not in (errno.ENOSYS, errno.EINVAL, errno.ESPIPE, errno.EOPNOTSUPP):
            raise OSError(err, os.strerror(err))
        os.fsync(fd)


def _umask() -> int:
    mask = os.umask(0)
    os.umask(mask)
    return mask


_FILE_MODE = 0o666 & ~_umask()


def fstype(path: str) -> str:
    """Filesystem type of the mount holding path ('' if unknown)."""
    path = os.path.realpath(path)
    best, kind = "", ""
    for part in psutil.disk_partitions(all=True):
        mount = part.mountpoint.rstrip("/") or "/"
        inside = path == mount or path.startswith(mount.rstrip("/") + "/")
        if inside and len(mount) > len(best):
            best, kind = mount, part.fstype.lower()
    return kind


def _version(st: os.stat_result) -> str:
    return f"{st.st_ino}:{st.st_mtime_ns}:{st.st_size}"


def _version_at(path: str) -> str | None:
    """The version of what a name holds now: None if nothing."""
    try:
        return _version(os.stat(path))
    except FileNotFoundError:
        return None


def _there(path: str) -> bool:
    """os.path.lexists, which takes any error for a no."""
    try:
        os.lstat(path)
    except FileNotFoundError:
        return False
    return True


def _write_all(fd: int, data: bytes | memoryview, offset: int) -> None:
    view = memoryview(data)
    while view:
        n = os.pwrite(fd, view, offset)
        if not n:
            raise OSError(errno.EIO, "the filesystem takes no more data, and does not say why")
        view, offset = view[n:], offset + n


def _write_holes(fd: int, data: bytes, offset: int) -> None:
    """Write data but leave all-zero 64 KiB blocks as holes (the file is pre-sized)."""
    view = memoryview(data)
    for i in range(0, len(data), _BLOCK):
        j = min(i + _BLOCK, len(data))
        if not data.startswith(_ZEROS if j - i == _BLOCK else _ZEROS[:j - i], i):
            _write_all(fd, view[i:j], offset + i)


def _pread(fd: int, start: int, n: int) -> bytes:
    chunks: list[bytes] = []
    while n > 0:
        chunk = os.pread(fd, n, start)
        if not chunk:
            raise SourceChanged("file shrank while reading")
        chunks.append(chunk)
        start, n = start + len(chunk), n - len(chunk)
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


def _crc_of(fd: int, start: int, end: int) -> int:
    crc = 0
    for off in range(start, end, _CHUNK):
        crc = google_crc32c.extend(crc, _pread(fd, off, min(_CHUNK, end - off)))
    return crc


def _extents(fd: int, start: int, end: int) -> Iterator[tuple[int, int]]:
    """The parts of [start, end) that hold data, leaving out holes where the filesystem
    reports them; without SEEK_DATA support, all of it."""
    seek_data, seek_hole = getattr(os, "SEEK_DATA", None), getattr(os, "SEEK_HOLE", None)
    pos = start
    while pos < end:
        if seek_data is None or seek_hole is None:
            yield pos, end
            return
        try:
            data = os.lseek(fd, pos, seek_data)
            hole = os.lseek(fd, data, seek_hole)
        except OSError as exc:
            if exc.errno != errno.ENXIO:  # e.g. EINVAL: this filesystem cannot say
                yield pos, end
                return
            if os.fstat(fd).st_size < end:
                raise SourceChanged("file shrank while copying") from exc
            return  # only a hole is left
        if data >= end:
            return
        yield data, min(hole, end)
        pos = hole


def _kernel_copy(src_fd: int, dst_fd: int, start: int, end: int, out: int) -> None:
    """Copy the data in [start, end) of src_fd to offset out of dst_fd, in the kernel when
    possible. Holes are skipped; callers size the destination first, so they stay holes."""
    for lo, hi in _extents(src_fd, start, end):
        _copy_range(src_fd, dst_fd, lo, hi, out + lo - start)


def _copy_range(src_fd: int, dst_fd: int, start: int, end: int, out: int) -> None:
    pos = start
    copy_file_range = getattr(os, "copy_file_range", None)  # Linux only
    if copy_file_range is not None:
        try:
            while pos < end:
                n = copy_file_range(src_fd, dst_fd, end - pos, pos, out + pos - start)
                if n == 0:
                    raise SourceChanged("file shrank while copying")
                pos += n
            return
        except OSError as exc:
            if exc.errno not in _NO_KERNEL_COPY:
                raise
    while pos < end:
        data = _pread(src_fd, pos, min(_CHUNK, end - pos))
        _write_all(dst_fd, data, out + pos - start)
        pos += len(data)


def _ranges(names: list[str], limit: int) -> list[tuple[str, ...]]:
    """Ranges (after, up to) that share a directory out evenly, from one in SAMPLED of its
    names; "" is no bound."""
    names.sort()
    n = min(SAMPLED * len(names) // limit + 1, RANGES)
    cuts = dict.fromkeys(names[len(names) * i // n] for i in range(1, n))
    return list(pairwise(["", *cuts, ""]))


class Posix:
    def __init__(self, spec: Spec) -> None:
        check_options(spec, frozenset({"fsync", "keep_mtime"}))
        scheme, netloc, path = split_uri(spec.uri)
        self.spec = spec
        # fsync=false: no waiting for the disk, as JuiceFS and the page cache do. A power loss or
        # a kernel crash can then leave a file of the right size without its bytes, which a
        # rerun takes for done: after one, run again with --overwrite always.
        self.durable = flag(spec, "fsync", default=True)
        # keep_mtime: a file from an object store gets the time the object keeps in meta:mtime
        self.keep_mtime = flag(spec, "keep_mtime")
        self.root = os.path.abspath(path if scheme == "" else "/" + join(netloc, path))
        self.endpoint, self.prefix = f"file://{self.root}", self.root
        self.symlinks = option(spec, "symlinks", "follow")
        self.network = fstype(self.root) in NETWORK_FS
        self.caps = Caps(
            multipart=True, min_part=1, max_part=1 << 62, max_parts=1 << 31, max_object=1 << 62,
            seekable=False, conditional=True, native_crc=False, key_limit=4095,
            delete_batch=1000, copy_part=True, dirs=True, pipe_from=True, pipe_to=True,
        )
        self._dirs: set[str] = set()

    def path(self, rel: str) -> str:
        return os.path.join(self.root, checked(rel)) if rel else self.root

    def _meta(self, rel: str, st: os.stat_result, link: bool) -> FileMeta:
        special = ""
        if not stat.S_ISREG(st.st_mode):
            special = "fifo" if stat.S_ISFIFO(st.st_mode) else (
                "socket" if stat.S_ISSOCK(st.st_mode) else "device")
        blocks = getattr(st, "st_blocks", None)
        return FileMeta(
            rel=rel, size=st.st_size, mtime=st.st_mtime, mtime_ns=st.st_mtime_ns,
            changed=st.st_ctime, version=_version(st), type_key=type_key(rel, None),
            sparse=blocks is not None and blocks * 512 + _BLOCK < st.st_size,
            mode=stat.S_IMODE(st.st_mode), link=link, special=special,
        )

    def stat_root(self) -> str:
        if os.path.isfile(self.root):
            return "file"
        return "dir" if os.path.isdir(self.root) else "missing"

    def peek(self) -> list[FileMeta]:
        with os.scandir(self.root) as entries:
            next(entries, None)  # that it can be listed is all anyone asks of a directory
        return []

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        return self.list_some(rel_dir, (), 1 << 62)[:2]

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        """Reading names is fast, looking at each file is not: a huge directory is split by
        name, into ranges that mean the same to every task that reads the names again."""
        files: list[FileMeta] = []
        dirs: list[str] = []
        try:
            entries = os.scandir(self.path(rel_dir))
        except (FileNotFoundError, NotADirectoryError):
            return files, dirs, []
        except PermissionError:  # report the directory rather than fail the listing
            return [FileMeta(f"{rel_dir or '.'}/", 0, special="permission-denied")], dirs, []
        with entries:
            some: Iterable[os.DirEntry[str]] = entries
            if rest:
                lo, hi = rest
                some = (e for e in entries if lo < e.name and (not hi or e.name <= hi))
            elif limit < 1 << 62:
                some = list(islice(entries, limit + 1))
                if len(some) > limit:
                    return files, dirs, _ranges(
                        [e.name for e in islice(chain(some, entries), 0, None, SAMPLED)], limit)
            for entry in some:
                rel = join(rel_dir, entry.name)
                try:
                    if entry.is_symlink():
                        if self.symlinks == "skip":
                            files.append(FileMeta(rel, 0, special="symlink"))
                            continue
                        if entry.is_dir():  # never follow directory links: no cycles
                            files.append(FileMeta(rel, 0, special="dir-symlink"))
                            continue
                    elif entry.is_dir(follow_symlinks=False):
                        dirs.append(rel)
                        continue
                    files.append(self._meta(rel, entry.stat(), entry.is_symlink()))
                except FileNotFoundError:
                    files.append(FileMeta(rel, 0, special="broken-symlink"))
                except PermissionError:
                    files.append(FileMeta(rel, 0, special="permission-denied"))
        return files, dirs, []

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        raise NotImplementedError("POSIX listings are walked, not ranged")

    def head(self, rel: str) -> FileMeta | None:
        try:
            link = os.path.islink(self.path(rel))
            if link and self.symlinks == "skip":
                return FileMeta(rel, 0, special="symlink")
            return self._meta(rel, os.stat(self.path(rel)), link)
        except (FileNotFoundError, NotADirectoryError):  # or a file is in its folder's place
            return None

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        fd = os.open(self.path(rel), os.O_RDONLY)
        try:
            before = os.fstat(fd)
            if version and _version(before) != version:
                raise SourceChanged(rel)
            stop = before.st_size if end is None else end
            data = _pread(fd, start, stop - start)
            if _version(os.fstat(fd)) != _version(before):
                raise SourceChanged(rel)
            return data, {}
        finally:
            os.close(fd)

    def read_chunks(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[Iterator[bytes], dict[str, str]]:
        st = os.stat(self.path(rel))  # a file that is missing or has changed says so now
        if version and _version(st) != version:
            raise SourceChanged(rel)
        return self._pieces(rel, start, st.st_size if end is None else end, _version(st)), {}

    def _pieces(self, rel: str, start: int, stop: int, version: str) -> Iterator[bytes]:
        fd = os.open(self.path(rel), os.O_RDONLY)  # only once read: one never read leaks none
        try:
            if _version(os.fstat(fd)) != version:
                raise SourceChanged(rel)
            for off in range(start, stop, PIECE):
                yield _pread(fd, off, min(PIECE, stop - off))
            if _version(os.fstat(fd)) != version:
                raise SourceChanged(rel)
        finally:
            os.close(fd)

    def _tmp(self, final: str, tag: str) -> str:
        """A name beside final, not made from its name, which may be as long as names can be."""
        return os.path.join(os.path.dirname(final), f".rayferry-{tag}.tmp")

    def _publish(self, path: str, final: str, no_clobber: bool,
                 unlink: Callable[[], None] | None = None) -> None:
        """Give a finished file its final name, in one step. unlink: how to remove its old
        name, if someone else may have put another file there."""
        if not no_clobber:
            os.replace(path, final)
            return
        try:
            os.link(path, final, follow_symlinks=False)  # fails if final exists: no race
        except OSError as exc:
            if os.path.isdir(final):  # not a copy of this file, for --overwrite never to keep
                raise IsADirectoryError(errno.EISDIR, "a folder has this name", final) from exc
            if exc.errno not in _NO_LINK:
                raise
            if _there(final):
                raise FileExistsError(final) from exc
            os.replace(path, final)
        else:
            unlink() if unlink else os.unlink(path)

    def _place(self, tmp: str, final: str, meta: FileMeta, no_clobber: bool) -> None:
        """Give the finished temp file its mode and mtime, then move it into place. Not the
        setuid and setgid bits: the file belongs to whoever runs this, and would run as them."""
        try:
            os.chmod(tmp, meta.mode & 0o777 if meta.mode is not None else _FILE_MODE)
            ns = int(meta.mtime * 1e9) if meta.mtime_ns is None else meta.mtime_ns
            if ns or meta.mtime_ns is not None:  # 0.0: the store does not say
                os.utime(tmp, ns=(ns, ns))
            self._publish(tmp, final, no_clobber)
        except BaseException:
            if os.path.lexists(tmp):
                os.unlink(tmp)
            raise
        self._dirs.add(os.path.dirname(final))

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        self._write(rel, (data,), len(data), meta, no_clobber, lambda: crc)

    def write_from(
        self, rel: str, body: Body, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        self._write(rel, iter(lambda: body.read(PIECE), b""), len(body), meta, no_clobber,
                    lambda: body.crc if crc is None else crc)

    def _write(self, rel: str, pieces: Iterable[bytes], size: int, meta: FileMeta,
               no_clobber: bool, crc: Callable[[], int | None]) -> None:
        """Into a temp file, then in place. crc: what it must hold, once all of it is in."""
        final = self.path(rel)
        tmp = self._tmp(final, uuid.uuid4().hex[:12])
        fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            if meta.sparse:
                os.ftruncate(fd, size)
            at = 0
            for piece in pieces:
                (_write_holes if meta.sparse else _write_all)(fd, piece, at)
                at += len(piece)
            self._sync(fd)
            want = crc()
            if want is not None and _crc_of(fd, 0, at) != want:
                raise ChecksumMismatch(rel)
        except BaseException:
            os.close(fd)
            os.unlink(tmp)
            raise
        os.close(fd)
        self._place(tmp, final, meta, no_clobber)

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> Writer:
        raise NotImplementedError("POSIX uses multipart writes for large files")

    def mkdir(self, rel_dir: str) -> None:
        os.makedirs(self.path(rel_dir), exist_ok=True)

    def _sync(self, fd: int) -> None:
        if self.durable:
            os.fsync(fd)

    def flush(self) -> None:
        if not self.durable:  # the directories' entries are left to the page cache too
            self._dirs.clear()
            return
        for d in list(self._dirs):
            with contextlib.suppress(FileNotFoundError):  # deleted since, with what was in it
                fd = os.open(d, os.O_RDONLY)
                try:
                    os.fsync(fd)
                except OSError as exc:  # some filesystems refuse fsync on directories
                    if exc.errno not in (errno.EINVAL, errno.EBADF, errno.ENOTSUP):
                        raise
                finally:
                    os.close(fd)
            self._dirs.discard(d)  # one that fails is still to do

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str:
        upload_id = uuid.uuid4().hex[:16]
        fd = os.open(self._tmp(self.path(rel), upload_id), os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                     0o600)
        try:
            os.ftruncate(fd, meta.size)
            self._sync(fd)  # the size, once: each part then writes only its own bytes to disk
        finally:
            os.close(fd)
        return upload_id

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str:
        return self._part(rel, upload_id, number, offset, (data,), len(data))

    def part_from(
        self, rel: str, upload_id: str, number: int, offset: int, body: Body, crc: int | None,
    ) -> str:
        return self._part(rel, upload_id, number, offset, iter(lambda: body.read(PIECE), b""),
                          len(body))

    def _part(self, rel: str, upload_id: str, number: int, offset: int,
              pieces: Iterable[bytes], size: int) -> str:
        fd = os.open(self._tmp(self.path(rel), upload_id), os.O_WRONLY)
        try:
            at = offset
            for piece in pieces:
                _write_holes(fd, piece, at)
                at += len(piece)
            if self.durable:
                _sync_part(fd, offset, size, self.network)
        finally:
            os.close(fd)
        return str(number)

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None:
        final = self.path(rel)
        tmp = self._tmp(final, upload_id)
        fd = os.open(tmp, os.O_RDONLY)
        try:
            self._sync(fd)  # quick: the parts are on disk already; this empties the drive's cache
            if crc is not None and _crc_of(fd, 0, meta.size) != crc:
                raise ChecksumMismatch(rel)
        finally:
            os.close(fd)
        self._place(tmp, final, meta, no_clobber)

    def mpu_abort(self, rel: str, upload_id: str) -> None:
        head, tail = os.path.split(self.path(rel))
        for name in (f".rayferry-{upload_id}.tmp", f".{tail}.rayferry-{upload_id}.tmp"):  # 0.1's
            path = os.path.join(head, name)
            with contextlib.suppress(FileNotFoundError):
                if os.path.lexists(path):  # or the name is too long to exist
                    os.unlink(path)

    def can_copy_from(self, src: object) -> bool:
        return isinstance(src, Posix)

    def _open_pinned(self, src: Posix, rel: str, version: str | None) -> int:
        fd = os.open(src.path(rel), os.O_RDONLY)
        if version and _version(os.fstat(fd)) != version:
            os.close(fd)
            raise SourceChanged(rel)
        return fd

    def copy(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        assert isinstance(src, Posix)
        final = self.path(rel)
        tmp = self._tmp(final, uuid.uuid4().hex[:12])
        sfd = self._open_pinned(src, rel, meta.version)
        try:
            dfd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.ftruncate(dfd, meta.size)
                _kernel_copy(sfd, dfd, 0, meta.size, 0)
                self._sync(dfd)
            except BaseException:
                os.unlink(tmp)
                raise
            finally:
                os.close(dfd)
            # By its name: what was read may since have been replaced, or deleted by a move
            # that copied a newer version, and the file still open looks unchanged.
            if meta.version and _version_at(src.path(rel)) != meta.version:
                os.unlink(tmp)
                raise SourceChanged(rel)
        finally:
            os.close(sfd)
        self._place(tmp, final, meta, no_clobber)

    def copy_part(
        self, src: object, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str:
        assert isinstance(src, Posix)
        sfd = self._open_pinned(src, rel, version)
        try:
            dfd = os.open(self._tmp(self.path(rel), upload_id), os.O_WRONLY)
            try:
                _kernel_copy(sfd, dfd, start, end, start)
                if self.durable:
                    _sync_part(dfd, start, end - start, self.network)
            finally:
                os.close(dfd)
            if version and _version(os.fstat(sfd)) != version:
                raise SourceChanged(rel)
        finally:
            os.close(sfd)
        return str(number)

    def rename_from(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        assert isinstance(src, Posix)
        source, final = src.path(rel), self.path(rel)
        try:
            now = os.lstat(source)
        except FileNotFoundError:  # unless an earlier try was cut short deleting it
            if not src._put_back(src._tmp(source, aside(source)), source):
                raise
            now = os.lstat(source)
        if meta.version and _version(now) != meta.version:
            raise SourceChanged(rel)  # or is a link now, which must not be what moves
        try:
            self._publish(source, final, no_clobber, lambda: src._unlink(rel, meta.version))
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            self.copy(src, rel, meta, no_clobber)  # a directory below is a mount of its own
            src._unlink(rel, meta.version)
        self._dirs.update((os.path.dirname(final), os.path.dirname(source)))

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        return delete_each(self, old, self._unlink)

    def restore(self, rel: str, days: int, tier: str) -> str:
        raise NotImplementedError("a file system keeps nothing archived out of reach")

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        raise NotImplementedError("a file system keeps nothing deleted to bring back")

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        raise NotImplementedError("a file system keeps nothing deleted to bring back")

    def _unlink(self, rel: str, version: str | None) -> None:
        """Delete a file if it is still this version. (Someone who holds it open can still write
        to it after the check.)"""
        path = self.path(rel)
        if version is None:
            os.unlink(path)
        else:
            delete_aside(rel, version, path, self._tmp(path, aside(path)),
                         lambda p: _version(os.stat(p)), os.rename, os.unlink, self._put_back)
        self._dirs.add(os.path.dirname(path))

    def _put_back(self, taken: str, path: str) -> bool:
        """Give a file that a delete took aside its name back. False if there is none."""
        try:
            os.lstat(taken)
            self._publish(taken, path, no_clobber=True)
        except FileNotFoundError:
            return False
        except FileExistsError:  # another took its place: keep both
            if not os.path.samestat(os.lstat(taken), os.lstat(path)):
                raise SourceChanged(
                    f"a version of it is now named {os.path.basename(taken)}") from None
            os.unlink(taken)  # one file with both names: an earlier try got halfway
        except OSError as exc:
            raise hidden(exc, taken) from exc
        return True

    def classify(self, exc: BaseException) -> Classified:
        return classify_os(exc)
