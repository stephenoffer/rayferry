"""Which directory or bucket prefix a URI means, however it is spelled, and whether this node
sees the same directory there as the driver does."""

from __future__ import annotations

import os
import re
import stat
import time
from itertools import islice

from rayferry.backends.base import Backend, split_uri
from rayferry.meta import Spec

SAMPLE = 8  # entries that stand for a root where no marker can be written


class RootLost(Exception):
    """This node does not see the directory the driver saw: not mounted, or another one."""


def local_root(spec: Spec) -> str | None:
    """The directory a POSIX spec names, or None for any other store."""
    scheme, netloc, path = split_uri(spec.uri)
    if scheme not in ("", "file"):
        return None
    return os.path.abspath(path if scheme == "" else "/" + "/".join(p for p in (netloc, path) if p))


def _under(path: str, top: str) -> bool:
    return not top or f"{path}/".startswith(f"{top}/")


def paths_overlap(a: Backend, b: Backend) -> bool:
    return _under(a.prefix, b.prefix) or _under(b.prefix, a.prefix)


def may_be_one(a: Backend, b: Backend) -> bool:
    """Whether their names leave open that these overlap. An S3 access point does not say which
    bucket it leads to, and a server of one's own, or an Azure account, can have several hosts."""
    (kind, _, one), (other, _, two) = (x.endpoint.partition("://") for x in (a, b))
    if one == two or kind != other or kind not in ("s3", "az") or not paths_overlap(a, b):
        return False
    if any(re.search(r":accesspoint/|-s3alias$|--(xa|op|ol)-s3$|\.mrap$", e) for e in (one, two)):
        return True
    (host, _, name), (host2, _, name2) = one.rpartition("/"), two.rpartition("/")
    return name == name2 and (kind == "s3" or "." in host + host2)  # else two account names


def within(child: Backend, parent: Backend) -> str | None:
    """child's path relative to parent: "" if they are one place, None if it is elsewhere."""
    here, root = local_root(child.spec), local_root(parent.spec)
    if here is None or root is None:
        if child.endpoint != parent.endpoint or (here is None) != (root is None):
            return None
        path, top = child.prefix, parent.prefix
        return path[len(top):].lstrip("/") if _under(path, top) else None
    # By identity, not spelling: links, bind mounts and case-insensitive disks give one
    # directory many names. Parts of the path that do not exist yet are stepped over.
    here, root, tail = os.path.realpath(here), os.path.realpath(root), []
    while here != root and not _same(here, root):
        here, name = os.path.split(here)
        if not name:
            return None
        tail.append(name)
    return "/".join(reversed(tail))


def sample(root: str) -> tuple[tuple[str, int, int, int], ...]:
    """A few of a directory's entries, files first: none if it is empty or missing."""
    try:
        with os.scandir(root) as it:
            names = sorted((e.is_dir(follow_symlinks=False), e.name) for e in islice(it, 1000)
                           if ".rayferry-" not in e.name)
    except (FileNotFoundError, NotADirectoryError):
        return ()
    found = (_entry(root, name) for _, name in names[:SAMPLE])
    return tuple(e for e in found if e is not None)


def _entry(root: str, name: str) -> tuple[str, int, int, int] | None:
    try:
        st = os.lstat(os.path.join(root, name))
    except FileNotFoundError:
        return None
    kind = stat.S_IFMT(st.st_mode)
    return name, kind, st.st_size if kind == stat.S_IFREG else 0, int(st.st_mtime)


def sees(spec: Spec) -> bool:
    """Whether this node finds at a POSIX root what the driver saw there."""
    root, seen = local_root(spec), spec.seen
    if root is None or seen is None:
        return True
    if seen.mark:
        return _entry(root, seen.mark) is not None
    if not seen.entries:
        return not sample(root)
    # Most of them, not all: the files of a live directory change.
    return 2 * sum(_entry(root, e[0]) == e for e in seen.entries) > len(seen.entries)


def confirm(*specs: Spec) -> None:
    """Raise RootLost unless this node sees every root. A task checks before it starts and
    again before its findings count: a filesystem that is not mounted looks like an empty
    directory, and nothing missing from one is evidence of anything."""
    for spec in specs:
        for wait in (1.0, 2.0, 4.0, 0.0):  # a stale handle, a server away for a moment
            try:
                if sees(spec):
                    break
                raise RootLost(f"does not see the same directory at {spec.uri} as the driver")
            except OSError as exc:
                if not wait:
                    raise RootLost(f"cannot read {spec.uri}: {exc}") from exc
                time.sleep(wait)


def leads_inside(root: str, rel: str) -> bool:
    """Whether a link's target lies in the same root as the link."""
    top = os.path.realpath(root).rstrip("/")
    return os.path.realpath(os.path.join(root, rel)).startswith(f"{top}/")


def _same(a: str, b: str) -> bool:
    try:
        return os.path.samefile(a, b)
    except OSError:
        return False
