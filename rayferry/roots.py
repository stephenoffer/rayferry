"""Which directory or bucket prefix a URI means, however it is spelled, and whether this node
sees the same directory there as the driver does."""

from __future__ import annotations

import os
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


def may_be_one(a: Backend, b: Backend) -> bool:
    """Whether these may be one S3 bucket without showing it: just one is an access point."""
    ends = a.endpoint, b.endpoint
    return all(e.startswith("s3://") for e in ends) and len(
        {":accesspoint/" in e or e.endswith("-s3alias") for e in ends}) == 2


def within(child: Backend, parent: Backend) -> str | None:
    """child's path relative to parent: "" if they are one place, None if it is elsewhere."""
    here, root = local_root(child.spec), local_root(parent.spec)
    if here is None or root is None:
        if child.endpoint != parent.endpoint or (here is None) != (root is None):
            return None
        path, top = child.prefix, parent.prefix
        inside = path == top or path.startswith(f"{top}/" if top else "")
        return path[len(top):].lstrip("/") if inside else None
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
