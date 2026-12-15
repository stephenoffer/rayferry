"""Which directory or bucket prefix a URI means, however it is spelled."""

from __future__ import annotations

import os

from rayferry.backends.base import Backend, split_uri
from rayferry.meta import Spec


def local_root(spec: Spec) -> str | None:
    """The directory a POSIX spec names, or None for any other store."""
    scheme, netloc, path = split_uri(spec.uri)
    if scheme not in ("", "file"):
        return None
    return os.path.abspath(path if scheme == "" else "/" + "/".join(p for p in (netloc, path) if p))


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


def _same(a: str, b: str) -> bool:
    try:
        return os.path.samefile(a, b)
    except OSError:
        return False
