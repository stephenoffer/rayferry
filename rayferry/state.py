"""The run's state directory: start time, open multipart uploads, failures, timeline, summary.

Resume needs little: writes are atomic, so a re-run's paired scan skips finished files. Only
open multipart uploads are recorded, so their finished parts are kept.

Files go through rayferry's own backends, so state can live in any store it copies to. Not
pyarrow's filesystems: with state in S3, a copy that failed never exited, stuck in pyarrow's
S3 shutdown (pyarrow 25 on Kubernetes).
"""

from __future__ import annotations

import fcntl
import hashlib
import io
import json
import logging
import os
import time
from collections.abc import Sequence
from typing import IO, Any

import google_crc32c
import pyarrow as pa
import pyarrow.parquet as pq

from rayferry import TransferError
from rayferry.backends import open_backend
from rayferry.backends.base import redact
from rayferry.meta import FileMeta, Kind, Spec
from rayferry.roots import local_root
from rayferry.scan import CLOCK_SLACK
from rayferry.worker import patiently

log = logging.getLogger("rayferry")


PLACE_OPTIONS = ("endpoint", "endpoint_url", "account", "account_url")  # which service it is


def default_dir(src: Spec, dst: Spec) -> str:
    """One directory for each pair of places: one URI may name a bucket on several services.
    A new password does not make it another place."""
    places = [f"{side}{k}={v}" for side, spec in (("src.", src), ("dst.", dst))
              for k, v in spec.options if k in PLACE_OPTIONS]
    key = hashlib.sha256("\n".join([redact(src.uri), redact(dst.uri), *places]).encode(
        "utf-8", "surrogateescape"))
    return os.path.join(os.path.expanduser("~"), ".rayferry", key.hexdigest()[:16])


def _private(where: Spec) -> str | None:
    """Make a local state directory, for its owner only as it lists every file that could not be
    copied. None if the state is in a store."""
    root = local_root(where)
    if root is not None:
        os.makedirs(root, mode=0o700, exist_ok=True)
    return root


def hold(where: Spec) -> IO[str] | None:
    """Keep other runs out of a local state directory until the file returned is closed, or
    this process ends. None if the state is in a store: those have no locks."""
    root = _private(where)
    if root is None:
        return None
    lock = open(os.path.join(root, "lock"), "w")  # noqa: SIM115
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise TransferError(f"another run is using the state directory {root}. Wait for it, or "
                            "give this run its own with --state-dir") from None
    except OSError as exc:  # some network filesystems
        log.warning("cannot lock the state directory %s: %s", root, exc)
    return lock


def _json(data: Any, indent: int | None = 1) -> bytes:
    return json.dumps(data, indent=indent, default=str).encode()


class State:
    """options: what decides which files a run copies; a change starts a new run. stores: the
    two endpoints. made_with: what shapes an upload, so one made otherwise is not continued."""

    def __init__(self, where: Spec, src: str, dst: str, options: dict[str, Any],
                 readonly: bool = False, stores: Sequence[str] = (), made_with: Any = None) -> None:
        self.made_with = hashlib.sha256(_json(made_with)).hexdigest()[:16]
        self.store, self.readonly = open_backend(where), readonly  # readonly: for a dry run
        if not readonly:
            patiently(self.store, self.store.mkdir, "")
        run = self.read_json("run.json") or {}
        ours = (run.get("src"), run.get("dst"), run.get("stores", [*stores])) == (
            src, dst, [*stores])
        same = ours and run.get("options") == options
        self.resumed = same and not run.get("finished")
        self.again = same and bool(run.get("finished"))  # this run, done before: unpack's archives
        if self.resumed:
            self.run = run
            self.run["attempt"] += 1
        else:
            self.run = {"src": src, "dst": dst, "stores": [*stores], "options": options,
                        "attempt": 1, "start": time.time() - CLOCK_SLACK}
        # Uploads outlive the run that opened them: each says what it can still be used for.
        self.uploads: dict[str, dict[str, Any]] = (
            (self.read_json("uploads.json") or {}) if ours else {})
        # What is still to do for work already done, which no listing would find again: sources
        # to delete after a move, by path, and uploads to abort, by id.
        left = (self.read_json("pending.json") or {}) if ours else {}
        self.deletes: dict[str, list[Any]] = left.get("deletes", {})  # [version, size]
        known = {up["upload_id"] for up in self.uploads.values()}
        self.aborts: dict[str, str] = {
            i: rel for i, rel in left.get("aborts", {}).items() if i not in known}
        self.write_json("run.json", self.run)
        self._dirty = self._urgent = False
        self._flushed = 0.0

    @property
    def start(self) -> float:
        return float(self.run["start"])

    def read_json(self, name: str, vital: bool = True) -> Any:
        """The file's content, or None if it is missing. Any other error is raised: taking a
        damaged file or an unreachable store for a first run would abandon the open uploads."""
        try:
            data = patiently(self.store, self.store.read, name, 0, None, None)[0]
        except Exception as exc:
            if self.store.classify(exc).kind is Kind.NOT_FOUND:
                return None
            raise
        try:
            return json.loads(data)
        except ValueError as exc:
            if not vital:
                log.warning("ignoring %s in the state directory: %s", name, exc)
                return None
            raise TransferError(
                f"{name} in the state directory {redact(self.store.spec.uri)} is damaged ({exc}). "
                "Restore it, or delete the directory to start afresh: finished files are still "
                "skipped, but uploads left open there are no longer known") from exc

    def read_table(self, name: str) -> list[dict[str, Any]]:
        """Its rows; none if it is missing, or cannot be read: what they would spare is done
        again."""
        try:
            data = patiently(self.store, self.store.read, name, 0, None, None)[0]
            return pq.read_table(io.BytesIO(data)).to_pylist() if data else []
        except Exception as exc:
            if self.store.classify(exc).kind is not Kind.NOT_FOUND:
                log.warning("ignoring %s in the state directory: %s", name, exc)
            return []

    def _write(self, name: str, data: bytes, dry: bool = False) -> None:
        if self.readonly and not dry:
            return
        crc = google_crc32c.value(data) if self.store.caps.always_crc else None
        self.store.write(name, data, {}, FileMeta(name, len(data), mode=0o600), False, crc)

    def write_json(self, name: str, data: Any) -> None:
        patiently(self.store, self._write, name, _json(data))

    def write_table(self, name: str, rows: list[dict[str, Any]], dry: bool = False) -> None:
        """Write rows, or remove the table when there are none: a rerun that fixed an earlier
        run's failures must not leave that run's list looking current. A dry run writes only
        tables marked dry, and removes none."""
        out = io.BytesIO()
        if rows:
            # every column any row has: from_pylist would take only the first row's
            keys = dict.fromkeys(k for row in rows for k in row)
            pq.write_table(pa.Table.from_pydict({k: [row.get(k) for row in rows] for k in keys}),
                           out)
        self.write_parquet(name, out.getvalue(), dry)

    def write_parquet(self, name: str, data: bytes, dry: bool = False) -> None:
        """The same, of rows that are in Parquet's format already; no data is no rows."""
        if self.readonly and not (dry and data):
            return
        if not data:
            if patiently(self.store, self.store.delete, {name: None}):
                log.warning("could not remove an earlier run's %s", name)
            return
        if self.readonly and _private(self.store.spec) is None:
            patiently(self.store, self.store.mkdir, "")
        patiently(self.store, self._write, name, data, dry)

    def upload_opened(self, rel: str, upload_id: str, size: int, version: str | None,
                      attrs: tuple[tuple[str, str], ...], crc: bool = False) -> None:
        self.uploads[rel] = {"upload_id": upload_id, "size": size, "version": version,
                             "crc": crc, "made_with": self.made_with,
                             "attrs": [list(a) for a in attrs], "parts": {}, "done": {}}
        self._dirty = self._urgent = True  # unrecorded, nothing would ever abort it

    def part_started(self, rel: str, number: int, start: int, end: int) -> None:
        if rel in self.uploads:
            self.uploads[rel]["parts"][str(number)] = [start, end]
            self._dirty = True

    def part_done(self, rel: str, number: int, etag: str, crc: int | None) -> None:
        if rel in self.uploads:
            self.uploads[rel]["done"][str(number)] = [etag, crc]
            self._dirty = True

    def upload_closed(self, rel: str) -> None:
        if self.uploads.pop(rel, None) is not None:
            self._dirty = True

    def aborting(self, rel: str, upload_id: str) -> None:
        """This upload is no use any more; remember it until the store says it is gone."""
        self.aborts[upload_id] = rel
        self._dirty = True

    def aborted(self, upload_id: str) -> None:
        self._dirty |= self.aborts.pop(upload_id, None) is not None

    def spent(self, f: FileMeta) -> None:
        """This version of a source has been copied, and is still to be deleted."""
        self.deletes[f.rel] = [f.version, f.size]
        self._dirty = True

    def settled(self, rel: str) -> None:
        self._dirty |= self.deletes.pop(rel, None) is not None

    def _open_work(self) -> dict[str, bytes]:
        # In this order: cut off in between, an upload is in both, and then counts as open.
        return {"pending.json": _json({"deletes": self.deletes, "aborts": self.aborts}, None),
                "uploads.json": _json(self.uploads, None)}

    def flush(self, now: float, every: float = 5.0) -> None:
        if self._dirty and now - self._flushed >= (0.0 if self._urgent else every):
            self._flushed = now
            try:  # once: the run waits for this, and the next flush tries again
                for name, data in self._open_work().items():
                    self._write(name, data)
                self._dirty = self._urgent = False
            except Exception as exc:
                self._urgent = False
                log.warning("could not record the work in progress: %s", exc)

    def finish(self, summary: dict[str, Any], complete: bool) -> None:
        for name, data in self._open_work().items():
            patiently(self.store, self._write, name, data)
        self.write_json("summary.json", summary)
        if complete:
            self.run["finished"] = time.time()
            self.write_json("run.json", self.run)
