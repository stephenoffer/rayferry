"""The run's state directory: start time, open multipart uploads, failures, timeline, summary.

Resume needs little: writes are atomic, so a re-run's paired scan skips finished files. Only
open multipart uploads are recorded, so their finished parts are kept.

Files go through rayferry's own backends, so state can live in any store it copies to. Not
pyarrow's filesystems: with state in S3, a copy that failed never exited, stuck in pyarrow's
S3 shutdown (pyarrow 25 on Kubernetes).
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import time
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from rayferry.backends import open_backend
from rayferry.meta import FileMeta, Kind, Spec
from rayferry.worker import patiently

log = logging.getLogger("rayferry")
CLOCK_SLACK = 5.0  # seconds; destination timestamps come from the store's clock


def default_dir(src: str, dst: str) -> str:
    key = hashlib.sha256(f"{src}\n{dst}".encode()).hexdigest()[:16]
    return os.path.join(os.path.expanduser("~"), ".rayferry", key)


def _json(data: Any) -> bytes:
    return json.dumps(data, indent=1, default=str).encode()


class State:
    def __init__(self, where: Spec, src: str, dst: str, options: dict[str, Any],
                 readonly: bool = False) -> None:
        self.store, self.readonly = open_backend(where), readonly  # readonly: for a dry run
        if not readonly:
            patiently(self.store, self.store.mkdir, "")
        run = self.read_json("run.json")
        self.resumed = bool(run and not run.get("finished") and run.get("src") == src
                            and run.get("dst") == dst)
        if run and self.resumed:
            self.run = run
            self.run["attempt"] += 1
        else:
            self.run = {"src": src, "dst": dst, "options": options, "attempt": 1,
                        "start": time.time() - CLOCK_SLACK}
        self.uploads: dict[str, dict[str, Any]] = (
            (self.read_json("uploads.json") or {}) if self.resumed else {})
        self.write_json("run.json", self.run)
        self._dirty = False
        self._flushed = 0.0

    @property
    def start(self) -> float:
        return float(self.run["start"])

    def read_json(self, name: str) -> Any:
        """The file's content, or None if it is missing or not JSON. Any other error is raised:
        taking an unreachable store for a first run would abandon the open uploads."""
        try:
            return json.loads(patiently(self.store, self.store.read, name, 0, None, None)[0])
        except ValueError:
            return None
        except Exception as exc:
            if self.store.classify(exc).kind is Kind.NOT_FOUND:
                return None
            raise

    def _write(self, name: str, data: bytes, dry: bool = False) -> None:
        if self.readonly and not dry:
            return
        self.store.write(name, data, {}, FileMeta(name, len(data)), False, None)

    def write_json(self, name: str, data: Any) -> None:
        patiently(self.store, self._write, name, _json(data))

    def write_table(self, name: str, rows: list[dict[str, Any]], dry: bool = False) -> None:
        """Write rows, or remove the table when there are none: a rerun that fixed an earlier
        run's failures must not leave that run's list looking current. A dry run writes only
        tables marked dry, and removes none."""
        if self.readonly and not (dry and rows):
            return
        if not rows:
            if patiently(self.store, self.store.delete, {name: None}):
                log.warning("could not remove an earlier run's %s", name)
            return
        # every column any row has: from_pylist would take only the first row's
        keys = dict.fromkeys(k for row in rows for k in row)
        table = pa.Table.from_pydict({k: [row.get(k) for row in rows] for k in keys})
        out = io.BytesIO()
        pq.write_table(table, out)
        if self.readonly:
            patiently(self.store, self.store.mkdir, "")
        patiently(self.store, self._write, name, out.getvalue(), dry)

    def upload_opened(self, rel: str, upload_id: str, size: int, version: str | None,
                      attrs: tuple[tuple[str, str], ...]) -> None:
        self.uploads[rel] = {"upload_id": upload_id, "size": size, "version": version,
                             "attrs": [list(a) for a in attrs], "parts": {}, "done": {}}
        self._dirty = True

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

    def flush(self, now: float, every: float = 5.0) -> None:
        if self._dirty and now - self._flushed >= every:
            self._flushed = now
            try:  # once: the run waits for this, and the next flush tries again
                self._write("uploads.json", _json(self.uploads))
                self._dirty = False
            except Exception as exc:
                log.warning("could not record the open uploads: %s", exc)

    def finish(self, summary: dict[str, Any], complete: bool) -> None:
        self.write_json("uploads.json", self.uploads)
        self.write_json("summary.json", summary)
        if complete:
            self.run["finished"] = time.time()
            self.write_json("run.json", self.run)
