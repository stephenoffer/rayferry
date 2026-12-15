"""The run's state directory: start time, open multipart uploads, failures, timeline, summary.

Resume needs little: writes are atomic, so a re-run's paired scan skips finished files. Only
open multipart uploads are recorded, so their finished parts are kept.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from typing import Any

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

log = logging.getLogger("rayferry")
CLOCK_SLACK = 5.0  # seconds; destination timestamps come from the store's clock


def default_dir(src: str, dst: str) -> str:
    key = hashlib.sha256(f"{src}\n{dst}".encode()).hexdigest()[:16]
    return os.path.join(os.path.expanduser("~"), ".rayferry", key)


class State:
    def __init__(self, uri: str, src: str, dst: str, options: dict[str, Any]) -> None:
        if "://" in uri:
            fs, root = pafs.FileSystem.from_uri(uri)
        else:
            fs, root = pafs.LocalFileSystem(), os.path.abspath(uri)
        self.fs, self.root = fs, root.rstrip("/")
        self.fs.create_dir(self.root, recursive=True)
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

    def _path(self, name: str) -> str:
        return f"{self.root}/{name}"

    def read_json(self, name: str) -> Any:
        """The file's content, or None if it is missing or not JSON. Any other error is raised:
        taking an unreachable store for a first run would abandon the open uploads."""
        try:
            with self.fs.open_input_stream(self._path(name)) as f:
                return json.loads(f.read())
        except (FileNotFoundError, ValueError):
            return None

    def write_json(self, name: str, data: Any) -> None:
        tmp = self._path(f".{name}.tmp")
        with self.fs.open_output_stream(tmp) as f:
            f.write(json.dumps(data, indent=1, default=str).encode())
        self.fs.move(tmp, self._path(name))

    def write_table(self, name: str, rows: list[dict[str, Any]]) -> None:
        """Write rows, or remove the table when there are none: a rerun that fixed an earlier
        run's failures must not leave that run's list looking current."""
        path = self._path(name)
        if not rows:
            if self.fs.get_file_info(path).type != pafs.FileType.NotFound:
                self.fs.delete_file(path)
            return
        # every column any row has: from_pylist would take only the first row's
        keys = dict.fromkeys(k for row in rows for k in row)
        table = pa.Table.from_pydict({k: [row.get(k) for row in rows] for k in keys})
        with self.fs.open_output_stream(path) as f:
            pq.write_table(table, f)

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
            try:
                self.write_json("uploads.json", self.uploads)
                self._dirty = False
            except OSError as exc:  # not worth stopping a run for: the next flush tries again
                log.warning("could not record the open uploads: %s", exc)

    def finish(self, summary: dict[str, Any], complete: bool) -> None:
        self.write_json("uploads.json", self.uploads)
        self.write_json("summary.json", summary)
        if complete:
            self.run["finished"] = time.time()
            self.write_json("run.json", self.run)
