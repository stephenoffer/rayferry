"""Accounting: what was planned and done, what failed and why, the timeline and the summary."""

from __future__ import annotations

import io
import logging
import time
from collections import deque
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from rayferry.backends.base import hush, shown
from rayferry.meta import FileMeta
from rayferry.packer import OP_BYTES
from rayferry.scan import FILTERED, ScanInfo
from rayferry.state import State

log = logging.getLogger("rayferry")
# Why something was left out that is no loss: it holds no data, or was not asked for.
NO_DATA = {"symlink", "dir-symlink", "broken-symlink", "fifo", "socket", "device", FILTERED}
MAX_ROWS = 100_000  # of the timeline: past this, it keeps every other moment
PACKED = 20_000  # rows about failures and deletes at which they are packed
COPIED_ROWS, COPIED_EVERY = 50_000, 300.0  # most files, and seconds, in each part of the list of
# what was copied


class Rows:
    """Rows of text, all but the latest of them packed: a run in which a million files fail must
    not take up the driver's memory with them."""

    def __init__(self, *columns: str, types: dict[str, pa.DataType] | None = None) -> None:
        self.schema = pa.schema([(c, (types or {}).get(c, pa.string())) for c in columns])
        self.first: list[dict[str, Any]] = []  # ten, for the summary
        self.latest: list[dict[str, Any]] = []
        self.out, self.writer = io.BytesIO(), None

    def add(self, *rows: dict[str, Any]) -> None:
        self.first += rows[:10 - len(self.first)]
        self.latest += rows
        if len(self.latest) >= PACKED:
            self._pack()

    def _pack(self) -> None:
        self.writer = self.writer or pq.ParquetWriter(self.out, self.schema)
        self.writer.write_table(pa.Table.from_pylist(self.latest, self.schema))
        self.latest = []

    def parquet(self) -> bytes:
        """All of them, or nothing if there are none. No more can be added then."""
        if self.latest:
            self._pack()
        if self.writer is not None:
            self.writer.close()
        return self.out.getvalue()


class Ledger:
    def __init__(self, state: State, manifest: bool = False) -> None:
        self.state = state
        self.copied: list[dict[str, Any]] | None = [] if manifest else None  # not yet written
        self.copied_files, self.copied_due = 0, COPIED_ROWS
        self.copied_at = time.monotonic()
        self.left_out = 0  # files that hold data and cannot be copied
        self.every = self.ticks = 1  # how many ticks apart the timeline's rows are
        self.planned_files = self.planned_bytes = 0
        self.done_files = self.done_bytes = 0
        self.verified = 0  # files done that the destination compared with a CRC32C
        self.resumed_bytes = 0  # sent by earlier attempts, in uploads this one goes on with
        self.read_out = 0  # done bytes of files read that then left the plan: different
        self.selected = 0  # files found that the filters select, copied or not
        self.counts: dict[str, int] = {"same": 0, "skipped": 0, "vanished": 0, "failed": 0,
                                       "special": 0, "listed": 0, "deleted": 0, "removed": 0,
                                       "missing": 0, "different": 0, "extra": 0, "hashed": 0,
                                       "restoring": 0, "already_restoring": 0, "mapped": 0,
                                       "undeleted": 0, "outputs": 0}
        self.failures = Rows("rel", "outcome", "detail")
        self.removed = Rows("rel")  # what a sync deleted at the destination, or would
        self.rows: list[dict[str, Any]] = []
        self.rate_window: deque[tuple[float, int]] = deque(maxlen=11)
        self.units: dict[str, tuple[int, float, float, float, int]] = {}

    def planned(self, f: FileMeta, sign: int = 1) -> None:
        self.planned_files += sign
        self.planned_bytes += sign * f.size

    def scanned(self, info: ScanInfo) -> None:
        chosen = sum(c for c, _ in info.hist) + len(info.large)
        self.planned_files += chosen
        self.selected += chosen + info.same
        self.planned_bytes += sum(b for _, b in info.hist) + sum(f.size for f in info.large)
        self.counts["listed"] += info.listed
        self.counts["same"] += info.same
        for rel, why in info.special:
            self.leave(rel, why)
        for rel, how, why in info.differ:  # rayferry check
            self.record(rel, how, why)

    def leave(self, rel: str, why: str) -> None:
        """A file that is not to be copied."""
        self.left_out += why not in NO_DATA
        self.record(rel, "special", why)

    def unit_done(self, queue: str, predicted: float, task: float, wall: float,
                  peak: int = 0) -> None:
        """Per queue: units, and seconds they were predicted to take, ran, and held their
        resources from dispatch to result (Ray's queueing and transfers included), and the
        most memory one used."""
        n, p, t, w, m = self.units.get(queue, (0, 0.0, 0.0, 0.0, 0))
        self.units[queue] = (n + 1, p + predicted, t + task, w + wall, max(m, peak))

    def moved(self, nbytes: int) -> None:
        self.done_bytes += nbytes

    def finished(self, f: FileMeta, crc: int | None = None) -> None:
        self.done_files += 1
        if self.copied is None:
            return
        crc = f.crc32c if crc is None else crc
        self.copied.append({"rel": f.rel, "size": f.size, "version": f.version,
                            "crc32c": None if crc is None else f"{crc:08x}", "t": time.time()})
        now = time.monotonic()
        if len(self.copied) >= self.copied_due or now - self.copied_at > COPIED_EVERY:
            self.copied_at = now
            try:
                self._write_copied()
            except Exception as exc:  # as with the work in progress: the next write tries again
                self.copied_due += COPIED_ROWS
                log.warning("could not write the list of copied files: %s", exc)

    def would_copy(self, files: list[FileMeta]) -> None:
        """A dry run's manifest: the files it would copy, listed as a run lists those it copied."""
        if self.copied is None:
            return
        self.copied += [{"rel": f.rel, "size": f.size, "version": f.version} for f in files]
        if len(self.copied) >= self.copied_due:
            self._write_copied()

    def _write_copied(self) -> None:
        if self.copied:
            run, kind = self.state.run, "planned" if self.state.readonly else "copied"
            self.state.write_table(f"{kind}-{run['start']:.0f}-{run['attempt']}-"
                                   f"{self.copied_files:05}.parquet", self.copied,
                                   dry=True)  # in a dry run, what it would copy
            self.copied, self.copied_due = [], COPIED_ROWS
            self.copied_files += 1

    def record(self, rel: str, outcome: str, detail: str = "") -> None:
        key = outcome if outcome in self.counts else "failed"
        self.counts[key] += 1
        if outcome != "skipped":
            self.failures.add({"rel": shown(rel), "outcome": outcome,
                               "detail": shown(hush(detail))[:1000]})

    def settled(self, f: FileMeta, outcome: str, detail: str = "") -> None:
        """A planned file that ended without being copied."""
        self.planned(f, -1)
        self.record(f.rel, outcome, detail)

    def remaining_fraction(self) -> float:
        total = self.planned_bytes + OP_BYTES * self.planned_files
        return 1.0 if total <= 0 else max(0.0, 1.0 - self._done() / total)

    def remaining(self) -> float:
        """The work not yet done, in bytes, a file weighing OP_BYTES more."""
        return max(0.0, self.planned_bytes + OP_BYTES * self.planned_files - self._done())

    def _done(self) -> int:
        """The planned work done. Not a checked file found different: it left the plan, and
        were its bytes still done, a check of files that all differ would seem done halfway,
        and its slow units would be sent twice from then on."""
        return self.done_bytes - self.read_out + self.resumed_bytes + OP_BYTES * self.done_files

    def differs(self, f: FileMeta, why: str) -> None:
        """A file checked, read, and different: no longer work to do, its bytes still read."""
        self.settled(f, "different", why)
        self.read_out += f.size

    def timeline(self, t: float, nodes: dict[str, Any], endpoints: dict[str, Any],
                 used: dict[str, float], users: dict[str, int]) -> None:
        """One row per node and per endpoint estimate: what it holds, uses and has learned."""
        self.ticks += 1
        if self.ticks % self.every:
            return
        if len(self.rows) > MAX_ROWS:
            self.every *= 2
            kept = set(sorted({r["t"] for r in self.rows})[::2])
            self.rows = [r for r in self.rows if r["t"] in kept]
        for n in nodes.values():
            self.rows.append({
                "t": round(t, 2), "node": n.id[:12], "alive": n.alive, "running": n.running,
                "num_cpus": n.held, "limit": n.limit,
                **{f"use_{k}": v for k, v in n.rates.items()},
                **{f"cap_{k}": r.cap for k, r in n.res.items()},
                "sig_short": n.sig.short, "sig_low": min(n.sig.lows, default=1.0),
            })
        for key, r in endpoints.items():
            self.rows.append({"t": round(t, 2), "node": "", "endpoint": key, "cap": r.cap,
                              "used": used.get(key, 0.0), "units": users.get(key, 0)})

    def progress(self, t: float, listing: bool) -> dict[str, Any]:
        self.rate_window.append((t, self.done_bytes))
        t0, b0 = self.rate_window[0]
        rate = (self.done_bytes - b0) / (t - t0) if t > t0 else 0.0
        return {"t": round(t, 1), "listing": listing,
                "files": self.done_files, "files_planned": self.planned_files,
                "bytes": self.done_bytes, "bytes_resumed": self.resumed_bytes,
                "bytes_planned": self.planned_bytes, "bytes_per_s": rate, **self.counts}

    def summary(self, t: float, stopped: str = "", **extra: Any) -> dict[str, Any]:
        status = "stopped" if stopped else (
            "partial" if self.counts["failed"] or self.left_out else "complete")
        return {"status": status, "stopped": hush(stopped), "seconds": round(t, 2),
                "files": self.done_files, "bytes": self.done_bytes, "verified": self.verified,
                "bytes_resumed": self.resumed_bytes,
                "bytes_per_s": self.done_bytes / t if t > 0 else 0.0,
                "files_planned": self.planned_files, "bytes_planned": self.planned_bytes,
                **self.counts, **extra,
                "units": {q: {"n": n, "predicted_s": round(p), "task_s": round(t),
                              "wall_s": round(w), "peak_mb": round(m / 1e6)}
                          for q, (n, p, t, w, m) in self.units.items()},
                # The rest are in failures.parquet in the state directory.
                "first_problems": [f"{f['outcome']}: {f['rel']}: {f['detail'][:200]}"
                                   for f in self.failures.first],
                "first_removed": [r["rel"] for r in self.removed.first]}  # and removed.parquet

    def save(self) -> None:
        self._write_copied()
        self.state.write_parquet("failures.parquet", self.failures.parquet())
        self.state.write_parquet("removed.parquet", self.removed.parquet(),
                                 dry=True)  # what a dry run of sync is for
        self.state.write_table("timeline.parquet", self.rows)
