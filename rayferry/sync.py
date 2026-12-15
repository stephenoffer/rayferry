"""Mirroring: the destination's files the source lacks, found by the paired scan run in
reverse, and deleted once the copy has finished cleanly."""

from __future__ import annotations

import logging
from typing import Any

import ray
from ray.exceptions import RayError

from rayferry.backends import open_backend
from rayferry.meta import Spec
from rayferry.scan import ScanConfig, Work, from_table, scan_task

log = logging.getLogger("rayferry")


def extras(src: Spec, dst: Spec, cfg: ScanConfig, dst_seekable: bool, budget: int,
           ) -> list[str]:
    """Paths under dst that the source has no file at, among those the filters select.

    The scan lists dst against src with overwrite=never, which wants a file exactly when the
    other side lacks it; it walks all of dst, so directories only the destination has count.
    """
    reverse = ScanConfig(overwrite="never", run_start=0.0, include=cfg.include,
                         exclude=cfg.exclude, min_size=cfg.min_size, max_size=cfg.max_size,
                         modified_after=cfg.modified_after,
                         modified_before=cfg.modified_before, files=cfg.files)
    found: list[str] = []
    todo = [Work(dirs=("",), ranged=dst_seekable, budget=budget)]
    while todo:
        refs: list[Any] = [scan_task.remote(dst, src, work, reverse) for work in todo]
        todo = []
        for table_ref, info_ref in refs:
            table, info = ray.get([table_ref, info_ref])
            found += [f.rel for f in from_table(table)] + [f.rel for f in info.large]
            todo += info.work
    return sorted(rel for rel in found if not rel.endswith("/"))  # folder markers stay


@ray.remote(max_retries=5, retry_exceptions=True)  # a backend raises only what is retryable
def _delete(dst: Spec, rels: list[str]) -> list[str]:
    return open_backend(dst).delete(rels)


def delete(dst: Spec, rels: list[str], batch: int) -> list[str]:
    """Delete rels at dst in batches; return the paths that were not deleted."""
    refs = {_delete.remote(dst, rels[i:i + batch]): rels[i:i + batch]
            for i in range(0, len(rels), batch)}
    failed: list[str] = []
    for ref, chunk in refs.items():
        try:
            failed += ray.get(ref)
        except RayError as exc:  # still failing after its retries
            log.warning("could not delete %d files at the destination: %s", len(chunk), exc)
            failed += chunk
    return failed
