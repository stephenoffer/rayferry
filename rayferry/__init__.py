"""rayferry: copy or move files between storage systems on Ray, adapting to the hardware."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

__version__ = "0.1.0"
__all__ = ["TransferError", "transfer"]

log = logging.getLogger("rayferry")
SCAN_BUDGET = 20_000
PREFLIGHT_TIMEOUT = 120.0


class TransferError(Exception):
    """The transfer could not start, or stopped before finishing (it can be resumed)."""


def _normalize(uri: str) -> str:
    if "://" not in uri:
        return os.path.abspath(os.path.expanduser(uri))
    scheme, rest = uri.split("://", 1)
    return f"{scheme.lower()}://{rest.rstrip('/')}"


@dataclass
class Roots:
    src: str
    dst: str
    single: str  # the source was one file: its name


def _roots(src: str, dst: str, src_kind: str) -> Roots:
    """Where to list and write, for a source directory or a single source file."""
    single = ""
    if src_kind == "file":  # copy one file into dst, or onto dst if dst names the same file
        head, _, single = src.rpartition("/")
        src = head or "/"
        if dst.rpartition("/")[2] == single:
            dst = dst.rpartition("/")[0] or "/"
    return Roots(src, dst, single)


def _overlaps(source: Any, target: Any, own: dict[str, Any], mirror: bool,
              ) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """What to leave out of the source, and where in the destination nothing may be written:
    each other, where one root lies inside the other, and this run's own files."""
    from rayferry.roots import within

    into, outer = within(target, source), within(source, target)
    if into == "" or outer == "":
        raise ValueError("source and destination are the same place")
    if mirror and outer:  # from there, the source's own files are ones the source lacks
        raise ValueError("cannot sync: the source is inside the destination, so its own files "
                         "would be deleted")
    skip, reserved = [into], [outer]
    for what, where in own.items():
        for root, found in ((source, skip), (target, reserved)):
            found.append(rel := within(where, root))
            if rel == "":
                raise ValueError(f"the {what} cannot be the source or the destination itself")
    return tuple(filter(None, skip)), tuple(filter(None, reserved))


def transfer(
    src: str,
    dst: str,
    *,
    move: bool = False,
    overwrite: str = "if-different",
    verify: str = "size",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    symlinks: str = "follow",
    server_side: str = "auto",
    max_gbps: float | None = None,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    profile: str | None = None,
    dry_run: bool = False,
    abort_incomplete: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    max_cpus: float | None = None,
    mirror: bool = False,
    max_delete: int | None = None,
) -> dict[str, Any]:
    """Copy (or move) everything under src to dst and return the run summary.

    mirror (sync) then deletes the destination's files the source lacks, among those the
    filters select, once every copy succeeded; never more than max_delete of them, and
    never when the source listed nothing.

    Only files of min_size to max_size bytes, last modified between max_age and min_age
    seconds ago, and (with files_from) at the paths listed relative to src are copied.
    max_cpus caps the Ray CPUs held across the cluster, to leave the rest to other work.
    Re-running the same command resumes: the paired listing skips finished files and open
    multipart uploads continue from their recorded parts.
    """
    from rayferry import cluster
    from rayferry.backends import open_backend
    from rayferry.dispatch import Dispatcher
    from rayferry.meta import Spec
    from rayferry.model import Model
    from rayferry.plan import make_route
    from rayferry.roots import local_root
    from rayferry.scan import ScanConfig, Work, scan_task
    from rayferry.state import State, default_dir

    _check(overwrite, verify, move, mirror)
    filters = _filters(include, exclude, min_size, max_size, min_age, max_age, files_from)
    src, dst = _normalize(src), _normalize(dst)
    src_opts = tuple(sorted({**(src_options or {}), "symlinks": symlinks}.items()))
    mode = cluster.connect()
    kind = open_backend(Spec(src, src_opts)).stat_root()
    if kind == "missing":
        raise TransferError(f"source not found: {src}")
    roots = _roots(src, dst, kind)
    if mirror and roots.single:
        raise ValueError("mirror needs a source directory, not a single file")
    src_spec = Spec(roots.src, src_opts)
    dst_spec = Spec(roots.dst, tuple(sorted((dst_options or {}).items())))
    source, target = open_backend(src_spec), open_backend(dst_spec)
    where = Spec(_normalize(state_dir) if state_dir else default_dir(roots.src, roots.dst))
    own = {"state directory": open_backend(where)}
    if profile:
        own["profile"] = open_backend(Spec(_normalize(profile)))
    skip, reserved = _overlaps(source, target, own, mirror)
    if not dry_run:
        target.mkdir("")
    state = State(where, roots.src, roots.dst,
                  {"overwrite": overwrite, "verify": verify, "move": move}, readonly=dry_run)
    model = Model()
    if learned := state.read_json("profile.json"):
        model.load_json(learned)
    if profile and os.path.exists(profile):
        with open(profile) as f:
            model.load_json(json.load(f))
    route = make_route(source, target, move, server_side != "never")
    dst_posix = local_root(dst_spec) is not None
    key_prefix = roots.dst if dst_posix else roots.dst.split("://", 1)[1].partition("/")[2]
    cfg = ScanConfig(
        overwrite=overwrite, run_start=state.start, skip=skip, reserved=reserved,
        single=roots.single,
        dry_run=dry_run, dst_posix=dst_posix, dst_dirs=target.caps.dirs,
        max_key=target.caps.key_limit,
        dst_prefix_bytes=len(key_prefix.encode()) + 1, max_object=target.caps.max_object, **filters)
    if roots.single and source.caps.seekable:  # list just the keys around that name
        work = [Work(lo=roots.single[:-1], hi=roots.single, ranged=True, budget=SCAN_BUDGET)]
    else:
        work = [Work(dirs=("",), ranged=source.caps.seekable, budget=SCAN_BUDGET)]
    markers = cluster.Markers(write=not dry_run)
    try:
        src_spec, dst_spec = markers.stamp(src_spec), markers.stamp(dst_spec)
        source, target = open_backend(src_spec), open_backend(dst_spec)
        # Between object stores nothing in the listing waits on preflight: list meanwhile.
        early: list[Any] = [scan_task.remote(src_spec, dst_spec, w, cfg) for w in work] if (
            source.caps.seekable and not dst_posix) else []
        found = _preflight(src_spec, dst_spec, not dry_run)
        if dst_posix:
            cfg = replace(cfg, case_insensitive=any(
                pf.case_insensitive for _, _, pf in found.values()))
        disp = Dispatcher(source, target, route, cfg, state, model, verify == "checksum", move,
                          max_gbps * 1.25e8 if max_gbps else None, progress, max_cpus)
        problems = disp.add_nodes(found)
        for problem in problems:
            log.warning("%s", problem)
        if not disp.nodes:
            raise TransferError("no node passed preflight: " + "; ".join(problems or ["none"]))
        if early:
            disp.listing.adopt(zip(work, early, strict=True))
        try:
            disp.run([] if early else work)
        except KeyboardInterrupt:
            disp.cancel()
            disp.stopping = "interrupted"
        removed = _mirror(disp, src_spec, dst_spec, cfg, target, max_delete, dry_run) if (
            mirror and not disp.stopping) else 0
        summary = _finish(disp, state, model, target, profile, abort_incomplete, dry_run,
                          ray=mode, route=route.name, removed=removed)
    finally:
        markers.close()
    if disp.stopping:
        raise TransferError(f"stopped: {disp.stopping}. Re-run the same command to resume. "
                            f"Summary: {json.dumps(summary)}")
    return summary


def _check(overwrite: str, verify: str, move: bool, mirror: bool) -> None:
    if overwrite not in ("never", "if-different", "always"):
        raise ValueError(f"overwrite must be never, if-different or always, not {overwrite!r}")
    if verify not in ("size", "checksum"):
        raise ValueError(f"verify must be size or checksum, not {verify!r}")
    if mirror and move:
        raise ValueError("mirror applies to a copy: a move leaves no source to mirror")


def _filters(include: Sequence[str], exclude: Sequence[str], min_size: int,
             max_size: int | None, min_age: float | None, max_age: float | None,
             files_from: Iterable[str] | None) -> dict[str, Any]:
    """The scan's file filters: ages become modification-time bounds from now."""
    now = time.time()
    return {
        "include": tuple(include), "exclude": tuple(exclude), "min_size": min_size,
        "max_size": max_size, "modified_after": now - max_age if max_age is not None else 0.0,
        "modified_before": now - min_age if min_age is not None else None,
        "files": None if files_from is None else frozenset(
            p.strip().lstrip("/").removeprefix("./") for p in files_from if p.strip()),
    }


def _mirror(disp: Any, src: Any, dst: Any, cfg: Any, target: Any, max_delete: int | None,
            dry_run: bool) -> int:
    """Delete what the destination has and the source lacks; return how many went (or would
    go, in a dry run). A refusal is recorded as a failure, so the run exits 1 and says why."""
    from rayferry import sync

    ledger = disp.ledger
    if ledger.counts["failed"] or not (dry_run or disp.plan.empty()):
        log.warning("not deleting what the source lacks: the copy did not finish cleanly")
        return 0
    if not ledger.counts["listed"]:
        ledger.record("(mirror)", "failed", "the source listed no files: nothing deleted")
        return 0
    rels = ledger.removed = sync.extras(src, dst, cfg, target.caps.seekable, SCAN_BUDGET)
    if max_delete is not None and len(rels) > max_delete:
        ledger.record("(mirror)", "failed", f"would delete {len(rels):,} files, more than "
                      f"--max-delete {max_delete:,}: nothing deleted")
        return 0
    if dry_run or not rels:
        return len(rels)
    failed = sync.delete(dst, rels, target.caps.delete_batch)
    for rel in failed:
        ledger.record(rel, "failed", "could not delete it at the destination")
    return len(rels) - len(failed)


def _preflight(src: Any, dst: Any, write: bool) -> dict[str, Any]:
    """Check every node in parallel; nodes that do not answer in time are left out."""
    import ray

    from rayferry import cluster

    nodes = cluster.alive_nodes()
    probes = {i: cluster.start_probe(i) for i in nodes}
    refs = {i: p.preflight.remote(src, dst, write) for i, p in probes.items()}
    ready = set(ray.wait(list(refs.values()), num_returns=len(refs),
                         timeout=PREFLIGHT_TIMEOUT)[0]) if refs else set()
    for i, ref in refs.items():
        if ref not in ready:
            log.warning("node %s did not finish preflight in time", nodes[i].ip)
            ray.kill(probes[i])
    return {i: (nodes[i], probes[i], ray.get(r)) for i, r in refs.items() if r in ready}


def _finish(disp: Any, state: Any, model: Any, target: Any, profile: str | None,
            abort_incomplete: bool, dry_run: bool, **extra: Any) -> dict[str, Any]:
    complete = not disp.stopping and disp.plan.empty()
    if abort_incomplete and not complete and not dry_run:
        for rel, upload in list(state.uploads.items()):
            try:
                target.mpu_abort(rel, upload["upload_id"])
                state.upload_closed(rel)
            except Exception as exc:
                log.warning("could not abort the upload of %s: %s", rel, exc)
    summary = disp.summary(dry_run=dry_run, attempt=state.run["attempt"],
                           state_dir=state.store.spec.uri, **extra)
    disp.ledger.save()
    state.write_json("profile.json", model.to_json())
    if profile and not dry_run:
        with open(profile, "w") as f:
            json.dump(model.to_json(), f)
    state.finish(summary, complete and not dry_run)
    return summary
