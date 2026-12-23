"""rayferry: bulk jobs over files in any store, on every node of a Ray cluster, adapting to the
hardware: copy, move, sync and stage, and check, hash, delete, rewrite, restore, map, convert,
pack and compact."""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
import os
import re
import time
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import IO, Any

__version__ = "0.1.0"
__all__ = ["TransferError", "TryAgain", "check", "compact", "convert", "delete", "hashes", "map",
           "pack", "restore", "rewrite", "stage", "transfer", "undelete", "unpack"]

from rayferry.meta import TryAgain

log = logging.getLogger("rayferry")


class TransferError(Exception):
    """The transfer could not start, or stopped before finishing (it can be resumed). Then
    summary says what it had done."""

    def __init__(self, message: str, summary: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.summary = summary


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


def _roots(src: str, dst: str, src_kind: str, folder: bool = False) -> Roots:
    """Where to list and write, for a source directory or a single source file, which goes into
    dst if that is a folder already."""
    from rayferry.backends.base import redact

    single = ""
    if src_kind == "file" and "?" in src and re.search(r"(?i)(^|::)https?://", src):
        raise ValueError(f"{redact(src)} came with a query. It may be secret, and it would be in "
                         "the name of the copy. Download the file first, then copy it")
    if src_kind == "file":  # copy one file into dst, or onto dst if dst names the same file
        head, _, single = src.rpartition("/")
        src = head or "/"
        if dst.rpartition("/")[2] == single and not folder and not dst.endswith(f"://{single}"):
            dst = dst.rpartition("/")[0] or "/"
    return Roots(src, dst, single)


def _with_region(store: Any, opts: tuple[tuple[str, Any], ...]) -> tuple[tuple[str, Any], ...]:
    """opts, with the S3 bucket's region where none was given: the workers' clients are made
    from them, and the region in the driver's environment is not in theirs."""
    region = getattr(store, "region_to_tell", lambda: None)()
    return tuple(sorted({**dict(opts), "region": region}.items())) if region else opts


def _overlaps(source: Any, target: Any, own: dict[str, Any], mirror: bool, itself: bool = False,
              ) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """What to leave out of the source, and where in the destination nothing may be written:
    each other, where one root lies inside the other, and this run's own files. itself: the
    two are one place, as rewrite asks."""
    from rayferry.roots import within

    into, outer = within(target, source), within(source, target)
    if (into == "" or outer == "") and not itself:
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
    max_connections: int | None = None,
    manifest: bool = False,
) -> dict[str, Any]:
    """Copy (or move) everything under src to dst and return the run summary.

    mirror (sync) then deletes the destination's files the source lacks, among those the
    filters select, once every copy succeeded; never more than max_delete of them, and
    never when the source listed nothing.

    Only files of min_size to max_size bytes, last modified between max_age and min_age
    seconds ago, and (with files_from) at the paths listed relative to src are copied.
    max_cpus caps the Ray CPUs held across the cluster, to leave the rest to other work, and
    max_connections the threads that copy, each with a connection to a store.
    manifest writes every file copied to copied-*.parquet in the state directory, or in a dry
    run every file it would copy, to planned-*.parquet.
    progress is called about once a second, and once more at the end.
    The summary's status is complete, or partial if files failed or could not be copied.
    Re-running the same command resumes: the paired listing skips finished files and open
    multipart uploads continue from their recorded parts.
    """
    return _run(src, dst, move=move, overwrite=overwrite, verify=verify, include=include,
                exclude=exclude, symlinks=symlinks, server_side=server_side, max_gbps=max_gbps,
                src_options=src_options, dst_options=dst_options, state_dir=state_dir,
                profile=profile, dry_run=dry_run, abort_incomplete=abort_incomplete,
                progress=progress, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, max_cpus=max_cpus, mirror=mirror,
                max_delete=max_delete, max_connections=max_connections, manifest=manifest)


def delete(
    uri: str,
    *,
    max_delete: int | None = None,
    dry_run: bool = False,
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Delete every file under uri that the filters select, and return the run summary.

    Files are deleted as they are listed. With max_delete the whole listing comes first, and
    with more than max_delete files nothing is deleted. Each file is deleted only as it was
    listed: one changed or written since stays, and says so.
    Links are not followed, nor deleted. Empty directories of a local disk stay. Deletes are
    sent at the rate the store takes, as copies are. dry_run lists and counts, and deletes
    nothing. What went, or would go, is listed in removed.parquet in the state directory.
    """
    return _run(uri, "memory://rayferry-delete", command="delete", include=include,
                exclude=exclude, symlinks="skip", src_options=src_options, state_dir=state_dir,
                dry_run=dry_run, progress=progress, min_size=min_size, max_size=max_size,
                min_age=min_age, max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_delete=max_delete, max_connections=max_connections)


def check(
    src: str,
    dst: str,
    *,
    checksum: bool = False,
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Compare src with dst, change neither, and return the run summary. It counts the files dst
    lacks as missing, those it has at another size or CRC32C as different, and those only it has
    as extra, among what the filters select; each is in failures.parquet, with why. Pairs are
    alike by size, and by CRC32C where both stores list one. With checksum, those are read at
    both ends, at the rate each store takes, and compared by the CRC32C of their bytes.
    """
    return _run(src, dst, command="check", checksum=checksum, include=include,
                exclude=exclude, symlinks=symlinks, src_options=src_options,
                dst_options=dst_options, state_dir=state_dir, progress=progress,
                min_size=min_size, max_size=max_size, min_age=min_age, max_age=max_age,
                files_from=files_from, max_cpus=max_cpus, max_connections=max_connections)


STORES_THAT_COPY = ("rewrite copies objects onto themselves inside a store that copies, with "
                    "your credentials: S3 or Google Cloud Storage")


def rewrite(
    uri: str,
    *,
    options: dict[str, str],
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Copy every object under uri that the filters select onto itself, inside its store, with
    options as transfer's dst_options take them: storage_class, sse, kms_key_id, acl on S3;
    storage_class, kms_key on Google Cloud Storage. Return the run summary.

    Each object is copied as it was listed, with its metadata: one changed since is left as it
    is now, and says so. With storage_class alone, objects already in that class are left, so a
    rerun picks up where one stopped; other options rewrite everything again. Objects over 5
    GiB are copied in parts. Archived objects are left out (restore them first). In a versioned
    bucket every old version stays, and is billed.
    """
    if not options:
        raise ValueError("rewrite needs something to change: a storage class, encryption or ACL")
    from rayferry.backends.base import HEADERS

    if headers := sorted(k for k in options if k in HEADERS or k.startswith("meta.")):
        # They would turn the store's own copy off, and stream each object onto its own key.
        raise ValueError(f"rewrite copies inside the store, which keeps each object's headers: "
                         f"{', '.join(headers)} can't be changed so")
    if not uri.startswith(("s3://", "gs://")):
        raise ValueError(STORES_THAT_COPY)
    return _run(uri, uri, command="rewrite", overwrite="always", server_side="auto",
                dst_options=options, include=include, exclude=exclude, symlinks="skip",
                src_options=src_options, state_dir=state_dir, dry_run=dry_run,
                progress=progress, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


ALGOS = ("crc32c", *sorted(hashlib.algorithms_guaranteed - {"shake_128", "shake_256"}))


def hashes(
    uri: str,
    *,
    algos: Sequence[str] = ("crc32c",),
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Digest every file under uri that the filters select, and return the run summary.

    hashes.parquet, in the state directory, gets a row a file: rel, size, mtime, version, and a
    column of hex digests for each of algos (crc32c, or any of hashlib's, such as md5 and
    sha256), with crc32c too wherever the store lists one. Files are read at the rate the store
    takes, and digested as they arrive. A CRC32C the store lists is not read again, and for
    CRC32C alone large files are read in pieces side by side. With no algos nothing is read:
    the table is an inventory.
    """
    algos = tuple(dict.fromkeys(a.lower() for a in algos))
    if unknown := [a for a in algos if a not in ALGOS]:
        raise ValueError(f"unknown digest {', '.join(unknown)}: use any of {', '.join(ALGOS)}")
    return _run(uri, "memory://rayferry-hash", command="hash", algos=algos, include=include,
                exclude=exclude, symlinks=symlinks, src_options=src_options,
                state_dir=state_dir, progress=progress, min_size=min_size, max_size=max_size,
                min_age=min_age, max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


TIERS = ("bulk", "standard", "expedited")


def restore(
    uri: str,
    *,
    days: int = 7,
    tier: str = "bulk",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Ask for every archived object under uri that the filters select to be made readable,
    and return the run summary. Objects readable already are counted as the same.

    S3 (Glacier Flexible Retrieval, Deep Archive): a copy readable for `days`, ready in minutes
    (expedited), hours (standard) or up to two days (bulk, the cheapest). Azure (archive tier):
    the blob moves to the hot tier for good, at high priority for expedited. A copy run picks
    the objects up once they are readable; until then it leaves them out, and says so.
    """
    tier = tier.lower()
    if tier not in TIERS:
        raise ValueError(f"tier must be one of {', '.join(TIERS)}, not {tier!r}")
    if days < 1:
        raise ValueError("days must be 1 or more")
    return _run(uri, "memory://rayferry-restore", command="restore", restore_as=(days, tier),
                include=include, exclude=exclude, min_size=min_size, max_size=max_size,
                min_age=min_age, max_age=max_age, files_from=files_from, dry_run=dry_run,
                src_options=src_options, symlinks="skip", state_dir=state_dir,
                max_cpus=max_cpus, max_connections=max_connections, progress=progress)


def undelete(
    uri: str,
    *,
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Bring back every deleted object under uri that the filters select, and return the run
    summary. The age filters ask when it was deleted: max_age=3600 brings back what went in the
    last hour.

    S3 (a versioned bucket): the delete marker that hides an object is deleted, and the version
    before it is the object again. Google Cloud Storage (soft delete on): the newest soft-deleted
    generation is restored, unless a live object has its name. Azure (soft delete on): the blob
    is undeleted, unless a live blob has its name.
    """
    return _run(uri, "memory://rayferry-undelete", command="undelete", include=include,
                exclude=exclude, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, dry_run=dry_run,
                src_options=src_options, symlinks="skip", state_dir=state_dir,
                max_cpus=max_cpus, max_connections=max_connections, progress=progress)


LAMBDA_ARN = re.compile(r"arn:aws[a-z-]*:lambda:[a-z0-9-]+:\d{12}:function:[\w-]+(:[\w$-]+)?")


def map(
    src: str,
    dst: str | None = None,
    *,
    fn: Callable[..., Any] | str | None = None,
    lambda_function: Callable[..., Any] | str | None = None,
    args: dict[str, str] | None = None,
    suffix: str = "",
    replace_extension: bool = False,
    overwrite: str = "if-different",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Give every file under src that the filters select to fn, or every object to an AWS
    Lambda function, and return the run summary. results.parquet, in the state directory, gets
    a row a file done: its output's name, or what fn returned.

    fn(data, meta, **args) gets the file's bytes and its FileMeta (rel, size, mtime, version).
    Bytes it returns are written to dst as the file's output, named rel + suffix (with
    replace_extension, in place of its extension and a compression extension after it); None
    writes nothing; anything else is kept as text in results.parquet. It raises TryAgain to have
    the file tried again later, and anything else to fail it, with its message. fn is a function,
    shipped to every node, or "module:function", which every node must import: preflight checks.
    Files are read whole: one over 1 GiB fails. Units are sized by what the function costs, as
    learned: its time and CPU, the bytes it returns, and the memory it holds, per byte. A rerun
    leaves files whose output is newer than they are; overwrite="always" does them all again.
    With no dst, or a Lambda function, a run that stopped, run again, leaves the files it had
    finished, unless they have changed; once a run has finished, the next does them all again.

    lambda_function: the ARN of a Lambda function, invoked once for each object of an S3 src
    with the event S3 Batch Operations sends (schema 2.0, one task, args as userArguments), so
    that a function written for it works unchanged. Its resultString goes in results.parquet; a
    TemporaryFailure is tried again later, and a PermanentFailure fails the object. Invocations
    go at the rate the function takes, slowing down for TooManyRequestsException. Or the
    function's handler, handler(event, context), as a function or "module:function": it is run
    on the cluster's own nodes with that event, many at once in each process, and with each
    node's credentials. A throttle it meets (HTTP 429 or 503) is waited out, and TryAgain has
    the object tried again.
    """
    from rayferry.maps import endpoint
    from rayferry.meta import MapJob

    if (fn is None) == (lambda_function is None):
        raise ValueError("map needs a function: fn, or lambda_function, not both")
    if lambda_function is not None:
        kw = tuple(sorted((args or {}).items()))
        if isinstance(lambda_function, str) and lambda_function.startswith("arn:"):
            if not LAMBDA_ARN.fullmatch(lambda_function):
                raise ValueError(f"not the ARN of a Lambda function: {lambda_function!r}")
            job = MapJob(lambda_function, f"lambda://{lambda_function.split(':')[6]}", kw)
        elif isinstance(lambda_function, str) and ":" not in lambda_function:
            raise ValueError(f"lambda_function {lambda_function!r} must be an ARN, or "
                             "module:function for its handler")
        elif not (isinstance(lambda_function, str) or callable(lambda_function)):
            raise ValueError("lambda_function must be an ARN, or a handler")
        else:
            job = MapJob(lambda_function, endpoint(lambda_function), kw, handler=True)
        if dst is not None or suffix or replace_extension:
            raise ValueError("a Lambda function writes where it likes: give it no destination")
        if not src.startswith("s3://"):
            raise ValueError("a Lambda function is given S3 objects: the source must be S3")
    else:
        if isinstance(fn, str) and ":" not in fn:
            raise ValueError(f"fn {fn!r} must be module:function")
        if not (isinstance(fn, str) or callable(fn)):
            raise ValueError("fn must be a function, or module:function")
        if dst is None and (suffix or replace_extension):
            raise ValueError("suffix names outputs: give a destination for them")
        if replace_extension and not suffix:
            raise ValueError("replace_extension needs a suffix to put in its place")
        job = MapJob(fn, endpoint(fn), tuple(sorted((args or {}).items())), suffix,
                     "ext" if replace_extension else "", writes=dst is not None)
    return _run(src, dst or "memory://rayferry-map", command="map", map_job=job,
                overwrite=overwrite, include=include, exclude=exclude, symlinks=symlinks,
                src_options=src_options, dst_options=dst_options, state_dir=state_dir,
                dry_run=dry_run, progress=progress, min_size=min_size, max_size=max_size,
                min_age=min_age, max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


SPLIT = 256 << 20  # convert's parts of a line file: each is read whole, as map reads a file


def convert(
    src: str,
    dst: str,
    *,
    to: str,
    compression: str = "",
    level: int | None = None,
    row_group_size: int | None = None,
    max_side: int | None = None,
    split_size: int = SPLIT,
    overwrite: str = "if-different",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Convert every file under src that the filters select and `to` reads into dst, one
    output a file, and return the run summary. Files it does not read are left alone.

    to: a table format (parquet, orc, arrow, csv, tsv, jsonl), read from CSV, TSV, JSON Lines,
    Parquet, ORC, Arrow or Avro, compressed or not; a compression (gzip, bz2, xz, zstd, lz4,
    brotli, uncompressed), byte for byte, of any file; or an image format (jpeg, png, webp),
    from JPEG, PNG, WebP, GIF, BMP or TIFF. Each output is named as its file, with the new
    extension in place of the old: a.csv.gz to a.parquet, or to a.csv.zst.

    compression: within a Parquet, ORC or Arrow file; around a CSV, TSV or JSON Lines one.
    level: of that compression, or of the recompression; an image's quality, 1 to 100.
    row_group_size: rows in each Parquet row group. max_side: an image's longest side, in
    pixels, kept in proportion. Line files (CSV, TSV, JSON Lines) over split_size bytes, and not
    compressed, are converted in parts of it side by side, to name.partNNNNN.parquet and so on.
    Each file or part is read whole: other files over 1 GiB fail. A rerun converts only files
    changed since their output was written.
    """
    from rayferry.formats import IMAGES, TABLES, check, naming, reads
    from rayferry.meta import MapJob

    to = to.lower()
    check(to, compression, level)
    if to in IMAGES:
        try:
            import PIL  # noqa: F401 -- here, before the nodes find it missing file after file
        except ImportError as exc:
            raise ImportError("images need Pillow: pip install 'rayferry[images]'") from exc
    if split_size < 1 << 20:
        raise ValueError("split_size must be at least 1 MiB")
    suffix, swap = naming(to, compression)
    args = {"to": to, "compression": compression, "level": "" if level is None else str(level),
            "row_group_size": str(row_group_size or ""), "max_side": str(max_side or "")}
    job = MapJob("rayferry.formats:convert", f"fn://rayferry.formats.{to}",
                 tuple(sorted((k, v) for k, v in args.items() if v)), suffix, swap,
                 writes=True, split=split_size if to in TABLES else 0)
    return _run(src, dst, command="convert", map_job=job, formats=reads(to), overwrite=overwrite,
                include=include, exclude=exclude, symlinks=symlinks, src_options=src_options,
                dst_options=dst_options, state_dir=state_dir, dry_run=dry_run,
                progress=progress, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


GROUP = 1 << 30  # pack's and compact's outputs, at most


def pack(
    src: str,
    dst: str,
    *,
    target_size: int = GROUP,
    name: str = "shard",
    overwrite: str = "if-different",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Pack every file under src that the filters select into tar shards in dst, as WebDataset
    reads them, and return the run summary. Files go in sorted order into name-000000.tar and
    on, a shard of about target_size bytes or 10,000 files, the files of a sample (the path up
    to the first dot of the name) always in one shard. dst/index.parquet says where each file's
    bytes begin in its shard. A rerun writes only shards that are missing, older than one of
    their files, or of another size; adding a file moves the shards after it.
    """
    from rayferry.meta import MapJob

    _grouped(target_size, name, overwrite)
    job = MapJob("rayferry.shards:tar", "fn://rayferry.shards.tar", writes=True, gather="pack",
                 target=target_size, name=name, overwrite=overwrite)
    return _run(src, dst, command="pack", map_job=job, include=include, exclude=exclude,
                symlinks=symlinks, src_options=src_options, dst_options=dst_options,
                state_dir=state_dir, dry_run=dry_run, progress=progress, min_size=min_size,
                max_size=max_size, min_age=min_age, max_age=max_age, files_from=files_from,
                max_cpus=max_cpus, max_connections=max_connections)


def compact(
    src: str,
    dst: str,
    *,
    target_size: int = GROUP,
    name: str = "part",
    compression: str = "",
    level: int | None = None,
    replace: bool = False,
    overwrite: str = "if-different",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Join the files of each folder under src into fewer, of about target_size bytes or
    10,000 files, in the same folder of dst, and return the run summary. Parquet files become
    Parquet, compressed as compression says (snappy if not); their columns must match. Line
    files (CSV, TSV, JSON Lines, text and logs) of one kind and compression become one of
    them, a CSV's first line once. Outputs are named name-00000-<8 hexadecimal digits of their
    files> with their files' extensions: a rerun writes only those whose files changed, then
    deletes the outputs they replace, so every row is in one output. Other files are left
    out: max_size picks the small ones. replace deletes each file from src once its output is
    written, as a move does; outputs are then named name-<16 hexadecimal
    digits of their files' names, sizes and times>, so a later run never writes over them.
    """
    from rayferry.formats import check
    from rayferry.meta import MapJob
    from rayferry.shards import JOINS

    _grouped(target_size, name, overwrite)
    check("parquet", compression, level)
    args = {"compression": compression, "level": "" if level is None else str(level)}
    job = MapJob("rayferry.shards:join", "fn://rayferry.shards.join",
                 tuple(sorted((k, v) for k, v in args.items() if v)), writes=True,
                 gather="compact", target=target_size, name=name, overwrite=overwrite)
    return _run(src, dst, command="compact", map_job=job, formats=JOINS, move=replace,
                include=include, exclude=exclude, symlinks=symlinks, src_options=src_options,
                dst_options=dst_options, state_dir=state_dir, dry_run=dry_run,
                progress=progress, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


def unpack(
    src: str,
    dst: str,
    *,
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    dst_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Write every file of every tar archive (compressed or not) and zip archive under src to
    dst, under the archive's folder: a/b.tar's c/d.jpg to dst/a/c/d.jpg. Returns the run
    summary. An archive of any size streams through, its files written as they come; one of
    them over 1 GiB fails the archive, and what came before it is written. Run again, it leaves
    an archive it unpacked before, unchanged since, while the last file that archive wrote is
    still in dst: results.parquet, in the state directory, says which. Point state_dir at a new
    folder to unpack every archive again.
    """
    from rayferry.meta import MapJob
    from rayferry.shards import ARCHIVES

    job = MapJob("rayferry.shards:unpack", "fn://rayferry.shards.unpack", writes=True,
                 unpacks=True)
    return _run(src, dst, command="unpack", map_job=job, formats=ARCHIVES, include=include,
                exclude=exclude, symlinks=symlinks, src_options=src_options,
                dst_options=dst_options, state_dir=state_dir, dry_run=dry_run,
                progress=progress, min_size=min_size, max_size=max_size, min_age=min_age,
                max_age=max_age, files_from=files_from, max_cpus=max_cpus,
                max_connections=max_connections)


def _grouped(target_size: int, name: str, overwrite: str) -> None:
    if not 1 << 20 <= target_size <= GROUP:
        raise ValueError("target_size must be from 1 MiB to 1 GiB: an output is made in memory")
    if not name or "/" in name or name in (".", ".."):
        raise ValueError(f"name must be a file name's start, not {name!r}")
    if overwrite not in ("if-different", "never", "always"):
        raise ValueError(f"overwrite must be if-different, never or always, not {overwrite!r}")


def stage(
    src: str,
    dst: str,
    *,
    overwrite: str = "if-different",
    verify: str = "size",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    min_size: int = 0,
    max_size: int | None = None,
    min_age: float | None = None,
    max_age: float | None = None,
    files_from: Iterable[str] | None = None,
    symlinks: str = "follow",
    dry_run: bool = False,
    src_options: dict[str, str] | None = None,
    state_dir: str | None = None,
    max_cpus: float | None = None,
    max_connections: int | None = None,
) -> dict[str, Any]:
    """Copy everything under src that the filters select to the directory dst on every node of
    the cluster, each onto its own disk, and return a summary: each node's run summary under
    "nodes", by its IP address, and their totals. Each node reads all of it from src, in a copy
    of its own that uses that node alone: it lists its own disk, so a rerun copies only what a
    node lacks, and adapts to that node's network and disk. max_cpus and max_connections are a
    node's. A directory the nodes share, such as NFS, is refused: copy to it once, with
    transfer(). With state_dir, each node keeps its state in a folder of it named for its IP
    address; else in ~/.rayferry on the node.
    """
    import ray

    from rayferry import cluster
    from rayferry.meta import Spec
    from rayferry.roots import local_root

    root = local_root(Spec(_normalize(dst)))
    if root is None:
        raise ValueError(f"stage copies onto each node's own disk: {dst} is not a local directory")
    _check(False, False, {"overwrite": overwrite, "verify": verify, "symlinks": symlinks},
           {"max_cpus": max_cpus, "max_connections": max_connections, "min_size": min_size,
            "max_size": max_size, "min_age": min_age, "max_age": max_age, "max_delete": None})
    begun = time.monotonic()
    mode = cluster.connect()
    nodes = cluster.alive_nodes()
    names = {i: n.ip for i, n in nodes.items()}
    if len(set(names.values())) < len(names):  # nodes of one machine, as in a test
        names = {i: f"{n.ip} {i[:8]}" for i, n in nodes.items()}
    if not dry_run:
        _not_shared(nodes, names, root)
    options = {"overwrite": overwrite, "verify": verify, "include": include, "exclude": exclude,
               "min_size": min_size, "max_size": max_size, "min_age": min_age,
               "max_age": max_age, "files_from": None if files_from is None else list(files_from),
               "symlinks": symlinks, "dry_run": dry_run, "src_options": src_options,
               "max_cpus": max_cpus, "max_connections": max_connections}
    refs = {i: _on(i, _stage_on, src, dst, i, options,
                   state_dir and f"{state_dir.rstrip('/')}/{names[i].replace(' ', '-')}")
            for i in nodes}
    runs: dict[str, dict[str, Any]] = {}
    for i, ref in refs.items():
        try:
            runs[names[i]] = ray.get(ref)
        except Exception as exc:  # the node died, or its run could not start
            runs[names[i]] = {"status": "failed", "error": str(exc).strip().splitlines()[-1]}
    total = {k: sum(r.get(k, 0) for r in runs.values())
             for k in ("files", "bytes", "same", "failed", "files_planned", "bytes_planned")}
    done = runs and all(r["status"] == "complete" for r in runs.values())
    return {"status": "complete" if done else "partial", "seconds": round(
        time.monotonic() - begun, 2), "ray": mode, "dry_run": dry_run, **total, "nodes": runs}


def _on(node_id: str, fn: Callable[..., Any], *args: Any) -> Any:
    """fn on that node, holding none of its CPUs: a node's copy leaves them to its units."""
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    return ray.remote(num_cpus=0, max_retries=0)(fn).options(
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False)).remote(*args)


def _not_shared(nodes: dict[str, Any], names: dict[str, str], root: str) -> None:
    """Raise unless each node has a directory of its own at root: each writes a file there, then
    looks for the others'."""
    import ray

    token = os.urandom(6).hex()
    marks = {i: f".rayferry-stage-{token}-{n}" for n, i in enumerate(nodes)}
    try:
        made = dict(zip(nodes, ray.get([_on(i, _mark, root, marks[i]) for i in nodes]),
                        strict=True))
        if cannot := [f"{names[i]}: {why}" for i, why in made.items() if why]:
            raise ValueError(f"cannot write to {root} on every node: {'; '.join(cannot)}")
        seen = ray.get([_on(i, _seen, root, sorted(marks.values())) for i in nodes])
    finally:
        ray.get([_on(i, _mark, root, marks[i], False) for i in nodes])
    shared = sorted(names[i] for i, s in zip(nodes, seen, strict=True) if len(s) > 1)
    if shared:
        raise ValueError(f"{root} is one directory that nodes share ({', '.join(shared)} each "
                         "see another's files there): copy to it once with rayferry copy")


def _mark(root: str, name: str, make: bool = True) -> str:
    """Make, or remove, a file of this name in root: what went wrong, or ""."""
    path = os.path.join(root, name)
    try:
        if make:
            os.makedirs(root, exist_ok=True)
            with open(path, "x"):
                pass
        else:
            with contextlib.suppress(FileNotFoundError):
                os.remove(path)
    except OSError as exc:
        return str(exc)
    return ""


def _seen(root: str, names: list[str]) -> list[str]:
    return [n for n in names if os.path.exists(os.path.join(root, n))]


def _stage_on(src: str, dst: str, node_id: str, options: dict[str, Any],
              state_dir: str | None) -> dict[str, Any]:
    """One node's copy onto its own disk, by that node alone."""
    try:
        return _run(src, dst, only=node_id, state_dir=state_dir, **options)
    except TransferError as exc:
        return {**(exc.summary or {}), "status": "stopped", "error": str(exc)}


def _run(src: str, dst: str, *, command: str = "copy", checksum: bool = False,
         algos: tuple[str, ...] = (), restore_as: tuple[int, str] = (0, ""), move: bool = False,
         overwrite: str = "if-different",
         verify: str = "size", include: Sequence[str] = (), exclude: Sequence[str] = (),
         symlinks: str = "follow", server_side: str = "never", max_gbps: float | None = None,
         src_options: dict[str, str] | None = None, dst_options: dict[str, str] | None = None,
         state_dir: str | None = None, profile: str | None = None, dry_run: bool = False,
         abort_incomplete: bool = False,
         progress: Callable[[dict[str, Any]], None] | None = None, min_size: int = 0,
         max_size: int | None = None, min_age: float | None = None,
         max_age: float | None = None, files_from: Iterable[str] | None = None,
         max_cpus: float | None = None, mirror: bool = False, max_delete: int | None = None,
         max_connections: int | None = None, manifest: bool = False,
         map_job: Any = None, formats: tuple[str, ...] | None = None,
         only: str = "") -> dict[str, Any]:
    """transfer(), or another command: delete() lists src against an empty dst, then deletes
    it; check() and hash() write nothing but the run's state, which check keeps apart from
    copies'. hash() lists against an empty dst too."""
    from rayferry import cluster, sync
    from rayferry.backends import open_backend
    from rayferry.backends.base import redact
    from rayferry.dispatch import Dispatcher
    from rayferry.meta import FileMeta, Spec
    from rayferry.model import Model
    from rayferry.plan import make_route
    from rayferry.roots import local_root, may_be_one
    from rayferry.scan import ScanConfig, starts
    from rayferry.state import State, default_dir, hold
    from rayferry.worker import patiently

    begun = time.monotonic()
    purge, check, hashing, restoring, undoing = (
        command == c for c in ("delete", "check", "hash", "restore", "undelete"))
    mapping = command in ("map", "convert", "pack", "compact", "unpack")
    alone = mapping and bool(map_job.gather or map_job.unpacks)  # outputs of other names
    applying = mapping and not map_job.writes  # results alone, or a Lambda function
    reads = check or hashing or restoring or applying  # and writes nothing at the destination
    one_sided = purge or hashing or restoring or undoing or applying  # lists against nothing
    _check(move, mirror or purge, {"overwrite": overwrite, "verify": verify,
                                   "server_side": server_side, "symlinks": symlinks},
           {"max_cpus": max_cpus, "max_connections": max_connections, "max_gbps": max_gbps,
            "max_delete": max_delete, "min_size": min_size, "max_size": max_size,
            "min_age": min_age, "max_age": max_age})
    if mapping and overwrite == "if-size-differs":  # an output's size says nothing of its source
        raise ValueError(f"{command} redoes an output by its source's time: overwrite must be "
                         "if-different, never or always, not 'if-size-differs'")
    if move and str((dst_options or {}).get("fsync", "true")).lower() == "false":
        raise ValueError("fsync=false leaves what is written in the page cache, and this run "
                         "deletes each source once it is copied: a crash could lose both. Use "
                         "fsync=false with a copy or sync, which keep their sources")
    filters = _filters(include, exclude, min_size, max_size, min_age, max_age, files_from)
    folder = dst.endswith("/")
    src, dst = _normalize(src), _normalize(dst)
    src_opts = tuple(sorted({**(src_options or {}), "symlinks": symlinks}.items()))
    dst_opts = tuple(sorted((dst_options or {}).items()))
    # A mistake in an option or a name is found here, before Ray is looked for or started.
    source, target = open_backend(Spec(src, src_opts)), open_backend(Spec(dst, dst_opts))
    kind = source.stat_root()
    if kind == "missing" and undoing:  # all of it may have been deleted
        kind = "dir"
    if kind == "missing":
        raise TransferError(f"source not found: {redact(src)}")
    roots = _roots(src, dst, kind, folder or (
        kind == "file" and target.caps.dirs and target.stat_root() == "dir"))
    if mirror and roots.single:
        raise ValueError("mirror needs a source directory, not a single file")
    if (one_sided or mapping) and roots.single:
        raise ValueError(f"{command} takes a directory or a prefix, not a single file")
    if undoing and not source.caps.undeletes:
        raise ValueError("undelete works on S3 with versioning, and on Google Cloud Storage and "
                         "Azure with soft delete: other stores keep nothing deleted")
    if restoring and not source.caps.restores:
        raise ValueError("restore works on Amazon S3 and Azure Blob Storage: other stores keep "
                         "nothing archived out of reach")
    if command == "rewrite" and not (target.network and target.can_copy_from(source)):
        raise ValueError(STORES_THAT_COPY)
    # S3 says where each bucket is while Ray connects. From a driver in another region the
    # question is redirected, which took a quarter of a second each.
    with ThreadPoolExecutor(2) as pool:
        told = [pool.submit(_with_region, *each) for each in (
            (source, src_opts), (target, dst_opts))]
        mode = cluster.connect()
    started = _start_probes(only)
    held: IO[str] | None = None
    markers: cluster.Markers | None = None
    leaving: SystemExit | None = None
    try:
        for node_id in started[0]:  # a worker process each, for the node's first unit
            cluster.warm(node_id)
        if mapping and callable(map_job.fn):  # once, for every unit to fetch
            import ray

            map_job = replace(map_job, fn=ray.put(map_job.fn), run=os.urandom(8).hex())
        elif mapping:
            map_job = replace(map_job, run=os.urandom(8).hex())
        given = dst_opts  # what shapes an upload: a region found here does not, so none is redone
        src_opts, dst_opts = (found.result() for found in told)
        src_spec, dst_spec = Spec(roots.src, src_opts), Spec(roots.dst, dst_opts)
        source, target = open_backend(src_spec), open_backend(dst_spec)
        where = Spec(_normalize(state_dir) if state_dir else default_dir(src_spec, dst_spec) + (
            "-check" if check else ""))
        own = {"state directory": open_backend(where)}
        if profile:
            own["profile"] = open_backend(Spec(_normalize(profile)))
        skip, reserved = _overlaps(source, target, own, mirror, itself=command == "rewrite")
        if dry_run and (move or mirror) and may_be_one(source, target):
            log.warning("source and destination may be one bucket under two names. A real run "
                        "checks that first, but a dry run writes nothing, so it cannot")
        if not (dry_run or reads):
            target.mkdir("")
        held, markers = None if dry_run else hold(where), cluster.Markers(
            write=not (dry_run or reads))
        # A map's run is resumed only by the same job: another would take what it did for done.
        job = {"job": repr((command, map_job.fn if isinstance(map_job.fn, str) else (
            map_job.endpoint), map_job.args, map_job.suffix, map_job.swap, map_job.split,
            map_job.gather, map_job.target, map_job.name, map_job.handler))} if mapping else {}
        state = State(where, redact(roots.src), redact(roots.dst),
                      {"overwrite": overwrite, "verify": verify, "move": move, **job}, dry_run,
                      (source.endpoint, target.endpoint), given)
        if mapping and not (state.resumed or (state.again and map_job.unpacks) or dry_run):
            state.write_parquet("results.parquet", b"")  # an earlier run's: not what this did
        model = Model()
        if learned := state.read_json("profile.json", vital=False):
            model.load_json(learned)
        if profile and os.path.exists(profile):
            with open(profile) as f:
                model.load_json(json.load(f))
        route = make_route(source, target, move, server_side)
        if reads and not mapping:
            route = replace(route, job=command, algos=algos, restore=restore_as)
        if purge:
            route = replace(route, job="delete")
        if mapping:
            route = replace(route, job="lambda" if map_job.invoked else (
                "map" if map_job.writes else "apply"), map=map_job)
            if map_job.invoked:  # its invocations are the requests to pace
                route = replace(route, dst_ep=map_job.endpoint, dst_net=True)
        dst_posix = local_root(dst_spec) is not None
        key_prefix = roots.dst if dst_posix else target.prefix
        cfg = ScanConfig(
            overwrite=overwrite, run_start=state.start, resumed=state.resumed, skip=skip,
            reserved=reserved, single=roots.single, dry_run=dry_run, move=move,
            mirror=mirror, purge=purge, check=check, checksum=checksum, restore=restoring,
            outputs=(map_job.suffix, map_job.swap, map_job.split) if mapping and (
                map_job.writes and not alone) else None,
            formats=formats, alone=alone,
            keep_class=(dst_options or {}).get("storage_class", "").lower() if (
                command == "rewrite" and set(dst_options or {}) == {"storage_class"}) else "",
            dst_dirs=target.caps.dirs, max_key=target.caps.key_limit,
            kept_times=target.caps.dirs and bool(getattr(target, "keep_mtime", False)),
            dst_prefix_bytes=len(key_prefix.encode("utf-8", "surrogateescape")) + 1,
            max_object=target.caps.max_object,
            **filters)
        work = starts(source, cfg)
        src_spec, dst_spec = markers.stamp(src_spec), markers.stamp(dst_spec)
        source, target = open_backend(src_spec), open_backend(dst_spec)
        # Between object stores nothing in the listing waits on preflight: list meanwhile.
        early: list[Any] = [_list_first(started[1], src_spec, dst_spec, work[0], cfg)] if (
            source.caps.seekable and not dst_posix and len(work) == 1 and not (
                purge or undoing)) else []
        samples = () if dry_run or purge or undoing or reads or not source.network else (
            _samples(source, cfg))
        imports = map_job.fn if mapping and isinstance(map_job.fn, str) and (
            not map_job.remote) else ""
        found = _preflight(src_spec, dst_spec, not (dry_run or purge or undoing or reads),
                           samples, move or mirror, gone=undoing, imports=imports, only=only,
                           started=started)
        if dst_posix:
            cfg = replace(cfg, case_insensitive=any(
                pf.case_insensitive for _, _, pf in found.values()))
            work = starts(source, cfg)
        # Where the store checks what it is sent, send what it needs to: that costs little.
        crc = verify == "checksum" or (target.caps.always_crc and not route.copy)
        disp = Dispatcher(source, target, route, cfg, state, model, crc, move,
                          max_gbps * 1.25e8 if max_gbps else None, progress, max_cpus,
                          max_connections, samples, manifest)
        disp.phases["start"] = disp.started - begun
        disp.gone, disp.imports, disp.only = undoing, imports, only  # for nodes that join later
        if early:
            disp.listing.adopt(zip(work, early, strict=True))
        try:
            problems = disp.add_nodes(found)
            for problem in problems:
                log.warning("%s", problem)
            if disp.stopping:
                raise TransferError(disp.stopping)
            if not disp.nodes:
                raise TransferError("no node passed preflight: " + "; ".join(
                    problems or ["none answered"]))
            if purge and (max_delete is not None or dry_run):  # the whole listing first
                sync.purge(disp, max_delete)
            elif undoing:
                sync.undelete(disp)
            else:
                disp.run([] if early else work)
            if (mirror or check) and not disp.stopping:
                sync.mirror(disp, max_delete, check)
            if not disp.stopping:  # else there may be more that was never listed
                disp.listing.report_unseen()
            disp.tell(last=True)
        except KeyboardInterrupt:
            disp.stopping = "interrupted"
        except SystemExit as exc:  # what Ray makes of SIGTERM: record the run, then go
            disp.stopping, leaving = "terminated", exc
        finally:
            disp.close()
        if hashing:
            state.write_parquet("hashes.parquet", disp.plan.hashes.parquet())
        if mapping and not dry_run:
            state.write_parquet("results.parquet", disp.plan.report(bool(disp.stopping)))
        if command == "pack" and not dry_run and (index := disp.plan.index.parquet()):
            patiently(target, target.write, "index.parquet", index, {},
                      FileMeta("index.parquet", len(index)), False, None)
        summary = _finish(disp, state, model, target, profile, abort_incomplete, dry_run,
                          ray=mode, route=route.name if command == "copy" else command)
    except BaseException:  # before a dispatcher had them, nothing else stops the probes
        cluster.stop(started[1].values())
        raise
    finally:
        if markers is not None:
            markers.close()
        if held is not None:
            held.close()
    if disp.stopping:
        error = TransferError(f"stopped: {summary['stopped']}. Re-run the same command to resume",
                              summary)
        if leaving is None:
            raise error
        log.warning("%s", error)
        raise leaving from error
    return summary


MODES = {"overwrite": ("if-different", "if-size-differs", "never", "always"),
         "verify": ("size", "checksum"), "server_side": ("auto", "never", "always"),
         "symlinks": ("follow", "skip")}


def _check(move: bool, mirror: bool, modes: dict[str, str],
           limits: dict[str, float | None]) -> None:
    """Refuse options that make no sense. Most would have been taken for the default."""
    for name, chosen in modes.items():
        if chosen not in MODES[name]:
            *most, last = MODES[name]
            raise ValueError(f"{name} must be {', '.join(most)} or {last}, not {chosen!r}")
    for name, value in limits.items():
        if value is None:
            continue
        if name == "max_gbps":
            fits, what = value > 0, "more than 0"
        elif name in ("max_cpus", "max_connections"):  # a listing takes one
            fits, what = value >= 1, "at least 1"
        else:
            fits, what = value >= 0, "at least 0"
        if not fits or value == math.inf:  # nan is none of these
            raise ValueError(f"{name} must be a finite number, {what}, not {value:g}")
    for what in ("size", "age"):
        low, high = limits[f"min_{what}"], limits[f"max_{what}"]
        if low is not None and high is not None and low > high:
            raise ValueError(f"min_{what} is more than max_{what}: no file could be copied")
    if mirror and move:
        raise ValueError("mirror applies to a copy: a move leaves no source to mirror")
    if limits["max_delete"] is not None and not mirror:
        raise ValueError("max_delete needs mirror: nothing else deletes at the destination")


def _filters(include: Sequence[str], exclude: Sequence[str], min_size: int,
             max_size: int | None, min_age: float | None, max_age: float | None,
             files_from: Iterable[str] | None) -> dict[str, Any]:
    """The scan's file filters: ages become modification-time bounds from now."""
    if isinstance(files_from, str):
        raise ValueError("files_from takes the paths themselves, not the name of a file")
    now = time.time()
    files = None if files_from is None else frozenset(
        p.lstrip("/").removeprefix("./") for p in files_from if p)
    include, exclude = ((g,) if isinstance(g, str) else tuple(g) for g in (include, exclude))
    return {
        "include": include, "exclude": exclude, "min_size": min_size,
        "max_size": max_size, "modified_after": now - max_age if max_age is not None else 0.0,
        "modified_before": now - min_age if min_age is not None else None,
        "files": files, "folders": None if files is None else frozenset(
            rel[:i] for rel in files for i, c in enumerate(rel) if c == "/"),
    }


def _samples(source: Any, cfg: Any) -> tuple[Any, ...]:
    """A few of the files to copy, for each node to try to read before it gets any work."""
    from rayferry.scan import fits, wanted
    from rayferry.worker import patiently

    if cfg.single:
        found = [patiently(source, source.head, cfg.single)]
    else:
        found = patiently(source, source.peek)
    files = [f for f in found if f and f.size and not f.special and not f.rel.endswith("/")
             and wanted(f.rel, cfg) and fits(f, cfg)]
    apart = {0, len(files) // 2, len(files) - 1}  # one folder may be closed to us, not the rest
    return tuple(files[i] for i in sorted(apart)) if files else ()


def _list_first(probes: dict[str, Any], src: Any, dst: Any, work: Any, cfg: Any) -> Any:
    """The first page of the listing, by a node's probe, whose process runs already; without
    one, by a task. As a task's would, its result comes back as two references."""
    from rayferry.scan import scan_task

    probe = next(iter(probes.values()), None)
    if probe is None:
        return scan_task.remote(src, dst, work, cfg)
    return probe.scan.options(num_returns=2).remote(src, dst, work, cfg)


def _start_probes(only: str = "") -> tuple[dict[str, Any], dict[str, Any]]:
    """The nodes, and a probe started on each. A probe's process takes about a second to
    start: a run starts them once Ray is there, and they start while it gets ready."""
    from rayferry import cluster

    nodes = cluster.alive_nodes(only)
    return nodes, {i: cluster.start_probe(i) for i in nodes}


def _preflight(src: Any, dst: Any, write: bool, samples: tuple[Any, ...] = (),
               deletes: bool = False, gone: bool = False, imports: str = "",
               only: str = "", started: tuple[dict[str, Any], dict[str, Any]] | None = None,
               ) -> dict[str, Any]:
    """Check every node in parallel; nodes that do not answer in time are left out. started:
    the nodes and their probes, from _start_probes."""
    import ray

    from rayferry import cluster

    nodes, probes = started or _start_probes(only)
    refs = {i: p.preflight.remote(src, dst, write, samples, deletes, gone, imports)
            for i, p in probes.items()}
    ready = set(ray.wait(list(refs.values()), num_returns=len(refs),
                         timeout=cluster.PREFLIGHT_TIMEOUT)[0]) if refs else set()
    found = {i: cluster.checked(nodes[i], probes[i], r if r in ready else None)
             for i, r in refs.items()}
    return {i: (nodes[i], probes[i], pf) for i, pf in found.items() if pf is not None}


def _finish(disp: Any, state: Any, model: Any, target: Any, profile: str | None,
            abort_incomplete: bool, dry_run: bool, **extra: Any) -> dict[str, Any]:
    from rayferry.backends.base import redact

    complete = not disp.stopping and disp.plan.empty()
    if abort_incomplete and not complete and not dry_run:
        for rel, upload in list(state.uploads.items()):
            state.aborting(rel, upload["upload_id"])
            state.upload_closed(rel)
        for upload_id, rel in list(state.aborts.items()):
            try:
                target.mpu_abort(rel, upload_id)
                state.aborted(upload_id)
            except Exception as exc:
                log.warning("could not abort the upload of %s: %s", rel, exc)
    summary = disp.summary(dry_run=dry_run, attempt=state.run["attempt"],
                           state_dir=redact(state.store.spec.uri), **extra)
    begun = time.monotonic()
    disp.ledger.save()
    state.write_json("profile.json", model.to_json())
    if profile and not dry_run:
        with open(profile, "w") as f:
            json.dump(model.to_json(), f)
    summary["phases"]["save"] = round(time.monotonic() - begun, 2)
    state.finish(summary, complete and not dry_run)
    return summary
