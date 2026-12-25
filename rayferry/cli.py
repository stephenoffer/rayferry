"""The command line: rayferry copy, move, sync, stage, scan and each other bulk command."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import re
import sys
import time
from typing import IO, Any, NoReturn

from rayferry import (
    ALGOS,
    TIERS,
    TransferError,
    __version__,
    check,
    compact,
    config,
    convert,
    delete,
    hashes,
    pack,
    restore,
    rewrite,
    stage,
    transfer,
    undelete,
    unpack,
)
from rayferry import map as map_files
from rayferry.completion import SHELLS, script
from rayferry.formats import TARGETS
from rayferry.meta import WORKER_LOGS

GB = 1e9
SIZES = {"": 1, "b": 1, "k": 1 << 10, "m": 1 << 20, "g": 1 << 30, "t": 1 << 40, "p": 1 << 50}
SECONDS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 7 * 86400}


def size(text: str) -> int:
    """Bytes from 512, 64K, 1.5G or 10MiB: binary units, as rclone uses."""
    m = re.fullmatch(r"\s*([\d.]+)\s*([kmgtp]?)(i?b)?\s*", text, re.IGNORECASE)
    if not m:
        raise argparse.ArgumentTypeError(f"not a size: {text!r} (try 512, 64K, 1.5G)")
    return int(float(m[1]) * SIZES[m[2].lower()])


def duration(text: str) -> float:
    """Seconds from 90, 30s, 15m, 2h, 7d or 1w."""
    m = re.fullmatch(r"\s*([\d.]+)\s*([smhdw]?)\s*", text, re.IGNORECASE)
    if not m:
        raise argparse.ArgumentTypeError(f"not a duration: {text!r} (try 30s, 15m, 7d)")
    return float(m[1]) * SECONDS[m[2].lower()]


def pair(text: str) -> tuple[str, str]:
    key, sep, value = text.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"not KEY=VALUE: {text!r}")
    return key, value


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="rayferry", description=__doc__)
    p.add_argument("--version", action="version", version=f"rayferry {__version__}")
    sub = p.add_subparsers(dest="command", required=True)
    scan = sub.add_parser("scan", help="list SRC and report what a copy would move")
    scan.add_argument("src")
    helps = {"copy": "copy everything under SRC to DST", "move": "move everything under SRC "
             "to DST", "sync": "copy, then delete what DST has and SRC lacks"}
    for name, text in helps.items():
        c = sub.add_parser(name, help=text)
        c.add_argument("src")
        c.add_argument("dst")
        c.add_argument("--overwrite",
                       choices=("never", "if-different", "if-size-differs", "always"),
                       default="if-different",
                       help="replace a file DST has: if-different (its size or checksum "
                       "differs, or, without checksums, SRC is newer), if-size-differs (only "
                       "its size), never, or always (default: %(default)s)")
        c.add_argument("--verify", choices=("size", "checksum"), default="size",
                       help="check each file by size, or also by a CRC32C of every byte read "
                       "(default: %(default)s)")
        c.add_argument("--server-side", choices=("auto", "never", "always"), default="auto",
                       help="copy inside the store when both ends are in one: auto (where that "
                       "is faster), always, or never (default: %(default)s)")
        c.add_argument("--max-gbps", type=float, help="cap on total bandwidth, Gbit/s")
        c.add_argument("--state-dir", help="where run state goes (a path or URI)")
        c.add_argument("--perf-profile", metavar="FILE",
                       help="load what an earlier run learned about speeds from FILE, and save "
                       "the update there")
        c.add_argument("--profile", metavar="FILE",
                       help="the same as --perf-profile for now; a later release makes it choose "
                       "the AWS credentials profile, as aws and s5cmd do")
        c.add_argument("--dry-run", action="store_true", help="scan and report, copy nothing")
        c.add_argument("--abort-incomplete", action="store_true",
                       help="abort open multipart uploads if the run stops early")
        c.add_argument("--dst-opt", type=pair, action="append", default=[],
                       metavar="KEY=VALUE", help="an option for the destination store")
        c.add_argument("--max-cpus", type=float,
                       help="most Ray CPUs to hold across the cluster (default: all free)")
        c.add_argument("--max-connections", type=int, metavar="N",
                       help="most connections to copy with across the cluster")
        c.add_argument("--manifest", action="store_true",
                       help="list every file copied in copied-*.parquet in the state directory, "
                       "or with --dry-run every file it would copy, in planned-*.parquet")
        if name == "sync":
            c.add_argument("--max-delete", type=int, metavar="N",
                           help="delete nothing if the mirror would delete more than N files")
    k = sub.add_parser("check", help="compare SRC with DST: what is missing, different or extra")
    k.add_argument("src")
    k.add_argument("dst")
    k.add_argument("--checksum", action="store_true",
                   help="read files alike by size at both ends, and compare their CRC32C")
    k.add_argument("--dst-opt", type=pair, action="append", default=[], metavar="KEY=VALUE",
                   help="an option for the destination store")
    h = sub.add_parser("hash", help="digest every file under URI into hashes.parquet")
    h.add_argument("uri")
    h.add_argument("--algo", default="crc32c", metavar="A,B",
                   help=f"digests to make: any of {', '.join(ALGOS)}; or none, to only list "
                        "(default: crc32c)")
    w = sub.add_parser("rewrite", help="copy every object under URI onto itself, with --set")
    w.add_argument("uri")
    w.add_argument("--set", type=pair, action="append", default=[], metavar="KEY=VALUE",
                   help="what to change, as --dst-opt takes it: storage_class, sse, kms_key_id, "
                        "acl (S3); storage_class, kms_key (GCS)")
    w.add_argument("--dry-run", action="store_true", help="list and count, change nothing")
    r = sub.add_parser("restore", help="ask for the archived objects under URI to be readable")
    r.add_argument("uri")
    r.add_argument("--days", type=int, default=7,
                   help="how long S3 keeps each readable copy (default: 7)")
    r.add_argument("--tier", choices=TIERS, default="bulk",
                   help="how fast, and so how dear: bulk takes up to two days (default: bulk)")
    r.add_argument("--dry-run", action="store_true", help="list and count, ask for nothing")
    u = sub.add_parser("undelete", help="bring back what was deleted under URI (--max-age: "
                       "deleted since)")
    u.add_argument("uri")
    u.add_argument("--dry-run", action="store_true", help="list and count, bring back nothing")
    m = sub.add_parser("map", help="give every file under SRC to a Python function, or every "
                       "S3 object to an AWS Lambda function, on Lambda or here")
    m.add_argument("src")
    m.add_argument("dst", nargs="?", help="where the bytes the function returns are written")
    how = m.add_mutually_exclusive_group(required=True)
    how.add_argument("--fn", metavar="MODULE:FUNCTION",
                     help="a function every node can import, called fn(data, meta, **args)")
    how.add_argument("--lambda", dest="lambda_function", metavar="ARN|MODULE:FUNCTION",
                     help="a Lambda function, invoked with the event S3 Batch Operations sends; "
                          "or its handler, which every node can import, run here with it")
    m.add_argument("--arg", type=pair, action="append", default=[], metavar="KEY=VALUE",
                   help="a keyword argument for the function; a Lambda's userArguments")
    m.add_argument("--suffix", default="", help="added to each output's name")
    m.add_argument("--replace-extension", action="store_true",
                   help="the suffix takes the place of each name's extension (a.csv.gz, "
                        "--suffix .parquet: a.parquet)")
    m.add_argument("--overwrite", choices=("never", "if-different", "always"),
                   default="if-different",
                   help="if-different: redo only files changed since their output was written")
    m.add_argument("--dst-opt", type=pair, action="append", default=[], metavar="KEY=VALUE",
                   help="an option for the destination store")
    m.add_argument("--dry-run", action="store_true", help="list and count, run nothing")
    v = sub.add_parser("convert", help="convert every table, compressed file or image under SRC "
                       "into DST: one output each")
    v.add_argument("src")
    v.add_argument("dst")
    v.add_argument("--to", required=True, choices=TARGETS, metavar="FORMAT",
                   help=f"one of {', '.join(TARGETS)}")
    v.add_argument("--compression", default="",
                   help="inside Parquet, ORC or Arrow; around CSV, TSV or JSON Lines")
    v.add_argument("--level", type=int, help="the compression's level; an image's quality, 1-100")
    v.add_argument("--row-group-size", type=int, metavar="ROWS", help="rows a Parquet row group")
    v.add_argument("--max-side", type=int, metavar="PX",
                   help="shrink images to at most this many pixels a side, in proportion")
    v.add_argument("--split-size", type=size, default=256 << 20, metavar="SIZE",
                   help="convert line files over this size in parts of it, side by side "
                        "(default: 256M)")
    v.add_argument("--overwrite", choices=("never", "if-different", "always"),
                   default="if-different",
                   help="if-different: convert only files changed since their output was written")
    v.add_argument("--dst-opt", type=pair, action="append", default=[], metavar="KEY=VALUE",
                   help="an option for the destination store")
    v.add_argument("--dry-run", action="store_true", help="list and count, convert nothing")
    pk = sub.add_parser("pack", help="pack every file under SRC into tar shards in DST, as "
                        "WebDataset reads them")
    cp = sub.add_parser("compact", help="join the files of each folder under SRC into fewer, "
                        "larger ones in DST")
    for c in (pk, cp):
        c.add_argument("src")
        c.add_argument("dst")
        c.add_argument("--target-size", type=size, default=1 << 30, metavar="SIZE",
                       help="end an output once it holds this much (default: 1G; at most 1G)")
        c.add_argument("--overwrite", choices=("never", "if-different", "always"),
                       default="if-different",
                       help="if-different: write only outputs that are missing or older than "
                            "one of their files (compact: whose files changed)")
        c.add_argument("--dst-opt", type=pair, action="append", default=[], metavar="KEY=VALUE",
                       help="an option for the destination store")
        c.add_argument("--dry-run", action="store_true", help="list and count, write nothing")
    pk.add_argument("--name", default="shard", help="shards are NAME-000000.tar and on")
    cp.add_argument("--name", default="part", help="outputs are NAME-00000 and on, in each "
                    "folder, with their files' extensions")
    cp.add_argument("--compression", default="", help="inside the Parquet files made")
    cp.add_argument("--level", type=int, help="the compression's level")
    cp.add_argument("--replace", action="store_true",
                    help="delete each file from SRC once its output is written")
    un = sub.add_parser("unpack", help="write every file of every tar or zip archive under SRC "
                        "to DST")
    un.add_argument("src")
    un.add_argument("dst")
    un.add_argument("--dst-opt", type=pair, action="append", default=[], metavar="KEY=VALUE",
                    help="an option for the destination store")
    un.add_argument("--dry-run", action="store_true", help="list and count, write nothing")
    st = sub.add_parser("stage", help="copy everything under SRC to the directory DST on every "
                        "node, each onto its own disk")
    st.add_argument("src")
    st.add_argument("dst")
    st.add_argument("--overwrite",
                    choices=("never", "if-different", "if-size-differs", "always"),
                    default="if-different", help="as for copy (default: %(default)s)")
    st.add_argument("--verify", choices=("size", "checksum"), default="size",
                    help="as for copy (default: %(default)s)")
    st.add_argument("--dry-run", action="store_true", help="list and count, copy nothing")
    st.add_argument("--state-dir", help="where each node's state goes, in a folder named for it")
    st.add_argument("--max-cpus", type=float, help="most Ray CPUs to hold on each node")
    st.add_argument("--max-connections", type=int, metavar="N",
                    help="most connections to copy with from each node")
    d = sub.add_parser("delete", help="delete everything under URI that the filters select")
    d.add_argument("uri")
    d.add_argument("--max-delete", type=int, metavar="N",
                   help="list everything first, and delete nothing if there are more than "
                   "N files")
    d.add_argument("--dry-run", action="store_true", help="list and count, delete nothing")
    for c in (k, h, w, r, u, m, v, pk, cp, un, d):
        c.add_argument("--state-dir", help="where run state goes (a path or URI)")
        c.add_argument("--max-cpus", type=float,
                       help="most Ray CPUs to hold across the cluster (default: all free)")
        c.add_argument("--max-connections", type=int, metavar="N",
                       help="most connections to use across the cluster")
    for name, c in sub.choices.items():
        c.add_argument("--include", action="append", default=[], metavar="GLOB",
                       help="only paths that match; repeat it for several patterns")
        c.add_argument("--exclude", action="append", default=[], metavar="GLOB",
                       help="skip paths that match; repeatable, and it wins over --include")
        if name not in ("delete", "rewrite", "restore", "undelete"):  # a link leads elsewhere
            c.add_argument("--symlinks", choices=("follow", "skip"), default="follow",
                           help="follow links to files, or skip every link; links to folders "
                           "are never followed (default: %(default)s)")
        c.add_argument("--min-size", type=size, default=0, help="skip smaller files (64K, 1G)")
        c.add_argument("--max-size", type=size, help="skip larger files")
        c.add_argument("--min-age", type=duration, help="skip files modified more recently (15m)")
        c.add_argument("--max-age", type=duration, help="skip files modified longer ago (7d)")
        c.add_argument("--files-from", type=argparse.FileType("r"), metavar="FILE",
                       help="copy only the paths listed, one per line, relative to SRC (- reads "
                            "stdin; # starts a comment)")
        c.add_argument("--src-opt", type=pair, action="append", default=[],
                       metavar="KEY=VALUE", help="an option for the source store")
        c.add_argument("--json-progress", action="store_true",
                       help="one line of JSON per second on stdout, and the summary as the last")
        c.add_argument("-q", "--quiet", action="store_true", help="no progress lines")
        c.add_argument("-v", "--verbose", action="count", default=0,
                       help="log what the controller does every 30 seconds and each estimate it "
                       "lowers; -vv also shows what the Ray workers print and log")
        c.add_argument("--log-file", metavar="PATH", help="also append the log to PATH")
    done = sub.add_parser("completion", help="print shell completion: eval \"$(rayferry "
                          "completion bash)\", or zsh, or rayferry completion fish | source")
    done.add_argument("shell", choices=SHELLS)
    return p


class Progress:
    def __init__(self, as_json: bool, out: IO[str]) -> None:
        self.as_json, self.out, self.last, self.files = as_json, out, 0.0, 0

    def __call__(self, p: dict[str, Any]) -> None:
        if self.as_json:
            print(json.dumps({"event": "progress", **p}), file=self.out, flush=True)
            return
        now = time.monotonic()
        if now - self.last < 5.0:
            return
        files_per_s = (p["files"] - self.files) / (now - self.last) if self.last else 0.0
        self.last, self.files = now, p["files"]
        print(f"[{p['t']:7.0f}s] {p['files']:,}/{p['files_planned']:,} files  "
              f"{(p['bytes'] + p['bytes_resumed']) / GB:,.1f}/{p['bytes_planned'] / GB:,.1f} GB  "
              f"{p['bytes_per_s'] / GB:.2f} GB/s  {files_per_s:,.0f} files/s  "
              f"same {p['same']:,}  failed {p['failed']:,}"
              + (f"  removed {p['removed']:,}" if p["removed"] else "")
              + (f"  deleted {p['deleted']:,}" if p["deleted"] else "") + eta(p, files_per_s),
              file=sys.stderr, flush=True)


def eta(p: dict[str, Any], files_per_s: float) -> str:
    """Time left at the current rates: whichever of bytes and files will take longer, since
    a run of many small files can have its bytes done long before its files."""
    if p["listing"]:  # and nobody knows how much there is
        return "  still listing"
    left = [(p[f"{k}_planned"] - done) / rate for k, done, rate in
            (("bytes", p["bytes"] + p["bytes_resumed"], p["bytes_per_s"]),
             ("files", p["files"], files_per_s)) if rate > 0]
    if not left or p["files"] >= p["files_planned"]:
        return ""
    seconds = max(left)
    return f"  ~{seconds / 60:.0f} min left" if seconds >= 90 else f"  ~{seconds:.0f} s left"


def main(argv: list[str] | None = None) -> int:
    """Run the command. Only its JSON reaches stdout: for the run, file descriptor 1 points at
    stderr, so whatever else writes there (a native library, Ray) cannot break `| jq`."""
    sys.stdout.flush()
    saved = os.dup(1)
    os.dup2(2, 1)
    try:  # and Python-level writes, wherever sys.stdout points (pytest, an embedding host)
        with os.fdopen(os.dup(saved), "w") as out, contextlib.redirect_stdout(sys.stderr):
            return _main(argv, out)
    finally:
        sys.stdout.flush()
        os.dup2(saved, 1)
        os.close(saved)


def entry() -> NoReturn:
    """The rayferry command: main(), then out. A driver that joined a running cluster leaves
    at once, its output flushed: Ray ends a job's workers and probes once its driver is gone,
    as it does for any driver, and its own shutdown and Python's of pyarrow, boto3 and Ray
    took 0.85 s more of every run. Ray started here is stopped by that shutdown, so it has it;
    and through Ray Client (RAY_ADDRESS=ray://...) the server would hold a client that just
    went, and what it runs, for a reconnect."""
    code = main()
    ray = sys.modules.get("ray")
    cluster = sys.modules.get("rayferry.cluster")
    if ray is None or cluster is None or not ray.is_initialized() or cluster.started_here:
        sys.exit(code)
    from ray.util.client import ray as client

    if client.is_connected():
        sys.exit(code)
    for handler in logging.getLogger().handlers:  # a --log-file's
        handler.flush()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def _main(argv: list[str] | None, out: IO[str]) -> int:
    args = _parser().parse_args(argv)
    if args.command == "completion":  # none of the options below are its
        out.write(script(_parser(), args.shell))
        return 0
    shape = "%(asctime)s %(levelname)s %(message)s"
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING, format=shape)
    if args.log_file:  # not through basicConfig: it does nothing once the log has a handler
        to_file = logging.FileHandler(args.log_file)
        to_file.setFormatter(logging.Formatter(shape))
        logging.getLogger().addHandler(to_file)
    if args.verbose > 1:
        os.environ[WORKER_LOGS] = "1"
    if getattr(args, "profile", None):  # aws and s5cmd take --profile for credentials
        if args.perf_profile:
            print("rayferry: give --perf-profile alone, not --profile with it", file=sys.stderr)
            return 2
        print("rayferry: --profile will choose the AWS credentials profile in a later release. "
              "For a speed profile use --perf-profile FILE, and for credentials --src-opt or "
              "--dst-opt profile=NAME", file=sys.stderr)
    try:  # NAME:PATH, a store named in the config file: before any option is read
        named = config.stores()
    except ValueError as exc:
        print(f"rayferry: {exc}", file=sys.stderr)
        return 2
    for side in ("src", "dst"):
        if (where := getattr(args, side, None)) is not None:
            uri, options = config.resolve(where, named)
            setattr(args, side, uri)
            if hasattr(args, f"{side}_opt"):  # those given here win
                setattr(args, f"{side}_opt", [*options.items(), *getattr(args, f"{side}_opt")])
    files = None
    if args.files_from:
        with args.files_from as f:
            lines = (line.strip() for line in f.read().split("\n"))
            files = [line for line in lines if line and not line.startswith("#")]
    common: dict[str, Any] = {
        "include": args.include, "exclude": args.exclude, "src_options": dict(args.src_opt),
        "min_size": args.min_size, "max_size": args.max_size, "min_age": args.min_age,
        "max_age": args.max_age, "files_from": files,
        "progress": None if args.quiet and not args.json_progress else Progress(
            args.json_progress, out),
    }

    def report(summary: dict[str, Any]) -> None:
        if not args.quiet:
            print(describe(summary, args.command), file=sys.stderr)
        print(json.dumps({"event": "summary", **summary}) if args.json_progress
              else json.dumps(summary, indent=1), file=out, flush=True)

    try:
        if args.command == "check":
            summary = check(args.src, args.dst, checksum=args.checksum, symlinks=args.symlinks,
                            dst_options=dict(args.dst_opt), state_dir=args.state_dir,
                            max_cpus=args.max_cpus, max_connections=args.max_connections,
                            **common)
        elif args.command == "hash":
            algos = [] if args.algo == "none" else args.algo.split(",")
            summary = hashes(args.uri, algos=algos, symlinks=args.symlinks,
                             state_dir=args.state_dir, max_cpus=args.max_cpus,
                             max_connections=args.max_connections, **common)
        elif args.command == "rewrite":
            summary = rewrite(args.uri, options=dict(args.set), dry_run=args.dry_run,
                              state_dir=args.state_dir, max_cpus=args.max_cpus,
                              max_connections=args.max_connections, **common)
        elif args.command == "restore":
            summary = restore(args.uri, days=args.days, tier=args.tier, dry_run=args.dry_run,
                              state_dir=args.state_dir, max_cpus=args.max_cpus,
                              max_connections=args.max_connections, **common)
        elif args.command == "undelete":
            summary = undelete(args.uri, dry_run=args.dry_run, state_dir=args.state_dir,
                               max_cpus=args.max_cpus, max_connections=args.max_connections,
                               **common)
        elif args.command == "map":
            summary = map_files(
                args.src, args.dst, fn=args.fn, lambda_function=args.lambda_function,
                args=dict(args.arg), suffix=args.suffix,
                replace_extension=args.replace_extension, overwrite=args.overwrite,
                symlinks=args.symlinks, dry_run=args.dry_run, dst_options=dict(args.dst_opt),
                state_dir=args.state_dir, max_cpus=args.max_cpus,
                max_connections=args.max_connections, **common)
        elif args.command == "convert":
            summary = convert(
                args.src, args.dst, to=args.to, compression=args.compression, level=args.level,
                row_group_size=args.row_group_size, max_side=args.max_side,
                split_size=args.split_size, overwrite=args.overwrite, symlinks=args.symlinks,
                dry_run=args.dry_run, dst_options=dict(args.dst_opt), state_dir=args.state_dir,
                max_cpus=args.max_cpus, max_connections=args.max_connections, **common)
        elif args.command in ("pack", "compact"):
            more = {"name": args.name} if args.command == "pack" else {
                "name": args.name, "compression": args.compression, "level": args.level,
                "replace": args.replace}
            summary = (pack if args.command == "pack" else compact)(
                args.src, args.dst, target_size=args.target_size, overwrite=args.overwrite,
                symlinks=args.symlinks, dry_run=args.dry_run, dst_options=dict(args.dst_opt),
                state_dir=args.state_dir, max_cpus=args.max_cpus,
                max_connections=args.max_connections, **more, **common)
        elif args.command == "unpack":
            summary = unpack(args.src, args.dst, symlinks=args.symlinks, dry_run=args.dry_run,
                             dst_options=dict(args.dst_opt), state_dir=args.state_dir,
                             max_cpus=args.max_cpus, max_connections=args.max_connections,
                             **common)
        elif args.command == "stage":  # each node's copy reports to that node
            summary = stage(args.src, args.dst, overwrite=args.overwrite, verify=args.verify,
                            symlinks=args.symlinks, dry_run=args.dry_run,
                            state_dir=args.state_dir, max_cpus=args.max_cpus,
                            max_connections=args.max_connections,
                            **{k: v for k, v in common.items() if k != "progress"})
        elif args.command == "delete":
            summary = delete(args.uri, max_delete=args.max_delete, dry_run=args.dry_run,
                             state_dir=args.state_dir, max_cpus=args.max_cpus,
                             max_connections=args.max_connections, **common)
        elif args.command == "scan":  # pair with an empty in-memory destination: all counts
            summary = transfer(args.src, "memory://rayferry-scan", dry_run=True,
                               symlinks=args.symlinks, **common)
        else:
            summary = transfer(
                args.src, args.dst, move=args.command == "move", overwrite=args.overwrite,
                verify=args.verify, server_side=args.server_side, max_gbps=args.max_gbps,
                dst_options=dict(args.dst_opt), state_dir=args.state_dir,
                profile=args.perf_profile or args.profile, dry_run=args.dry_run,
                abort_incomplete=args.abort_incomplete, max_cpus=args.max_cpus,
                max_connections=args.max_connections, manifest=args.manifest,
                mirror=args.command == "sync", max_delete=getattr(args, "max_delete", None),
                symlinks=args.symlinks, **common)
    except (TransferError, ValueError, ImportError) as exc:
        if isinstance(exc, TransferError) and exc.summary:
            report(exc.summary)
        print(f"rayferry: {exc}", file=sys.stderr)
        return 2 if isinstance(exc, ValueError) else 1  # 2: options that make no sense
    except SystemExit as exc:  # told to stop, by SIGTERM
        if isinstance(exc.__cause__, TransferError) and exc.__cause__.summary:
            report(exc.__cause__.summary)
        raise
    report(summary)
    if args.command == "scan":  # it copies nothing, and a real destination may take every name
        return 0
    if args.command == "check":
        return 1 if any(summary[k] for k in ("missing", "different", "extra", "failed")) else 0
    return 0 if summary["status"] == "complete" else 1


def _staged(s: dict[str, Any]) -> str:
    n = len(s["nodes"])
    nodes = f"{n} node{'' if n == 1 else 's'}"
    if s.get("dry_run"):
        return (f"rayferry: would copy {s['files_planned']:,} files ({s['bytes_planned'] / GB:,.1f}"
                f" GB) in all onto {nodes}")
    line = (f"rayferry: copied {s['files']:,} files ({s['bytes'] / GB:,.1f} GB) in all onto "
            f"{nodes} in {s['seconds']:,.0f} s")
    if s.get("same"):
        line += f"; {s['same']:,} were there already"
    behind = [f"{ip}: {r['status']}" + (f" ({r['error']})" if r.get("error") else (
        f", {r.get('failed', 0):,} failed: see {r.get('state_dir')}/failures.parquet"))
        for ip, r in s["nodes"].items() if r["status"] != "complete"]
    return line + ("; not complete on " + "; ".join(behind) if behind else "")


def describe(s: dict[str, Any], command: str = "copy") -> str:
    """The summary in one line, for people; the JSON on stdout is for programs."""
    if command == "delete":
        return _deleted(s)
    if command == "check":
        return _checked(s)
    if command == "restore":
        return _restoring(s)
    if command == "stage":
        return _staged(s)
    if command == "undelete":
        line = (f"rayferry: would bring back {s['undeleted']:,} files" if s.get("dry_run") else
                f"rayferry: brought back {s['undeleted']:,} files in {s['seconds']:,.0f} s")
        return line + (f"; {s['failed']:,} failed: see {s['state_dir']}/failures.parquet"
                       if s.get("failed") else "")
    if command in ("map", "convert"):
        return _mapped(s, command)
    if command in ("pack", "compact", "unpack"):
        return _grouped(s, command)
    if command == "hash":
        line = (f"rayferry: hashed {s['hashed']:,} files ({s['bytes'] / 1e9:,.1f} GB read) in "
                f"{s['seconds']:,.0f} s; see {s['state_dir']}/hashes.parquet")
        return line + (f"; {s['failed']:,} failed: see failures.parquet" if s["failed"] else "")
    verb = ("would rewrite" if s.get("dry_run") else "rewrote") if command == "rewrite" else (
        "would copy" if s.get("dry_run") else "copied")
    planned = f"{s['files_planned']:,} files, {s['bytes_planned'] / GB:,.1f} GB"
    done = (f"{s['files']:,} files, {s['bytes'] / GB:,.1f} GB in {s['seconds']:,.0f} s "
            f"({s['bytes_per_s'] * 8 / GB:.2f} Gbit/s)")
    names = {"same": "same", "skipped": "skipped", "vanished": "vanished", "failed": "failed",
             "special": "left out", "deleted": "deleted", "removed": "removed"}
    rest = ", ".join(f"{s[k]:,} {name}" for k, name in names.items() if s.get(k))
    see = f"{s['state_dir']}/failures.parquet" if (
        s.get("failed") or s.get("special") or s.get("vanished")) and not s.get("dry_run") else (
        f"{s['state_dir']}/removed.parquet" if s.get("removed") else "")
    return f"rayferry: {verb} {planned if s.get('dry_run') else done}" + (
        f"; {rest}" if rest else "") + (f"; see {see}" if see else "")



def _deleted(s: dict[str, Any]) -> str:
    dry = s.get("dry_run")
    line = (f"rayferry: would delete {s['deleted']:,} files" if dry else
            f"rayferry: deleted {s['deleted']:,} files in {s['seconds']:,.0f} s")
    rest = ", ".join(f"{s[k]:,} {name}" for k, name in (("failed", "failed"),
                                                        ("special", "left out")) if s.get(k))
    see = f"{s['state_dir']}/{'failures' if rest else 'removed'}.parquet"
    return line + (f"; {rest}" if rest else "") + f"; see {see}"


def _restoring(s: dict[str, Any]) -> str:
    if s.get("dry_run"):
        line = (f"rayferry: would restore {s['files_planned']:,} archived objects "
                f"({s['bytes_planned'] / GB:,.1f} GB)")
    else:
        line = (f"rayferry: asked to restore {s['restoring']:,} archived objects "
                f"({s['bytes'] / GB:,.1f} GB) in {s['seconds']:,.0f} s")
    rest = [f"{s[k]:,} {name}" for k, name in (
        ("already_restoring", "already on their way"), ("same", "readable already"),
        ("failed", "failed")) if s.get(k)]
    return line + (f"; {', '.join(rest)}" if rest else "") + (
        f"; see {s['state_dir']}/failures.parquet" if s.get("failed") else "")


def _checked(s: dict[str, Any]) -> str:
    found = [f"{s[k]:,} {k}" for k in ("missing", "different", "extra", "failed") if s.get(k)]
    if s.get("special"):
        found.append(f"{s['special']:,} not compared")
    line = (f"rayferry: checked {s['same'] + s['missing'] + s['different']:,} files in "
            f"{s['seconds']:,.0f} s: ") + (", ".join(found) if found else "all alike")
    return line + (f"; see {s['state_dir']}/failures.parquet" if found else "")


def _grouped(s: dict[str, Any], command: str) -> str:
    if s.get("dry_run"):
        return (f"rayferry: would {command} {s['files_planned']:,} files "
                f"({s['bytes_planned'] / GB:,.1f} GB)")
    made = {"pack": "shards", "compact": "files", "unpack": "files"}[command]
    what = "archives" if command == "unpack" else "files"
    line = (f"rayferry: {command}ed {s['mapped']:,} {what} ({s['bytes'] / GB:,.1f} GB) into "
            f"{s['outputs']:,} {made} in {s['seconds']:,.0f} s")
    if s.get("same"):
        line += f"; {s['same']:,} " + (
            "were unpacked already" if command == "unpack" else f"were in {made} already")
    if s.get("failed"):
        line += f"; {s['failed']:,} failed: see {s['state_dir']}/failures.parquet"
    return line


def _mapped(s: dict[str, Any], command: str = "map") -> str:
    if s.get("dry_run"):
        return (f"rayferry: would {command} {s['files_planned']:,} files "
                f"({s['bytes_planned'] / GB:,.1f} GB)")
    done = "converted" if command == "convert" else "mapped"
    line = (f"rayferry: {done} {s['mapped']:,} files ({s['bytes'] / GB:,.1f} GB read) in "
            f"{s['seconds']:,.0f} s; see {s['state_dir']}/results.parquet")
    rest = ", ".join(f"{s[k]:,} {name}" for k, name in (
        ("same", "done already"), ("failed", "failed"), ("special", "left out")) if s.get(k))
    return line + (f"; {rest}" if rest else "") + (
        "; failures.parquet says why" if s.get("failed") or s.get("special") else "")


if __name__ == "__main__":
    entry()
