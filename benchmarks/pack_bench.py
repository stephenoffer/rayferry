"""One run of pack or compact, for command_bench.py; and the small Parquet files compact races on.

    python benchmarks/pack_bench.py rayferry pack s3://ray-example-data/imagenet/test \
        s3://b/runs/x --include '*' --state-dir /tmp/state
    python benchmarks/pack_bench.py raydata compact s3://b/runs/compact-in s3://b/runs/x \
        --include '*'
    python benchmarks/pack_bench.py make s3://b/runs/compact-in --files 20000

pack: every file into tar shards of about 1 GiB, as WebDataset reads them: rayferry pack,
against Ray Data's read_binary_files then write_webdataset with as many rows a shard.
compact: small Parquet files into files of about 1 GiB: rayferry compact, against Ray Data's
read_parquet then write_parquet with as many rows a file. Both list inside the time.
make: --files Parquet files of 8,000 rows each (an id, a number and some text), written by Ray
tasks into ten folders: compact's input, made once and untimed.
"""

from __future__ import annotations

import argparse
import math
import os
from typing import Any

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray
from map_bench import objects

import rayferry

GIB = 1 << 30
ROWS = 8_000  # rows of a file make makes


def raydata_pack(src: str, out: str, pattern: str) -> None:
    found = objects(src, pattern)
    root = src.removeprefix("s3://").rstrip("/") + "/"
    rows = max(1, math.ceil(GIB / (sum(found.values()) / len(found))))

    def sample(row: dict[str, Any]) -> dict[str, Any]:
        rel = row["path"].removeprefix(root)
        head, slash, name = rel.rpartition("/")
        key, _, ext = name.partition(".")
        return {"__key__": head + slash + key, ext.lower(): row["bytes"]}

    ds = ray.data.read_binary_files([f"{src.rstrip('/')}/{rel}" for rel in found],
                                    include_paths=True)
    # encoder=None: the bytes are already JPEG; the default would decode and encode them again.
    ds.map(sample).write_webdataset(out, min_rows_per_file=rows, encoder=None)


def raydata_compact(src: str, out: str, pattern: str) -> None:
    found = objects(src, pattern)
    ds = ray.data.read_parquet([f"{src.rstrip('/')}/{rel}" for rel in found])
    rows = max(1, math.ceil(ds.count() * GIB / sum(found.values())))
    ds.write_parquet(out, min_rows_per_file=rows)


def make(out: str, files: int) -> None:
    """files small Parquet files under out, a Ray task to each hundred."""
    region = os.environ.get("AWS_REGION", "us-west-2")
    target = out.removeprefix("s3://").rstrip("/")

    @ray.remote
    def some(first: int, n: int) -> int:
        fs = pafs.S3FileSystem(region=region)
        for i in range(first, first + n):
            ids = range(i * ROWS, (i + 1) * ROWS)
            table = pa.table({"id": pa.array(ids, pa.int64()),
                              "x": pa.array([j * 0.5 for j in ids]),
                              "text": pa.array([f"event {j} of file {i}" * 2 for j in ids])})
            with fs.open_output_stream(f"{target}/d{i % 10}/f{i:06d}.parquet") as f:
                pq.write_table(table, f)
        return n

    done = ray.get([some.remote(i, min(100, files - i)) for i in range(0, files, 100)])
    print(f"made {sum(done):,} files")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("method", choices=("rayferry", "raydata", "make"))
    parser.add_argument("what", help="pack or compact; for make, where to write")
    parser.add_argument("src", nargs="?")
    parser.add_argument("out", nargs="?")
    parser.add_argument("--include", default="*")
    parser.add_argument("--state-dir")
    parser.add_argument("--files", type=int, default=20_000)
    args = parser.parse_args()
    if args.method == "rayferry":
        run = rayferry.pack if args.what == "pack" else rayferry.compact
        s = run(args.src, args.out, include=[args.include], state_dir=args.state_dir)
        raise SystemExit(0 if s["status"] == "complete" else 1)
    ray.init(address="auto")
    if args.method == "make":
        make(args.what, args.files)
    elif args.what == "pack":
        raydata_pack(args.src, args.out, args.include)
    else:
        raydata_compact(args.src, args.out, args.include)


if __name__ == "__main__":
    main()
