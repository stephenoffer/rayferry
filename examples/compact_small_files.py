"""Join the small Parquet files of each folder under SRC into fewer, bigger ones under DST, then
count the rows on both sides.

    python examples/compact_small_files.py s3://ours/events s3://ours/events-compacted

Each folder gets its own outputs, so partitions such as day=2026-12-19/ stay apart. Run it twice:
the second run writes no output whose files have not changed.
"""

import sys

import pyarrow.dataset as ds
import pyarrow.fs as pafs

import rayferry


def rows(uri: str) -> int:
    fs, root = pafs.FileSystem.from_uri(uri)
    return ds.dataset(root, filesystem=fs, format="parquet").count_rows()


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    s = rayferry.compact(src, dst, target_size=128 << 20, include=["*.parquet"])
    print(f"joined {s['mapped']:,} files into {s['outputs']:,} in {s['seconds']:.0f} s; "
          f"{rows(src):,} rows before, {rows(dst):,} after")


if __name__ == "__main__":
    main()
