"""Gzip every file under a folder or prefix into another, then count the lines of each.

    python examples/compress_files.py s3://ours/logs s3://ours/logs-gz

Both functions run on the cluster's nodes, as many at once as the stores and the CPUs take.
Bytes a function returns are written as the file's output; anything else it returns is kept in
results.parquet. Run it twice: the second run leaves every file whose output is newer than it.
"""

import gzip
import sys
from typing import Any

import pyarrow.parquet as pq

import rayferry


def compress(data: bytes, meta: Any) -> bytes:
    return gzip.compress(data, compresslevel=6, mtime=0)


def count_lines(data: bytes, meta: Any) -> int:
    return data.count(b"\n")


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    s = rayferry.map(src, dst, fn=compress, suffix=".gz")
    print(f"compressed {s['mapped']:,} files ({s['bytes'] / 1e9:,.2f} GB read) in "
          f"{s['seconds']:.0f} s; {s['same']:,} were done already")
    s = rayferry.map(src, fn=count_lines)
    rows = pq.read_table(f"{s['state_dir']}/results.parquet", columns=["rel", "result"])
    for row in sorted(rows.to_pylist(), key=lambda r: -int(r["result"]))[:5]:
        print(f"{int(row['result']):>12,} lines  {row['rel']}")


if __name__ == "__main__":
    main()
