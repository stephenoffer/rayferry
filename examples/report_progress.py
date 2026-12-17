"""Copy with your own progress line, and print what failed and why.

    python examples/report_progress.py s3://my-bucket/data /mnt/nvme/data
"""

import argparse
import sys
from typing import Any

import pyarrow.parquet as pq

import rayferry


def show(p: dict[str, Any]) -> None:
    """Called about once a second. The planned totals grow while the source is being listed."""
    print(f"\r{p['files']:,} of {p['files_planned']:,} files, {p['bytes_per_s'] / 1e9:.2f} GB/s",
          end="", file=sys.stderr, flush=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    args = parser.parse_args()
    try:
        summary = rayferry.transfer(args.src, args.dst, progress=show)
    except rayferry.TransferError as exc:
        print(f"\n{exc}", file=sys.stderr)
        return 1
    print(f"\ncopied {summary['files']:,} files in {summary['seconds']:.0f} s")
    if summary["status"] != "complete":
        table = pq.read_table(f"{summary['state_dir']}/failures.parquet")
        for row in table.to_pylist():
            print(f"{row['outcome']}: {row['rel']}: {row['detail']}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
