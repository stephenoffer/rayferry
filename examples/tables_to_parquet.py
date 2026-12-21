"""Convert every CSV and JSON Lines file under a folder or prefix to Parquet, then read it back.

    python examples/tables_to_parquet.py s3://ours/raw s3://ours/parquet

Gzipped files are read as they are. Line files over 256 MiB are converted in parts side by side,
big.jsonl to big.part00000.parquet and so on, so one large file keeps many cores busy. Run it
twice: the second run leaves every file whose output is newer than it.
"""

import sys

import pyarrow.dataset as ds

import rayferry


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    s = rayferry.convert(src, dst, to="parquet", compression="zstd",
                         include=["*.csv", "*.csv.gz", "*.jsonl", "*.jsonl.gz"])
    print(f"converted {s['mapped']:,} files ({s['bytes'] / 1e9:,.2f} GB read) in "
          f"{s['seconds']:.0f} s; {s['same']:,} were done already, {s['failed']:,} failed")
    for problem in s["first_problems"]:  # "failed: rel: why", for the first ten
        print(f"  {problem}")
    tables = ds.dataset(dst, format="parquet")  # read as one table, whatever the parts
    print(f"{tables.count_rows():,} rows in {len(tables.files):,} Parquet files")


if __name__ == "__main__":
    main()
