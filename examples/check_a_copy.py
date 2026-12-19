"""Check that a copy matches its source, byte for byte, and list what doesn't.

    python examples/check_a_copy.py s3://data/train gs://backup/train
"""

import sys

import pyarrow.parquet as pq

import rayferry


def main() -> int:
    src, dst = sys.argv[1:3]
    s = rayferry.check(src, dst, checksum=True)
    print(f"{s['same']:,} alike, {s['missing']:,} missing, {s['different']:,} different, "
          f"{s['extra']:,} extra, {s['bytes'] / 1e9:,.1f} GB read at each end in "
          f"{s['seconds']:.0f} s")
    if not (s["missing"] or s["different"] or s["extra"] or s["failed"]):
        return 0
    for row in pq.read_table(f"{s['state_dir']}/failures.parquet").to_pylist()[:20]:
        print(f"{row['outcome']:>9}  {row['rel']}  {row['detail']}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
