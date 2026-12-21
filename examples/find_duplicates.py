"""Hash every file under a folder or prefix, then print the groups of files with the same bytes.

    python examples/find_duplicates.py s3://data/raw
"""

import sys
from collections import defaultdict

import pyarrow.parquet as pq

import rayferry


def main() -> None:
    s = rayferry.hashes(sys.argv[1], algos=["sha256"])
    table = pq.read_table(f"{s['state_dir']}/hashes.parquet", columns=["rel", "size", "sha256"])
    same: defaultdict[str, list[dict]] = defaultdict(list)
    for row in table.to_pylist():
        same[row["sha256"]].append(row)
    groups = sorted((rows for rows in same.values() if len(rows) > 1),
                    key=lambda rows: -rows[0]["size"])
    for rows in groups:
        print(f"{rows[0]['size']:>14,}  " + "  ".join(sorted(r["rel"] for r in rows)))
    wasted = sum(rows[0]["size"] * (len(rows) - 1) for rows in groups)
    print(f"{s['hashed']:,} files hashed in {s['seconds']:.0f} s; {len(groups):,} groups of "
          f"the same bytes, {wasted / 1e9:,.2f} GB in extra copies")


if __name__ == "__main__":
    main()
