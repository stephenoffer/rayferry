"""Move objects older than an age to a cheaper storage class, in place, after counting them.

    python examples/cool_old_objects.py s3://ours/logs 90d GLACIER_IR
"""

import sys

import rayferry
from rayferry.cli import duration


def main() -> int:
    uri, age, storage_class = sys.argv[1:4]
    options = {"storage_class": storage_class}
    dry = rayferry.rewrite(uri, options=options, min_age=duration(age), dry_run=True)
    print(f"{dry['files_planned']:,} objects, {dry['bytes_planned'] / 1e9:,.1f} GB, are older "
          f"than {age} and not yet {storage_class}")
    if not dry["files_planned"] or input("Rewrite them? [y/N] ").strip().lower() != "y":
        return 0
    done = rayferry.rewrite(uri, options=options, min_age=duration(age))
    print(f"rewrote {done['files']:,} in {done['seconds']:.0f} s; {done['failed']:,} failed")
    return 1 if done["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
