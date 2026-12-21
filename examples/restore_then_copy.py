"""Ask for archived objects back, then copy them out as they become readable.

    python examples/restore_then_copy.py s3://ours/logs/2025 /mnt/scratch/logs

A bulk restore takes hours. Each copy run copies what is readable by then and leaves the rest,
counted as archived; the next run goes on from there.
"""

import sys
import time

import rayferry


def main() -> int:
    src, dst = sys.argv[1:3]
    asked = rayferry.restore(src, days=7, tier="bulk")
    print(f"asked for {asked['restoring']:,}; {asked['already_restoring']:,} were on their way "
          f"already, {asked['same']:,} readable already")
    if asked["failed"]:
        print(f"{asked['failed']:,} could not be asked for: see {asked['state_dir']}")
        return 1
    while True:
        done = rayferry.transfer(src, dst)
        left = rayferry.restore(src, dry_run=True)["files_planned"]  # still archived
        print(f"copied {done['files']:,}; {left:,} still archived")
        if not left:
            return 1 if done["failed"] else 0
        time.sleep(3600)


if __name__ == "__main__":
    sys.exit(main())
