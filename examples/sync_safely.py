"""Mirror a folder, after showing how much would be copied and deleted.

    python examples/sync_safely.py /mnt/data s3://backup/data
"""

import argparse
import sys

import rayferry


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--yes", action="store_true", help="do not ask first")
    args = parser.parse_args()

    plan = rayferry.transfer(args.src, args.dst, mirror=True, dry_run=True)
    print(f"would copy {plan['files_planned']:,} files and delete {plan['removed']:,}")
    if not args.yes and input("Go ahead? [y/N] ").lower() != "y":
        return 1

    # Deletes no more than the plan showed, even if something changed while we were asking.
    done = rayferry.transfer(args.src, args.dst, mirror=True, max_delete=plan["removed"])
    print(f"copied {done['files']:,} files and deleted {done['removed']:,}")
    for problem in done["first_problems"]:
        print(problem, file=sys.stderr)
    return 0 if done["status"] == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
