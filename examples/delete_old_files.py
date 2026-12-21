"""Delete files older than a given age, after showing how many there are.

    python examples/delete_old_files.py s3://ours/logs --older-than-days 30
"""

import argparse
import sys

import rayferry


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("uri")
    parser.add_argument("--older-than-days", type=float, default=30.0)
    parser.add_argument("--include", action="append", default=[], metavar="GLOB")
    parser.add_argument("--yes", action="store_true", help="do not ask first")
    args = parser.parse_args()
    age = args.older_than_days * 86400

    plan = rayferry.delete(args.uri, min_age=age, include=args.include, dry_run=True)
    print(f"would delete {plan['deleted']:,} files, such as {plan['first_removed'][:3]}")
    if not plan["deleted"] or (not args.yes and input("Go ahead? [y/N] ").lower() != "y"):
        return 1

    # Deletes no more than the plan showed, even if more grew old while we were asking.
    done = rayferry.delete(args.uri, min_age=age, include=args.include,
                           max_delete=plan["deleted"])
    print(f"deleted {done['deleted']:,} files in {done['seconds']:.0f} s")
    for problem in done["first_problems"]:
        print(problem, file=sys.stderr)
    return 0 if done["status"] == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
