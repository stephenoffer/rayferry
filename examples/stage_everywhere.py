"""Copy a model or a dataset onto every node's own disk, then say how each node did.

    python examples/stage_everywhere.py s3://models/llama-70b /mnt/local_storage/llama-70b

Each node reads it from the store and writes it to its own disk at once. Run it again after a
node joins: the nodes that have it already copy nothing.
"""

import sys

import rayferry


def main() -> None:
    s = rayferry.stage(sys.argv[1], sys.argv[2])
    for ip, run in sorted(s["nodes"].items()):
        problem = run.get("error") or "; ".join(run.get("first_problems", []))
        print(f"{ip}: {run['status']}, {run.get('files', 0):,} files copied, "
              f"{run.get('same', 0):,} there already" + (f": {problem}" if problem else ""))
    print(f"{s['status']} on {len(s['nodes'])} nodes in {s['seconds']:.0f} s")
    raise SystemExit(0 if s["status"] == "complete" else 1)


if __name__ == "__main__":
    main()
