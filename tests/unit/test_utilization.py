"""How much of what the simulated hardware allows each kind of job gets, held where it is.

`python -m tests.matrix --seeds 3` runs every job on every size of file and shape of cluster;
these are some of its cases, those that take a few seconds each to simulate, one or more for
each kind of job but pack, whose take 14 s and more (compact makes its archives alike), and
move (test_loop has one). Each must reach what it reached on seed 1 when this was written,
less five points: a change that costs one more than that is a step back to look at, or a
reason to set its figure here anew. Those under 90% are still short of the goal.
"""

from __future__ import annotations

from typing import cast

import pytest

from tests import matrix

# Case, and the utilization it reached on seed 1.
REACHED = {
    "s3>s3 large 1x8": 0.94,
    "s3>s3 huge 1x8": 0.92,
    "s3=s3 tiny 1x32": 0.91,
    "s3>disk large 1x8": 0.94,
    "disk>s3 medium 1x32": 0.90,
    "check large 1x32": 0.94,
    "hash large 1x32": 0.98,
    "delete tiny 1x32": 0.96,
    "delete tiny 8x32": 0.97,
    "restore tiny 1x32": 0.91,
    "map large 1x32": 0.95,
    "hash mixed 1x8": 0.95,
    # Short of 90%.
    # Tiny files on a node of 8 CPUs, whose cores bind: not yet looked into.
    "s3>s3 tiny 1x8": 0.85,
    # A function on files of 64 KiB-1 MiB, 20 MB/s a core: not yet looked into.
    "map small 1x32 heavy": 0.88,
    # A function on large files, 20 MB/s a core: the last units run on with cores idle.
    "map large 1x32 heavy": 0.81,
    # A unit reads all its members, then writes the archive: the card's two directions are
    # busy in turn, units started together reading and writing together.
    "compact small 1x32": 0.72,
}


@pytest.mark.parametrize("name", sorted(REACHED))
def test_a_job_gets_what_it_got_of_its_hardware(name: str) -> None:
    case = next(c for c in matrix.matrix() if c[0] == name)
    out = matrix.measure(case)
    assert out["status"] == "complete", out["status"]
    got = cast(float, out["utilization"])
    assert got >= REACHED[name] - 0.05, (name, got, out["binding"])


def test_a_restore_asks_the_store_no_faster_than_it_takes() -> None:
    """Each restore's request is one of the 3,500 writes a second S3 takes. With no estimate for
    them, restores of 105,000 tiny objects ran 40 units at once, and 43% were refused."""
    case = next(c for c in matrix.matrix() if c[0] == "restore tiny 1x32")
    out = matrix.measure(case)
    assert cast(int, out["throttles"]) <= 0.05 * cast(int, out["files"]), out["throttles"]
