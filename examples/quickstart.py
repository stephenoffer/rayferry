"""Copy a folder of mixed file sizes, then run the same copy again to see it skip everything.

    python examples/quickstart.py

Works on any machine, with no cloud account. It writes about 600 MB to a temporary directory.
"""

import os
import tempfile
from pathlib import Path

import rayferry


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        src, dst, state = Path(tmp, "src"), Path(tmp, "dst"), Path(tmp, "state")
        src.mkdir()
        for i in range(1000):
            (src / f"small-{i:04}.bin").write_bytes(os.urandom(4096))
        (src / "large.bin").write_bytes(os.urandom(300 * 1024 * 1024))  # over 256 MiB: split

        first = rayferry.transfer(str(src), str(dst), state_dir=str(state))
        print(f"copied {first['files']:,} files, {first['bytes'] / 1e6:.0f} MB "
              f"in {first['seconds']:.1f} s")

        again = rayferry.transfer(str(src), str(dst), state_dir=str(state))
        print(f"second run copied {again['files']}, found {again['same']:,} already there")


if __name__ == "__main__":
    main()
