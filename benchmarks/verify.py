"""Check a copy file by file: same keys, sizes and CRC32C, every byte read.

The expected side is the generator's manifest (a .parquet file) or the source itself, which
is then listed and read the same way as the copy, at the same time.

    python benchmarks/verify.py s3://bucket/data/full.manifest.parquet s3://bucket/copies/full
    python benchmarks/verify.py s3://anonymous@ray-example-data/imagenet s3://bucket/copy
"""

from __future__ import annotations

import argparse
import sys
from collections import deque
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import google_crc32c
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import ray

from rayferry.crc import crc32c_combine

CHUNK = 8 << 20
PIECE = 1 << 30  # big files are read in pieces by many tasks, and the pieces' CRCs combined
BATCH_BYTES = 8 << 30

Piece = tuple[str, int, int]  # key, start, length


def crc_of(fs: pafs.FileSystem, path: str, start: int, length: int) -> int:
    crc = google_crc32c.Checksum()
    with fs.open_input_file(path) as f:  # stored bytes: only streams decompress
        f.seek(start)
        while length > 0 and (chunk := f.read(min(CHUNK, length))):
            crc.update(chunk)
            length -= len(chunk)
    if length:
        raise EOFError(f"{path} ends {length} bytes before the size it was listed with")
    return int.from_bytes(crc.digest())


@ray.remote(num_cpus=1, max_retries=3, retry_exceptions=True)
def crcs(root_uri: str, pieces: list[Piece]) -> list[int]:
    fs, root = pafs.FileSystem.from_uri(root_uri)
    with ThreadPoolExecutor(16) as pool:
        return list(pool.map(lambda p: crc_of(fs, f"{root}/{p[0]}", p[1], p[2]), pieces))


def listing(uri: str) -> dict[str, int]:
    """Every file under uri and its size; nothing if there is no such place."""
    if uri.startswith("gs://anonymous@"):  # a public bucket, from a machine with no account there
        fs, root = pafs.GcsFileSystem(anonymous=True), uri.removeprefix("gs://anonymous@").rstrip("/")
    else:
        fs, root = pafs.FileSystem.from_uri(uri.rstrip("/"))
    infos = fs.get_file_info(pafs.FileSelector(root, recursive=True, allow_not_found=True))
    return {i.path[len(root) + 1:]: i.size or 0 for i in infos if i.type == pafs.FileType.File}


def batches(files: dict[str, int]) -> Iterator[list[Piece]]:
    """Pieces of the files, in order, up to BATCH_BYTES or 5,000 of them at a time."""
    batch: list[Piece] = []
    held = 0
    for key, size in sorted(files.items()):
        for start in range(0, size or 1, PIECE):
            batch.append((key, start, min(PIECE, size - start)))
            held += batch[-1][2]
            if held >= BATCH_BYTES or len(batch) >= 5000:
                yield batch
                batch, held = [], 0
    if batch:
        yield batch


def checksums(*roots: str, files: dict[str, int]) -> list[dict[str, int]]:
    """CRC32C of the same files under each root, all read at once, by a bounded number of tasks."""
    out: list[dict[str, int]] = [{} for _ in roots]
    sent: deque[tuple[list[Piece], list[Any]]] = deque()
    most = 1 + 2 * int(ray.cluster_resources().get("CPU", 1)) // len(roots)

    def collect() -> None:
        batch, refs = sent.popleft()
        for crc, values in zip(out, ray.get(refs), strict=True):
            for (key, start, length), value in zip(batch, values, strict=True):
                crc[key] = crc32c_combine(crc[key], value, length) if start else value

    for batch in batches(files):
        sent.append((batch, [crcs.remote(root.rstrip("/"), batch) for root in roots]))
        if len(sent) >= most:
            collect()
    while sent:
        collect()
    return out


def compare(expected: dict[str, int], there: dict[str, int]) -> dict[str, list[str]]:
    """What is wrong with a copy, going by names and sizes: equal counts can hide a file that
    is missing and another that should not be there."""
    return {"missing": sorted(expected.keys() - there.keys()),
            "extra": sorted(there.keys() - expected.keys()),
            "wrong size": sorted(k for k in expected.keys() & there.keys()
                                 if expected[k] != there[k])}


def check(source: str, copy: str) -> tuple[int, int, dict[str, list[str]]]:
    """How many files there should be and are, and what is wrong with them, every byte read."""
    manifest: dict[str, int] = {}
    if source.endswith(".parquet"):
        fs, path = pafs.FileSystem.from_uri(source)
        with fs.open_input_file(path) as f:
            rows = pq.read_table(f).to_pylist()
        sizes = {r["key"]: r["size"] for r in rows}
        manifest = {r["key"]: r["crc32c"] for r in rows}
    else:
        sizes = listing(source)
    if not sizes:
        raise ValueError(f"{source} lists no files, so there is nothing to check")
    have = listing(copy)
    wrong = compare(sizes, have)
    common = {k: size for k, size in sizes.items() if have.get(k) == size}
    if manifest:
        [got] = checksums(copy, files=common)
    else:
        manifest, got = checksums(source, copy, files=common)
    wrong["wrong crc32c"] = sorted(k for k in common if got[k] != manifest[k])
    return len(sizes), len(have), wrong


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("source", help="the generator's manifest (.parquet) or the source")
    parser.add_argument("copy")
    args = parser.parse_args()
    ray.init(address="auto")
    expected, have, wrong = check(args.source, args.copy)
    print(f"expected {expected} files; copy {have} files; " + "; ".join(
        f"{name} {len(keys)}" for name, keys in wrong.items()))
    for name, keys in wrong.items():
        for key in keys[:20]:
            print(f"  {name}: {key}")
    return 1 if any(wrong.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
