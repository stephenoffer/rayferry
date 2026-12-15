"""Check a copy file by file: same keys, sizes and CRC32C, every byte read.

The expected side is the generator's manifest (a .parquet file) or the source itself, which
is then listed and read the same way as the copy, at the same time.

    python benchmarks/verify.py s3://bucket/data/full.manifest.parquet s3://bucket/copies/full
    python benchmarks/verify.py s3://anonymous@ray-example-data/imagenet s3://bucket/copy
"""

from __future__ import annotations

import argparse
import sys
from concurrent.futures import ThreadPoolExecutor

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
    return int.from_bytes(crc.digest())


@ray.remote(num_cpus=1, max_retries=3, retry_exceptions=True)
def crcs(root_uri: str, pieces: list[Piece]) -> list[int]:
    fs, root = pafs.FileSystem.from_uri(root_uri)
    with ThreadPoolExecutor(16) as pool:
        return list(pool.map(lambda p: crc_of(fs, f"{root}/{p[0]}", p[1], p[2]), pieces))


def listing(uri: str) -> dict[str, int]:
    fs, root = pafs.FileSystem.from_uri(uri.rstrip("/"))
    infos = fs.get_file_info(pafs.FileSelector(root, recursive=True))
    return {i.path[len(root) + 1:]: i.size or 0 for i in infos if i.type == pafs.FileType.File}


def checksums(*roots: str, files: dict[str, int]) -> list[dict[str, int]]:
    """CRC32C of the same files under each root, all read at once, in tasks of up to
    BATCH_BYTES or 5,000 pieces."""
    pieces = [(key, start, min(PIECE, size - start)) for key, size in sorted(files.items())
              for start in range(0, size or 1, PIECE)]
    batches: list[list[Piece]] = [[]]
    size = 0
    for piece in pieces:
        if batches[-1] and (size >= BATCH_BYTES or len(batches[-1]) >= 5000):
            batches.append([])
            size = 0
        batches[-1].append(piece)
        size += piece[2]
    refs = [[crcs.remote(root.rstrip("/"), b) for b in batches if b] for root in roots]
    out = []
    for side in refs:
        values = [c for part in ray.get(side) for c in part]
        crc: dict[str, int] = {}
        for (key, _, length), value in zip(pieces, values, strict=True):
            crc[key] = crc32c_combine(crc[key], value, length) if key in crc else value
        out.append(crc)
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("source", help="the generator's manifest (.parquet) or the source")
    parser.add_argument("copy")
    args = parser.parse_args()
    ray.init(address="auto")
    manifest: dict[str, int] = {}
    if args.source.endswith(".parquet"):
        fs, path = pafs.FileSystem.from_uri(args.source)
        with fs.open_input_file(path) as f:
            rows = pq.read_table(f).to_pylist()
        sizes = {r["key"]: r["size"] for r in rows}
        manifest = {r["key"]: r["crc32c"] for r in rows}
    else:
        sizes = listing(args.source)
    have = listing(args.copy)
    missing = sorted(set(sizes) - set(have))
    extra = sorted(set(have) - set(sizes))
    wrong_size = sorted(k for k in set(sizes) & set(have) if have[k] != sizes[k])
    common = {k: sizes[k] for k in set(sizes) & set(have) - set(wrong_size)}
    if manifest:
        [got] = checksums(args.copy, files=common)
    else:
        manifest, got = checksums(args.source, args.copy, files=common)
    wrong_crc = sorted(k for k in common if got[k] != manifest[k])
    print(f"expected {len(sizes)} files; copy {len(have)} files; missing {len(missing)}; "
          f"extra {len(extra)}; wrong size {len(wrong_size)}; wrong crc32c {len(wrong_crc)}")
    for name, keys in (("missing", missing), ("extra", extra), ("wrong size", wrong_size),
                       ("wrong crc32c", wrong_crc)):
        for key in keys[:20]:
            print(f"  {name}: {key}")
    return 1 if missing or extra or wrong_size or wrong_crc else 0


if __name__ == "__main__":
    sys.exit(main())
