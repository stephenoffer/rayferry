"""Pack a folder or prefix of training files into WebDataset shards, then read one file back
through index.parquet, with a single ranged read.

    python examples/pack_for_training.py s3://ours/images s3://ours/shards

The files of a sample (a/x.jpg, a/x.json) land in the same shard. Run it twice: the second run
writes no shard whose files have not changed.
"""

import sys

import pyarrow.fs as pafs
import pyarrow.parquet as pq

import rayferry


def main() -> None:
    src, dst = sys.argv[1], sys.argv[2]
    s = rayferry.pack(src, dst, target_size=256 << 20, name="train")
    print(f"packed {s['mapped']:,} files ({s['bytes'] / 1e9:,.2f} GB) into {s['outputs']:,} "
          f"shards in {s['seconds']:.0f} s; {s['same']:,} were in shards already")
    fs, root = pafs.FileSystem.from_uri(dst)
    index = pq.read_table(f"{root}/index.parquet", filesystem=fs)
    row = index.slice(index.num_rows // 2, 1).to_pylist()[0]
    with fs.open_input_file(f"{root}/{row['shard']}") as f:
        data = f.read_at(row["size"], row["offset"])
    print(f"{row['rel']}: {len(data):,} bytes, at byte {row['offset']:,} of {row['shard']}")


if __name__ == "__main__":
    main()
