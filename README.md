<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Rayferry" height="80">
  </picture>
</h1>

**Move millions of files between clouds, buckets and disks, using every machine in your Ray cluster.**

Rayferry copied 1.1 TB of Parquet from one S3 bucket to another in 18 seconds on eight nodes.
You don't tune it. It measures the network, disks and CPUs while it copies, then gives each Ray
task the share of the machine it can really use.

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://my-data/train gs://my-backup/train
```

Stopped halfway? Run the same command again and it carries on from there. No cluster? It runs on
the machine you're on.

## How fast

| Copy | Rayferry | s5cmd | rclone | AWS CLI |
|---|---|---|---|---|
| 1.1 TB, 11,651 Parquet files, S3 to S3 | **18 s** | 112 s | 392 s | 3,561 s |
| 1.2 TB, 1,052,042 mixed files, S3 to S3 | **431 s** | 525 s, missed 48% of the bytes | 2,073 s | stopped at 3,600 s |
| 50 GB, 47,342 files, S3 to one machine's NVMe | **64 s** | 74 s | 95 s | 282 s |

For the two S3 to S3 copies, Rayferry used eight m6i.8xlarge nodes. The other tools ran on one
machine, as they normally do, but it was a smaller one (m6i.2xlarge), so those two rows may
flatter Rayferry. We are measuring them again on an m6i.8xlarge. Split the files by hand, start
s5cmd on all eight nodes, and it nearly ties on the first copy (18 and 23 s) but takes 626 s on
the second. [Every method and run](docs/benchmarks.md) is written up, including the close ones.

## How it works

<img src="assets/architecture.gif" width="800" alt="Animation of a copy from Amazon S3 to Google Cloud Storage. Ray tasks compare both listings, the driver batches small files and splits large ones into parts, and three Ray nodes copy them in parallel while reporting back to the driver.">

This is a copy from S3 to Google Cloud Storage. When both ends are in the same store, the store can
do the copying itself, and the bytes never reach your nodes. [More on how it
works](docs/how-it-works.md).

## What it does

- Reads and writes S3, Google Cloud Storage, Azure Blob Storage, local and shared filesystems, and
  anything fsspec can open.
- Copies, moves or mirrors (`copy`, `move`, `sync`), with filters for name, size and age. Add
  `--dry-run` to see what would happen first.
- Keeps bytes off your network when both ends are in the same store and allow it.
- Never leaves a half-written file under its final name. `--verify checksum` adds a CRC32C check.
- Slows down when a store throttles it, and moves work off nodes that fail.
- Shares the cluster. `--max-cpus` leaves the rest for your other jobs.

## From Python

```python
import rayferry

summary = rayferry.transfer("s3://my-data/train", "/mnt/nvme/train", max_cpus=64)
print(summary["files"], "files in", summary["seconds"], "seconds")
```

## Learn more

- [Getting started](docs/getting-started.md): install, first copy, credentials
- [Command line](docs/cli.md) and [Python API](docs/python-api.md)
- [Stores and their options](docs/stores.md)
- [Running on a cluster](docs/clusters.md)
- [When things fail](docs/reliability.md), edge cases and limits
- [How it works](docs/how-it-works.md)
- [Examples](examples/) you can run without a cloud account
- [Development](docs/development.md)

Rayferry is at version 0.1 and runs on Linux and macOS. Azure support has only been tested against
the Azurite emulator so far. Licensed under [Apache-2.0](LICENSE).
