<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Rayferry" height="80">
  </picture>
</h1>

**Move millions of files between clouds, buckets and disks, using every machine in your Ray cluster.**

Rayferry copied 11 TB from one S3 bucket to another in 51 seconds on eight machines. On one machine
it copied the same 11 TB in 77 seconds, where the fastest other tool we tried, s3p, took 468.

You don't tune it. It measures the network, disks and CPUs while it copies, then gives each Ray
task the share of the machine it can really use.

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://my-data/train gs://my-backup/train
```

Stopped halfway? Run the same command again and it carries on from there. No cluster? It runs on
the machine you're on.

## How fast

**On one machine, Rayferry copied 11 TB six times as fast as the fastest other tool we tried.**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-big-dark.svg">
  <img src="assets/bench-big-light.svg" width="800" alt="Seconds to copy 11 TB between S3 buckets on one machine. Rayferry 77, s3p 468, rclone 1,201.">
</picture>

Other sizes and setups, including the ones where another tool won:

| Copy | Machines | Rayferry | Fastest other tool we tried |
|---|---|---|---|
| 11 TB between S3 buckets, 640 files | 8 | **51 s** (44-56) | not timed |
| 11 TB between S3 buckets, 640 files | 1 | **77 s** (73-126) | s3p, 468 s |
| 1.1 TB between S3 buckets, 11,651 files | 8 | **17 s** (15-21) | s5cmd, 18 s, with the files split up by hand, in an earlier run |
| 1.1 TB between S3 buckets, 11,651 files | 1 | **22.5 s** (18-36) | s3p, 58 s |
| 1.2 TB between S3 buckets, 1,052,042 files | 8 | **272 s** (234-311) | not timed |
| 1.2 TB between S3 buckets, 1,052,042 files | 1 | **268 s** (221-315) | s3p, 443 s |
| 1.1 TB streamed through the machines | 8 | 120 s (118-124) | **JuiceFS, 109 s** |
| 50 GB from S3 to a local disk, 47,342 files | 1 | 85 s (71-97) | **JuiceFS, 40 s** |

Each time is the median of two to eight runs, with Rayferry's range after it. The machines were
m6i.8xlarge in AWS us-west-2, with 32 CPUs and a 12.5 Gbit/s network, and the tools took turns on
the same ones. The copy to a local disk ran on an m6id.8xlarge, which adds a local NVMe disk.

Between two S3 buckets, Rayferry has S3 do the copying, so the data never crosses your network. When
the data does have to pass through your machines, JuiceFS is faster, and to a local disk so were
s3sync, s5cmd and rclone.

We compared every copy with its source, and Rayferry left nothing behind in any of these. On the
million files, s5cmd left out 588 GB, because it can't copy files over 5 GB inside S3.

[The benchmarks](docs/benchmarks.md) have every tool's settings, more tools, what a copy costs, and
how to run them yourself.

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
- [Security and private networks](docs/security.md)
- [When things fail](docs/reliability.md), edge cases and limits
- [How it works](docs/how-it-works.md)
- [Examples](examples/) you can run without a cloud account
- [Development](docs/development.md)

Rayferry is at version 0.1 and runs on Linux and macOS. Azure support has only been tested against
the Azurite emulator so far. Licensed under [Apache-2.0](LICENSE).
