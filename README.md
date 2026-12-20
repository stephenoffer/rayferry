<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Rayferry" height="80">
  </picture>
</h1>

<p>
  <a href="https://github.com/stephenoffer/rayferry/actions/workflows/ci.yml"><img src="https://github.com/stephenoffer/rayferry/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/python-3.11%2B-blue" alt="Python 3.11 or newer">
  <img src="https://img.shields.io/badge/ray-2.40%2B-blue" alt="Ray 2.40 or newer">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="Apache-2.0"></a>
</p>

**Move 11 TB between buckets in 51 seconds.**

Your cluster shouldn't sit idle while it waits for data. Rayferry puts every machine in your Ray
cluster to work on the files in your buckets: copying them, converting them, checking them and
staging them onto every node. There is nothing to tune. It works out what each file will cost from
its size and type, fills every machine to fit, and learns as it goes.

Even on one machine, it copied 11 TB between S3 buckets 6 times as fast as s3p and 16 times as fast
as rclone. s5cmd copied none of those files. And it isn't only copies: on eight machines, Rayferry
turned 172 GB of JSON Lines into Parquet in 48 seconds. Ray Data, on the same eight, hadn't
finished after 40 minutes.

| **51 s** | **6.1x** | **8.2x** | **$0.06** |
|:-:|:-:|:-:|:-:|
| for 11 TB between S3 buckets, on eight machines | as fast as s3p, the fastest other tool we tried, on one machine | as fast as Ray Data at turning 100,000 JPEGs into WebP | [of machine time](docs/benchmarks.md#what-it-costs) to copy 1.1 TB. AWS DataSync charges about $14 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-faster-dark.svg">
  <img src="assets/bench-faster-light.svg" width="800" alt="How many times as fast Rayferry was as the fastest other tool we tried, on one machine. 11 TB between S3 buckets: 6.1 times. 100,000 files from S3 to Google Cloud Storage: 5.4 times. Google Cloud Storage to S3: 3.6 times. 1.1 TB between S3 buckets: 2.6 times. 50 GB inside Google Cloud Storage: 1.9 times. A million files between S3 buckets: 1.7 times. 50 GB between two AWS regions: 1.1 times.">
</picture>

Each bar is one race on one machine, against the fastest other tool we tried in it. We raced s3p,
s5cmd, rclone, s3sync, JuiceFS and the AWS CLI, and counted the files after every copy, so no tool
could win by leaving some behind. [All the results](docs/benchmarks.md), including the races
Rayferry lost.

## Try it

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://my-data/train gs://my-backup/train
```

No cluster? It runs on the machine you're on. On a Ray cluster, the same command uses every node.
Stopped halfway? Run it again and it picks up where it left off.

## Why it's fast

- **Every machine works.** Most copy tools run on one machine. Rayferry spreads one job across your
  whole Ray cluster: eight machines moved 11 TB at 1.7 Tbit/s.
- **The bytes stay in the store.** When both ends are in S3, or both in Google Cloud Storage, the
  store makes each copy itself, and your network carries requests instead of data. Files over 5 GB
  go in parts, all at once.
- **No knobs.** There's no `--transfers`, `--concurrency` or part size to guess. Rayferry predicts
  from each file's size and type what it will ask of every network card, disk, CPU and store, then
  packs the work to fit.
- **It learns as it runs.** It measures what each machine and store really delivers, corrects its
  predictions with every task that finishes, and backs off as soon as a store says to slow down.
- **A million small files and a 50 GB file in the same run.** Small files are limited by requests,
  large ones by bandwidth. Rayferry runs both kinds side by side, so neither limit sits idle.

## Every bulk job, not just copies

Converting, compacting, checking, hashing, changing storage classes and staging data are all the
same kind of job as a copy: millions of files, and a cluster that should be busy with every one of
them. Rayferry runs them all on the same engine. In these races it beat the tool you would
usually reach for:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-jobs-dark.svg">
  <img src="assets/bench-jobs-light.svg" width="800" alt="How many times as fast Rayferry was as the usual tool at other bulk jobs. JPEG to WebP, 100,000 images: 8.2 times Ray Data. Gzip 100,000 small files: 7.5 times Ray Data. Compact 20,000 Parquet files: 5.3 times Ray Data. Gzip 1,000 files of 168 MB: 4.1 times Ray Data. SHA-256 of 100,000 small files: 1.9 times rclone. Check 100,000 small files: 1.4 times rclone. Pack 100,000 images into shards: 1.2 times Ray Data.">
</picture>

Two more races can't be drawn on it, because the other tool never finished. Rayferry turned 172
GB of JSON Lines into Parquet in 48 seconds, and Ray Data hadn't finished after 40 minutes. It
moved 100,000 objects to another storage class in 40 seconds, and rclone had done a quarter of them
when we stopped it at 30 minutes.
[Every race](docs/benchmarks.md#other-bulk-jobs), including the ones it lost.

```bash
rayferry convert s3://logs/json s3://logs/parquet --to parquet  # CSV, JSON Lines, ORC, Avro too
rayferry check s3://data/train gs://backup/train --checksum    # every byte, at both ends
rayferry stage s3://models/llama /mnt/local_storage/llama       # onto every node's own disk
rayferry map s3://raw s3://cooked --fn mylib.jobs:clean          # your function, on every file
```

| Instead of | Run |
|---|---|
| A Ray Data script to turn CSV, JSON Lines, ORC or Avro into Parquet, or to resize and re-encode images | `rayferry convert` |
| A nightly job that compacts small Parquet or log files | `rayferry compact` |
| `rclone check` and `rclone hashsum` | `rayferry check` and `rayferry hash` |
| An S3 Batch Operations job to change storage classes, metadata or tags, or to run a Lambda function on every object | `rayferry rewrite`, and `rayferry map --lambda` with the same function |
| A script that packs training files into WebDataset shards | `rayferry pack`, and `unpack` to get them back out |
| A loop that runs a copy on every node of the cluster | `rayferry stage` |
| A restore job for archived objects, or a script that brings deleted ones back | `rayferry restore` and `rayferry undelete` |

[The command line](docs/cli.md) has every command. [The examples](examples/) show most of them,
and nearly all run on a laptop with no cloud account.

## How it works

<img src="assets/architecture.gif" width="800" alt="Animation of a copy from Amazon S3 to Google Cloud Storage. Ray tasks compare both listings, the driver batches small files and splits large ones into parts, and three Ray nodes copy them in parallel while reporting back to the driver.">

This is a copy from S3 to Google Cloud Storage. Ray tasks list both sides, the driver batches small
files and splits large ones into parts, and every node copies at once. [More on how it
works](docs/how-it-works.md).

## Safe to run on data you care about

- No file ever appears under its final name half-written. `--verify checksum` adds a CRC32C check of
  every byte.
- Run the same command again after a crash or Ctrl-C, and it continues from the parts that had
  already arrived.
- `move` deletes a source file only once its copy is written, and `sync` deletes only once every
  copy has succeeded. `delete` deletes each file only as it listed it: one changed since stays.
  `--max-delete` stops `sync` and `delete` from deleting more than you expect, and `--dry-run`
  lists what would go.
- `--max-cpus` leaves the rest of the cluster for your other jobs.
- It works between S3, Google Cloud Storage, Azure Blob Storage, local disks, shared filesystems and
  anything fsspec can open.

## From Python

```python
import rayferry

summary = rayferry.transfer("s3://my-data/train", "/mnt/nvme/train", max_cpus=64)
print(summary["files"], "files in", summary["seconds"], "seconds")

rayferry.convert("s3://logs/json", "s3://logs/parquet", to="parquet")
```

## Learn more

- [Getting started](docs/getting-started.md): install, first copy, credentials
- [Command line](docs/cli.md) and [Python API](docs/python-api.md)
- [Stores and their options](docs/stores.md)
- [Running on a cluster](docs/clusters.md)
- [Security and private networks](docs/security.md)
- [When things fail](docs/reliability.md), edge cases and limits
- [How it works](docs/how-it-works.md)
- [Benchmarks](docs/benchmarks.md), with every tool's settings and how to run them yourself
- [Examples](examples/) you can run without a cloud account
- [Development](docs/development.md)

Rayferry is at version 0.1 and runs on Linux and macOS. Azure support has only been tested against
the Azurite emulator so far. Licensed under [Apache-2.0](LICENSE).
