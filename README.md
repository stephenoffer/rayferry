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

**Bulk data jobs in minutes, not overnight.**

Moving a data lake to another cloud. Turning raw JSON into Parquet. Joining the small files that
slow down every query. Proving a backup is complete before you delete the original. Each of these
touches every file you have. Copy tools do it from one machine, which can take hours while the rest
of your cluster sits idle, and the alternative is a batch job you write, size and tune yourself.

Rayferry runs them on every machine in your Ray cluster at once. If you use Ray, you already have
everything it needs: install it with pip and point it at a bucket. It works out how much each
machine and each store can take, so there is nothing to tune.

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://old-lake gs://new-lake
```

No cluster? It runs on the machine you're on. Stopped halfway? Run the same command again and it
picks up where it left off.

## What it does for you

### Move a data lake in minutes, not a weekend

A migration to a new account, region or cloud, or a fresh backup, means copying every object you
have. With its defaults, the AWS CLI had copied 35 of 640 files, 11 TB in all, when we stopped it
after 30 minutes.

```bash
rayferry copy s3://old-lake s3://new-lake
```

Rayferry copied the same 11 TB in 77 seconds on one machine, and in 51 seconds on eight. From S3 to
Google Cloud Storage it was 5.4 times as fast as rclone. Copying 1.1 TB took $0.06 of machine time,
where AWS DataSync charges about $14.

### Turn raw files into tables and training sets

Events land as JSON Lines and CSV, and images as JPEG. Before anyone can query or train on them,
they have to be converted, which usually means writing a job for it and sizing a cluster to run it.

```bash
rayferry convert s3://raw/events s3://lake/events --to parquet
```

On eight machines, Rayferry turned 172 GB of JSON Lines into Parquet in 48 seconds, and re-encoded
100,000 JPEGs as WebP in 37 seconds. A large JSON Lines or CSV file is cut into parts converted
side by side, so one 17 GB file keeps many machines busy. `rayferry pack` writes WebDataset shards for training, and
`rayferry map` runs your own Python function on every file.

### Fix the small-files problem

Streaming jobs and partitioned writes leave folders of thousands of tiny Parquet and log files.
Every query has to list and open each one, and every request costs.

```bash
rayferry compact s3://lake/events s3://lake/events-compacted --max-size 64M
```

On one machine, Rayferry joined 20,000 Parquet files holding 160 million rows into 10 files in 19
seconds, and kept each partition's folder apart. With `--replace`,
the small files are deleted once their rows are safely in the new ones.

### Cut the storage bill

Data nobody reads still sits in the most expensive storage class. Moving millions of objects to a
cheaper one means setting up an S3 Batch Operations job, or a script that runs for hours.

```bash
rayferry rewrite s3://lake/2024 --set storage_class=STANDARD_IA
```

Rayferry moved 100,000 objects to Infrequent Access in 40 seconds. rclone had done a quarter of
them when we stopped it at 30 minutes. `rayferry delete` with `--min-age 365d` clears out old
data, and with `--max-delete` it deletes nothing if more would go than you said. `rayferry restore`
brings archived objects back.

### Prove a copy is complete before you delete the original

A migration sign-off, a backup test and an audit all ask the same question: did every file arrive
intact? Answering it means reading everything, at both ends.

```bash
rayferry check s3://lake gs://lake-backup --checksum
```

Rayferry reads both sides, compares a CRC32C of every byte, and lists what is missing, different or
extra, with an exit code your pipeline can act on. On 100,000 files it was 1.4 times as fast as
`rclone check`. `rayferry hash` writes a SHA-256 of every file to a Parquet manifest, 1.9 times as
fast as rclone.

### And more

- `rayferry stage` puts a model or dataset on every node's own disk, and a rerun copies only what
  a node lacks.
- `rayferry map --lambda` runs an AWS Lambda function written for S3 Batch Operations on every
  object, with no Batch Operations job to set up. Give it the handler instead of the ARN and it
  runs on your cluster's own machines, with no Lambda bill.
- `rayferry sync` mirrors a folder, and `--dry-run` shows what it would delete first.
- `rayferry unpack` turns tar and zip archives back into files, and `undelete` brings back deleted
  objects where the store keeps them.

[The command line](docs/cli.md) has every command and option. [The examples](examples/) show most
of them, and nearly all run on a laptop with no cloud account.

## Why it's this fast

- **Every machine works.** Most tools for these jobs run on one machine. Rayferry spreads one job
  across your whole Ray cluster: eight machines moved 11 TB at 1.7 Tbit/s.
- **The bytes stay in the store.** When both ends are in S3, or both in Google Cloud Storage, the
  store makes each copy itself, so your network carries requests instead of data.
- **It sizes the work from your files.** From each file's size and type, Rayferry predicts what it
  will ask of every network card, disk, CPU and store, then packs the work to fit. There's no
  `--transfers` or `--concurrency` to guess.
- **It learns as it runs.** It measures what each machine and store really delivers, corrects its
  predictions with every task that finishes, and backs off as soon as a store says to slow down.

## The numbers

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-faster-dark.svg">
  <img src="assets/bench-faster-light.svg" width="800" alt="How many times as fast Rayferry was as the fastest other tool we tried, on one machine. 11 TB between S3 buckets: 6.1 times. 100,000 files from S3 to Google Cloud Storage: 5.4 times. Google Cloud Storage to S3: 3.6 times. 1.1 TB between S3 buckets: 2.6 times. 50 GB inside Google Cloud Storage: 1.9 times. A million files between S3 buckets: 1.7 times. 50 GB between two AWS regions: 1.1 times.">
</picture>

Each bar is one copy on one machine, against the fastest other tool we tried in it: s3p, s5cmd,
rclone, s3sync, JuiceFS or the AWS CLI. We counted the files after every copy, so no tool could win
by leaving some behind. [All the results](docs/benchmarks.md), with every tool's settings and the
other jobs' races, include the races Rayferry lost.

## Rayferry and Ray Data

Rayferry is built on Ray, and it works alongside Ray Data rather than in place of it. Rayferry
works on whole files: it moves them, converts them one at a time, joins small ones and checks them.
Ray Data works on the rows inside them: transforms, joins, batch inference on GPUs, and streaming
data into training. A common pipeline uses both. Rayferry lands the raw files where the cluster is
and turns them into Parquet, and Ray Data reads that Parquet into training or inference.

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

rayferry.convert("s3://raw/events", "s3://lake/events", to="parquet")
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
