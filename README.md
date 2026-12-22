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

Moving a data lake to another cloud, turning raw JSON into Parquet, joining small files, proving a
backup is complete: each of these touches every file you have. Copy tools do it from one machine,
which can take hours while the rest of your cluster sits idle.

Rayferry runs these jobs on every machine in your Ray cluster at once. It works out how much each
machine and each store can take, so there is nothing to tune.

## Quick start

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://old-lake gs://new-lake
```

From Python:

```python
import rayferry

summary = rayferry.transfer("s3://my-data/train", "/mnt/nvme/train", max_cpus=64)
print(summary["files"], "files in", summary["seconds"], "seconds")
```

No cluster? It runs on the machine you're on. It works between S3, Google Cloud Storage, Azure
Blob Storage, local disks, shared filesystems and anything fsspec can open.

## What it does

### Move a data lake

A migration to a new account, region or cloud means copying every object you have.

```bash
rayferry copy s3://old-lake s3://new-lake
```

Rayferry copied 11 TB between S3 buckets in 77 seconds on one machine, and in 51 on eight. The AWS
CLI, with its defaults, had copied 35 of the 640 files when we stopped it after 30 minutes.
Copying 1.1 TB took $0.06 of machine time, where AWS DataSync charges about $14.

### Turn raw files into tables

Raw JSON Lines, CSV and JPEG files have to be converted before anyone can query or train on them.

```bash
rayferry convert s3://raw/events s3://lake/events --to parquet
```

On eight machines, Rayferry turned 172 GB of JSON Lines into Parquet in 48 seconds, and re-encoded
100,000 JPEGs as WebP in 37 seconds. Large JSON Lines and CSV files are split, so one 17 GB file
keeps many machines busy.

### Fix the small-files problem

Streaming jobs leave folders of thousands of tiny files, and every query has to open each one.

```bash
rayferry compact s3://lake/events s3://lake/events-compacted --max-size 64M
```

On one machine, Rayferry joined 20,000 Parquet files holding 160 million rows into 10 files in 19
seconds, keeping each partition's folder apart. With `--replace`, it deletes the small files once
their rows are safely in the new ones.

### Cut the storage bill

Data nobody reads still sits in the most expensive storage class.

```bash
rayferry rewrite s3://lake/2024 --set storage_class=STANDARD_IA
```

Rayferry moved 100,000 objects to Infrequent Access in 40 seconds. rclone had done a quarter of
them when we stopped it at 30 minutes.

### Prove a copy is complete before you delete the original

A migration sign-off, a backup test and an audit all ask whether every file arrived intact.

```bash
rayferry check s3://lake gs://lake-backup --checksum
```

Rayferry reads both sides, compares a CRC32C of every byte, and lists what is missing, different or
extra, with an exit code your pipeline can act on. On 100,000 files it was 1.4 times as fast as
`rclone check`.

### Everything else

| Command | What it does |
|---|---|
| `move`, `sync` | Move files, or mirror a folder. `--dry-run` shows what would be deleted first. |
| `delete` | Clear out old data with `--min-age 365d`. With `--max-delete`, it deletes nothing if more would go than you said. |
| `hash` | Write a SHA-256 of every file to a Parquet manifest, 1.9 times as fast as rclone. |
| `restore`, `undelete` | Bring back archived objects, or deleted ones where the store keeps them. |
| `map` | Run your own Python function on every file. `--lambda` runs a Lambda function written for S3 Batch Operations with no Batch Operations job; given the handler instead of the ARN, it runs on your cluster with no Lambda bill. |
| `pack`, `unpack` | Write WebDataset shards for training, or turn tar and zip archives back into files. Run again with the same state directory, `unpack` does only new or changed archives. |
| `stage` | Put a model or dataset on every node's own disk. A rerun copies only what a node lacks. |

[The command line](docs/cli.md) has every command and option. [The examples](examples/) show most
of them, and nearly all run on a laptop with no cloud account.

## Benchmarks

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-faster-dark.svg">
  <img src="assets/bench-faster-light.svg" width="800" alt="How many times as fast Rayferry was as the fastest other tool we tried, on one machine. 11 TB between S3 buckets: 6.1 times. 100,000 files from S3 to Google Cloud Storage: 5.4 times. Google Cloud Storage to S3: 3.6 times. 1.1 TB between S3 buckets: 2.6 times. 50 GB inside Google Cloud Storage: 1.9 times. A million files between S3 buckets: 1.7 times. 50 GB between two AWS regions: 1.1 times.">
</picture>

Each bar is one copy on one machine, against the fastest other tool we tried in it: s3p, s5cmd,
rclone, s3sync, JuiceFS or the AWS CLI. We counted the files after every copy, so no tool could win
by leaving some behind. [All the results](docs/benchmarks.md), with every tool's settings and the
other commands' races, include the races Rayferry lost.

## How it works

<img src="assets/architecture.gif" width="800" alt="Animation of a copy from Amazon S3 to Google Cloud Storage. Ray tasks compare both listings, the driver batches small files and splits large ones into parts, and three Ray nodes copy them in parallel while reporting back to the driver.">

Ray tasks list both sides, the driver batches small files and splits large ones into parts, and
every node copies at once: eight machines moved 11 TB at 1.7 Tbit/s. When both ends are in S3, or
both in Google Cloud Storage, the store makes each copy itself and your network carries only
requests.

There is no `--transfers` or `--concurrency` to guess. From each file's size and type, Rayferry
predicts what the work will ask of every network card, disk, CPU and store, and packs it to fit. As
it runs, it measures what each one really delivers, corrects its predictions with every task that
finishes, and backs off as soon as a store says to slow down. [More on how it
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

## Rayferry and Ray Data

Rayferry is built on Ray and works alongside Ray Data. Rayferry works on whole files: moving,
converting, joining and checking them. Ray Data works on the rows inside them: transforms, joins,
batch inference on GPUs, and streaming into training. A common pipeline lands and converts the raw
files with Rayferry, then reads the Parquet with Ray Data.

## Documentation

- [Getting started](docs/getting-started.md): install, first copy, credentials
- [Command line](docs/cli.md), [Python API](docs/python-api.md) and [examples](examples/)
- [Stores and their options](docs/stores.md), [running on a cluster](docs/clusters.md) and
  [security and private networks](docs/security.md)
- [When things fail](docs/reliability.md), [how it works](docs/how-it-works.md) and
  [benchmarks](docs/benchmarks.md), with how to run them yourself
- [Development](docs/development.md)

Rayferry is at version 0.1 and runs on Linux and macOS. Azure support has only been tested against
the Azurite emulator so far. Licensed under [Apache-2.0](LICENSE).
