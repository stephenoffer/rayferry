<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Rayferry" height="80">
  </picture>
</h1>

**Your cluster shouldn't sit idle while it waits for data.**

Before a cluster can train, serve or crunch anything, its data has to get there. That wait is
expensive. You pay for every machine by the hour, yet while a copy runs most of them do nothing,
because most copy tools work from a single machine. Moving bytes from one bucket to another is
about the dullest job a cluster has. It shouldn't be the one holding everything else up.

Rayferry puts every machine in your Ray cluster to work on the copy. Eight machines moved 11 TB
between S3 buckets in 51 seconds, with no settings to tune first.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-faster-dark.svg">
  <img src="assets/bench-faster-light.svg" width="800" alt="How many times as fast Rayferry was as the fastest other tool we tried, on one machine. 11 TB between S3 buckets: 6.1 times. 100,000 files from S3 to Google Cloud Storage: 5.4 times. Google Cloud Storage to S3: 3.6 times. 1.1 TB between S3 buckets: 2.6 times. 50 GB inside Google Cloud Storage: 1.9 times. A million files between S3 buckets: 1.7 times. 50 GB between two AWS regions: 1.1 times.">
</picture>

In every race above, Rayferry beat each tool we tried, by up to 6x. We counted the files after
every copy, so no tool could win by leaving some behind. [See all the
results](docs/benchmarks.md).

## Try it

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://my-data/train gs://my-backup/train
```

No cluster? It runs on the machine you're on. Stopped halfway? Run the same command again and it
picks up where it left off.

## How it works

<img src="assets/architecture.gif" width="800" alt="Animation of a copy from Amazon S3 to Google Cloud Storage. Ray tasks compare both listings, the driver batches small files and splits large ones into parts, and three Ray nodes copy them in parallel while reporting back to the driver.">

This is a copy from S3 to Google Cloud Storage. When both ends are in the same store, the store can
do the copying itself, and the bytes never reach your nodes. [More on how it
works](docs/how-it-works.md).

## What it does

- Copies, moves and mirrors data between S3, Google Cloud Storage, Azure Blob Storage, local disks,
  shared filesystems and anything fsspec can open.
- Lets the store make the copy when both ends live in it, so the bytes never cross your network.
- Watches your network, disks and CPUs while it runs, and sizes the work to what they can take.
- Never leaves a half-written file under its final name. `--verify checksum` adds a CRC32C check.
- Shares the cluster: `--max-cpus` leaves the rest for your other jobs.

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
- [Benchmarks](docs/benchmarks.md), with every tool's settings and how to run them yourself
- [Examples](examples/) you can run without a cloud account
- [Development](docs/development.md)

Rayferry is at version 0.1 and runs on Linux and macOS. Azure support has only been tested against
the Azurite emulator so far. Licensed under [Apache-2.0](LICENSE).
