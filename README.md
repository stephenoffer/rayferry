<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Rayferry" height="80">
  </picture>
</h1>

**Move millions of files between clouds, buckets and disks, using every machine in your Ray cluster.**

Rayferry copied 11 TB from one S3 bucket to another in 43 seconds on eight machines. On one machine
it copied 1.1 TB in 23 seconds, and the next fastest tool we tried took 53.

You don't tune it. It measures the network, disks and CPUs while it copies, then gives each Ray
task the share of the machine it can really use.

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"

rayferry copy s3://my-data/train gs://my-backup/train
```

Stopped halfway? Run the same command again and it carries on from there. No cluster? It runs on
the machine you're on.

## How fast

**11 TB in 43 seconds is a quarter of a terabyte every second.** That took eight machines, but
Rayferry is ahead on one machine too:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-readme-dark.svg">
  <img src="assets/bench-readme-light.svg" width="800" alt="Seconds to copy 1.1 TB between S3 buckets on one machine. Rayferry 23, s3p 53, s5cmd 124, rclone 402.">
</picture>

Other sizes and setups, including the two where another tool won:

| Copy | Machines | Rayferry | Fastest other tool we tried |
|---|---|---|---|
| 11 TB between S3 buckets, 640 files | 8 | **43 s** | not timed |
| 11 TB between S3 buckets, 640 files | 1 | **235 s** | s3p, 438 s (one run each) |
| 1.1 TB between S3 buckets, 11,651 files | 8 | **16 s** | s5cmd, 18 s, with the files split up by hand |
| 1.1 TB between S3 buckets, 11,651 files | 1 | **23 s** | s3p, 53 s |
| 1.2 TB between S3 buckets, 1,052,042 files | 8 | **290 s** | neither tool we tried copied everything |
| 1.1 TB streamed through the machines | 8 | 118 s | **JuiceFS, 102 s** |
| 50 GB from S3 to a local disk, 47,342 files | 1 | 63 s | **JuiceFS, 36 s** |

Between two S3 buckets, Rayferry has S3 do the copying, so the data never crosses your network. When
the data does have to pass through your machines, JuiceFS is faster.

We compared every copy with its source, and Rayferry left nothing behind in any of these. On the
million files, s5cmd left out 588 GB, because it can't copy files over 5 GB inside S3. JuiceFS, with
the 256 threads a machine we gave it, ran into S3's request limit and reported that it had failed.

<details>
<summary>Tools, settings and machines for the chart</summary>

<!-- chart readme: 1.1 TB between S3 buckets in 23 seconds | 11,651 Parquet files on one machine. No tool left a file behind. Shorter is better. -->
| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults | 23 (23-26) | |
| s3p 3.7.2 | 500 copies at once, its default | 53 (53-54) | 2.3x faster |
| s5cmd 2.3.0 | 256 workers, its default | 124 (101-128) | 5.4x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 402 (398-409) | 17x faster |

Each time is the median of three runs, with the range after it. The tools took turns on one
m6i.8xlarge in AWS us-west-2, with 32 CPUs and a 12.5 Gbit/s network. Rayferry's driver, which
plans the copy, ran on a second, smaller machine.

</details>

[The benchmarks](docs/benchmarks.md) have more tools, what a copy costs, and how to run them
yourself.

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
