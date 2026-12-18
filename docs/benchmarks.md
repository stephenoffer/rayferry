# Benchmarks

Rayferry copied 11 TB from one S3 bucket to another in 51 seconds on eight machines. On one machine
it copied the same 11 TB in 77 seconds, where the fastest other tool we tried, s3p, took 468.

Each time is the median of several runs, with the range after it. Within each set of files the tools
took turns on the same machines, and we compared every copy with its source afterward, so a tool
that left files behind shows it. The slowest tools ran once each, in a later job on the same kind
of machine, and were stopped if they hadn't finished in 30 or 60 minutes. All of Rayferry's times are for commit `9116e57`. [How we
measured](#how-we-measured) has the versions, settings and machines.

## One machine

The tools took turns on one m6i.8xlarge, copying from one S3 bucket to another in the same region.
Every tool here has S3 make the copy, as Rayferry does, so no data crosses the machine's network.
They differ in how many copies they keep going at once, and in how they handle a file too large for
one request.

### 1.1 TB of Parquet files

<!-- chart one: 1.1 TB between S3 buckets in 22.5 seconds on one machine | 11,651 Parquet files. Each tool on one m6i.8xlarge. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-one-dark.svg">
  <img src="../assets/bench-one-light.svg" width="800" alt="Seconds to copy 1.1 TB between S3 buckets on one machine. Rayferry 22.5, s3p 58, s5cmd 110, rclone 442, s3sync 1,055.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults | 22.5 (18-36) | |
| s3p 3.7.2 | 500 copies at once, its default | 58 (54-60) | 2.6x faster |
| s5cmd 2.3.0 | 256 workers, its default | 110 (100-119) | 4.9x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 442 (431-463) | 20x faster |
| s3sync 1.65.0 | 256 workers; its default is 16 | 1,055 | 47x faster |
| AWS CLI 1.46.3 | its defaults | stopped at 60 min, 11,118 of 11,651 files copied | |
| rclone 1.76.1 | 4 transfers, its default | stopped at 60 min, 6,318 of 11,651 files copied | |

Rayferry ran eight times here, five times alongside s3p and s5cmd and three alongside rclone. The
others ran five times each and rclone three, except the last three rows, which ran once.

### 11 TB in files of 17.2 GB

<!-- chart big: 11 TB between S3 buckets in 77 seconds on one machine | 640 JSON Lines files of 17.2 GB. Each tool on one m6i.8xlarge. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-big-dark.svg">
  <img src="../assets/bench-big-light.svg" width="800" alt="Seconds to copy 11 TB between S3 buckets on one machine. Rayferry 77, s3p 468, rclone 1,201.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults | 77 (73-126) | |
| s3p 3.7.2 | 500 copies at once, its default | 468 (453-495) | 6.1x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 1,201 | 16x faster |
| rclone 1.76.1 | 4 transfers, its default | stopped at 30 min, 62 of 640 files copied | |
| AWS CLI 1.46.3 | its defaults | stopped at 30 min, 35 of 640 files copied | |
| s3sync 1.65.0 | 256 workers; its default is 16 | stopped at 30 min, 0 of 640 files copied | |
| s5cmd 2.3.0 | 256 workers, its default | can't | |

Rayferry and s3p ran three times each, and the rest once. When s3sync was stopped it was partway
through 256 of the files and hadn't finished any. S3 copies at most 5 GB in one request, so a larger file has
to be copied in parts. s5cmd doesn't do that inside S3: in an earlier run, on 16 December 2026, it
copied none of these files.

### A million files of mixed sizes

<!-- chart mixed: A million files between S3 buckets in 268 seconds on one machine | 1,052,042 files from under 64 KB to 50 GB, 1.2 TB in all. Each tool on one m6i.8xlarge. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-mixed-dark.svg">
  <img src="../assets/bench-mixed-light.svg" width="800" alt="Seconds to copy a million files between S3 buckets on one machine. Rayferry 268, s5cmd 441 without 37 files of 588 GB, s3p 443, s3sync 872, rclone 2,109.">
</picture>

| Tool | How | Seconds | Missing | Rayferry is |
|---|---|---|---|---|
| **Rayferry** | its defaults | 268 (221-315) | none | |
| s3p 3.7.2 | 500 copies at once, its default | 443 (441-445) | none | 1.7x faster |
| s5cmd 2.3.0 | 256 workers, its default | 441 (436-446) | 37 files, 588 GB | |
| s3sync 1.65.0 | 256 workers; its default is 16 | 872 | none | 3.3x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 2,109 | none | 7.9x faster |
| AWS CLI 1.46.3 | its defaults | stopped at 60 min, 34,930 of 1,052,042 files copied | | |
| rclone 1.76.1 | 4 transfers, its default | stopped at 60 min, 19,050 of 1,052,042 files copied | | |

Rayferry, s3p and s5cmd ran twice each, so each of their times is the average of two, and the rest
ran once. s5cmd failed on the 37 files over 5 GB, which hold 588 of the 1,215 GB. For about nine of
the AWS CLI's 60 minutes, a test of copying to a local disk ran on another machine, reading from
another folder of the same bucket.

## Eight machines

| Copy | Rayferry | Runs |
|---|---|---|
| 11 TB, 640 files of 17.2 GB | 51 s (44-56) | 5 |
| 1.1 TB, 11,651 Parquet files | 17 s (15-21) | 5 |
| 1.2 TB, 1,052,042 files of mixed sizes | 272 s (234-311) | 2 |

All three went from one S3 bucket to another in the same region, with S3 making the copy. 11 TB in
51 seconds is 1.7 Tbit/s.

None of the standard tools we tried spreads one copy inside S3 across several machines. In an
earlier run, on 16 December 2026 with commit `112e36b`, we split the 1.1 TB by size ourselves and
ran s5cmd on each of the eight machines: that took 18 seconds (15-18), the same as Rayferry then.

The mixed set has a million files under 64 KB and 37 over 5 GB, up to 50 GB. The small ones make it
a test of S3's request rate more than of the machines: 234 seconds is about 4,500 copies a second,
and one machine took about as long as eight, 268 seconds against 272.

## When the data passes through the machines

<!-- chart streamed: When every byte passes through the machines, JuiceFS is faster | 1.1 TB, 11,651 Parquet files, on eight machines. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-streamed-dark.svg">
  <img src="../assets/bench-streamed-light.svg" width="800" alt="Seconds to copy 1.1 TB on eight machines with every byte passing through them. JuiceFS 109, Rayferry 120.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| JuiceFS 1.4.2 sync | cluster mode, 256 threads a machine | 109 (105-118) | 10% slower |
| **Rayferry, told to stream** | every byte through the machines | 120 (118-124) | |

This is what a copy between two clouds has to do. JuiceFS keeps the network full from start to
finish, and Rayferry starts and ends more slowly. On the mixed set, streaming took Rayferry 297
seconds (295-300), against 272 when S3 made the copy.

## From S3 to a local disk

<!-- chart disk: From S3 to a local disk, JuiceFS was fastest | 47,342 files, 50 GB in all, to the NVMe disk of one m6id.8xlarge. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-disk-dark.svg">
  <img src="../assets/bench-disk-light.svg" width="800" alt="Seconds to copy 50 GB from S3 to a local disk on one machine. JuiceFS 40, s3sync 70, s5cmd 74, rclone 80, Rayferry 85, AWS CLI 292.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | 40 (39-41) | 2.1x slower |
| s3sync 1.65.0 | 256 workers; its default is 16 | 70 (70-72) | 1.2x slower |
| s5cmd 2.3.0 | 256 workers, its default | 74 (72-77) | 15% slower |
| rclone 1.76.1 | 64 transfers; its default is 4 | 80 (76-81) | 6% slower |
| **Rayferry** | its defaults | 85 (71-97) | |
| AWS CLI 1.46.3 | its defaults | 292 (274-295) | 3.4x faster |

Here every byte comes down the network to the disk, and Rayferry came fifth of six. The files are
a 50 GB sample of the mixed set, and each tool ran three times.

## What it costs

| For 1.1 TB within one AWS region | You pay for | Price |
|---|---|---|
| **Rayferry** | eight m6i.8xlarge and an m6i.2xlarge driver for 17 seconds | $0.06 |
| **Rayferry** | one m6i.8xlarge and an m6i.2xlarge driver for 22.5 seconds | about $0.01 |
| AWS DataSync, basic mode | $0.0125 per GB | about $14 |

That is for machines you already have running. A cluster started just for this copy also bills while
it starts and stops: ten minutes of the eight machines and the driver is $2.11. S3 charges for the
requests too, a few cents here, whichever tool makes them. Prices are AWS's list prices for
us-west-2 in December 2026. We have not timed DataSync, or S3 Batch Operations, which costs $0.25 a
job and $1 per million files.

## When to use something else

When every byte has to pass through your machines, as between two clouds, JuiceFS was faster on
eight machines. From S3 to a local disk on one machine, JuiceFS, s3sync, s5cmd and rclone were
all faster.

Rayferry is for copies inside a store, on one machine or many, for files over 5 GB, and for sets
that mix a million small files with huge ones, without working out settings for each.

## How we measured

The machines were m6i.8xlarge on AWS in us-west-2, each with 32 CPUs, 128 GB of memory and a 12.5
Gbit/s network. Rayferry's driver, which plans the copy and runs no copying, was on a smaller
m6i.2xlarge beside them. The other tools ran on the machines that copied, JuiceFS in its cluster
mode on all eight. The copies to a local disk ran on one m6id.8xlarge, which is an m6i.8xlarge
with a local NVMe disk, and Rayferry's driver shared that machine.

The sets were 11,651 Parquet files of ImageNet (1.1 TB); 640 JSON Lines files of 17.2 GB each (11
TB); and 1,052,042 files we generated, from under 64 KB to 50 GB (1.2 TB).

We timed each command from start to exit, with the tools already installed, and counted the copied
files after the clock stopped. A tool that was still running after 30 minutes on the 11 TB, or an
hour on the other sets, was stopped, and the table says how much it had copied. Rayferry ran with
its defaults. We gave the other tools more requests at once where their guides suggest it, and
[`benchmarks/baselines.py`](../benchmarks/baselines.py) has every setting.

Rayferry was timed on 17 December 2026, at commit `9116e57`.

## Run them yourself

You need machines on AWS, a Ray cluster on them for Rayferry with `rayferry[bench]` installed on every
node, and a bucket in the same region. From a checkout:

```bash
python benchmarks/gen_dataset.py s3://my-bucket/rayferry/data --scale 0.045 --max-gib 20
python benchmarks/run_bench.py s3://my-bucket/rayferry/data s3://my-bucket/rayferry/runs \
  --methods full-server,s3p,s5cmd,rclone --repeats 3 \
  --out s3://my-bucket/rayferry/results.json
```

`--scale 1.0` writes the full 1.2 TB set. In `--methods`, `full-server` is Rayferry with its
defaults and `full` is its streamed mode. `python benchmarks/charts.py` redraws the charts from the
tables on this page.

The copies go to a new folder under the second address. The script empties that folder between runs
and deletes it at the end, and touches nothing else there.

After each run it compares names and sizes with the source. The table it prints keeps complete
copies apart from partial ones and from those that ran out of time (`--timeout`, an hour unless you
say otherwise), because the time of half a copy says nothing about a whole one. For results you want
to publish, add `--crc-from s3://my-bucket/rayferry/data.manifest.parquet`: it reads every byte back
and checks it. The results file also records the commit, package versions and machine types.
