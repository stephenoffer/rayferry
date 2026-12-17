# Benchmarks

Rayferry copies 1.1 TB between S3 buckets in 18 seconds on eight machines, and needs no settings to
do it. Other cluster tools on the same machines took 102 seconds or more, unless we split up the
files for them or wrote the copying code ourselves.

In the tables, a time is the median of several runs, with the range after it. Every tool had the
same machines, and we compared every copy with its source, so a tool that left files behind shows
it. [How we measured](#how-we-measured) has the versions and settings.

## 1.1 TB between two S3 buckets

<!-- chart even: 1.1 TB between S3 buckets in 18 seconds | 11,651 Parquet files. Every tool on the same eight machines. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-even-dark.svg">
  <img src="../assets/bench-even-light.svg" width="800" alt="Seconds to copy 1.1 TB on eight machines. Rayferry 18, s5cmd split by hand 18, our own Ray Data pipeline 53, JuiceFS 102, Rayferry streaming 117, Ray Data tuned 126, Ray Data defaults 145.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | copies inside S3, its default | 18 (17-21) | |
| s5cmd 2.3.0 | inside S3, files split up by hand | 18 (15-18) | the same |
| Ray Data, our own pipeline | inside S3, calls S3's copy | 53 (52-54) | 3x faster |
| JuiceFS 1.4.2 sync | cluster mode, streams | 102 (100-106) | 5.7x faster |
| **Rayferry, told to stream** | every byte through the machines | 117 (115-118) | |
| Ray Data, tuned for I/O | streams | 126 (123-129) | 7x faster |
| Ray Data, defaults | streams | 145 (144-147) | 8x faster |

Rayferry sees that both ends are in S3 and has S3 do the copying, so no data crosses the machines'
network. JuiceFS and Ray Data's own reader always pull every byte through.

s5cmd ties, once someone has listed the files, shared them out by size and started it on each
machine. Our test script did that part.

When a copy has to stream, as between two clouds, JuiceFS is about 13% faster than Rayferry. It
keeps the network full from start to finish; Rayferry starts and ends more slowly.

## 1.2 TB of mixed files, S3 to S3

<!-- chart mixed: A million small files and 37 huge ones, none left behind | 1,052,042 files, 1.2 TB. The same eight machines. Striped: the copy was not complete. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-mixed-dark.svg">
  <img src="../assets/bench-mixed-light.svg" width="800" alt="Seconds to copy 1.2 TB of mixed files on eight machines. Rayferry streaming 304, Rayferry by default 425, both complete. s5cmd split by hand 565, missing 588 GB.">
</picture>

| Tool | How | Seconds | Missing | Rayferry is |
|---|---|---|---|---|
| **Rayferry, told to stream** | every byte through the machines | 304 (294-314) | none | |
| **Rayferry** | copies inside S3, its default | 425 (425-425) | none | |
| s5cmd 2.3.0 | inside S3, files split up by hand | 565 (495-635) | 588 GB | 1.3x faster |

A million of these files are under 64 KB, and 37 are over 5 GB, up to 50 GB. Each kind is hard for a
different reason, and Rayferry needs no settings for either.

s5cmd asks S3 for one copy per file, and S3 refuses that above 5 GB. Those 37 files hold 588 of the
1,215 GB, so it did about half the work. Against Rayferry told to stream, it took 1.9 times as long.

JuiceFS is not in the chart yet. With 256 threads a machine, the setting we used above, it asked S3
for more requests than S3 allows and left 188,023 files behind in one run and 393,195 in the other.
It reported the failure both times. We are testing gentler settings.

No tool can finish this set much under five minutes. S3 documents 3,500 writes a second for one key
prefix, which makes a million files take 286 seconds.

These are two runs each, taken in turn on one cluster. In earlier runs on clusters of its own,
Rayferry took 362 to 416 seconds streaming and 430 to 439 by default.

## 50 GB from S3 to one machine

47,342 files of the same mix, copied to the local disk of one m6id.8xlarge. Three runs each.

| Tool | Seconds | Rayferry is |
|---|---|---|
| JuiceFS 1.4.2 sync, 256 threads | 36 (36-38) | 1.8x slower |
| **Rayferry** | 63 (61-66) | |
| s5cmd 2.3.0 | 72 (70-75) | 1.1x faster |
| s3sync 1.65.0, 256 workers | 72 (71-73) | 1.1x faster |
| rclone 1.76.1, 64 transfers | 88 (80-93) | 1.4x faster |
| AWS CLI 1.46.3, tuned | 237 (223-250) | 3.8x faster |
| AWS CLI 1.46.3, defaults | 303 (298-312) | 4.8x faster |
| Ray Data, tuned for I/O | 354 (339-356) | 5.6x faster |
| Ray Data, defaults | 740 (702-764) | 12x faster |

JuiceFS wins on one machine. Part of the gap is that it exits before the data is on the disk: in the
run we looked at, 33.5 of the 49 GB had been written by then, and at the disk's 1.22 GB/s the rest
needs about 13 seconds more. Rayferry waits until every file is stored. That still leaves JuiceFS
ahead, because Rayferry takes several seconds to start and does not keep the disk busy throughout.

Ray Data is slow here because of the large files. It reads each one in a single task over one
connection, at 57 to 70 MB/s, and the largest is 17.9 GB. By default, files next to each other in
the listing also share a task, which put the two largest and all 90 of the next size down into one.

## What it costs

| For 1.1 TB within one AWS region | You pay for | Price |
|---|---|---|
| **Rayferry** | eight m6i.8xlarge for 18 seconds | $0.06 |
| AWS DataSync, basic mode | $0.0125 per GB | about $13 |

That is for a cluster you already have running. One started just for this copy also bills while it
starts and stops: ten minutes of all eight machines is $2.05. S3 charges for requests either way,
about $0.06 here. Prices are AWS's list prices for us-west-2 in December 2026, and we have not timed
DataSync. S3 Batch Operations is cheap too, at $0.25 a job and $1 per million files; we have not
timed it either.

## When to use something else

On one machine, use JuiceFS or s5cmd. Each is a single program to install, and JuiceFS was faster
than Rayferry. If you have a cluster and must stream large files of similar size, JuiceFS is a
little faster there too.

Rayferry is for when the copy is too big for one machine, the files are a mixture, or you would
rather not work out settings.

## How we measured

The cluster was eight m6i.8xlarge on AWS in us-west-2, each with 32 CPUs, 128 GB of memory and a
12.5 Gbit/s network. The m6id.8xlarge is the same machine with a local NVMe disk.

We timed each command from start to exit, with the tools already installed, and counted the copied
files after the clock stopped. The Ray Data times do include that count. Tools took turns on one
cluster, except Ray Data, which ran in a separate job on the same machines. Rayferry's one-machine
time is for its streaming mode, the only one that applies there.

Rayferry's times are for commit `112e36b`, before a fix that makes `sync` safer and adds checks to
every copy. We are timing the new version.

Rayferry ran without any tuning. We raised the other tools' limits where that helped, and
[`benchmarks/baselines.py`](../benchmarks/baselines.py) has every setting.

## Run them yourself

You need a Ray cluster on AWS with `rayferry[bench]` installed on every node, and a bucket in the
same region. From a checkout on the head node:

```bash
python benchmarks/gen_dataset.py s3://my-bucket/rayferry/data --scale 0.045 --max-gib 20
python benchmarks/run_bench.py s3://my-bucket/rayferry/data s3://my-bucket/rayferry/runs \
  --methods full-server,full,s5cmd-nodes,juicefs-nodes --repeats 3 \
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
