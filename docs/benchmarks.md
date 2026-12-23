# Benchmarks

Rayferry copied 11 TB from one S3 bucket to another in 51 seconds on eight machines, 1.7 Tbit/s.
On one machine it copied the same 11 TB in 77 seconds. The fastest other tool we tried, s3p, took
468, rclone took 1,201, and s5cmd can't copy files that large inside S3. Copying 1.1 TB this way
cost [$0.06 of machine time](#what-it-costs), where AWS DataSync charges about $14.

Its other commands run jobs on whole files that teams otherwise script: converting, compacting,
hashing, checking and changing storage classes. On eight machines it turned 172 GB of JSON Lines
into Parquet in 48 seconds, and 100,000 JPEGs into WebP in 37. [Other bulk jobs](#other-bulk-jobs)
has every race, and the tools we compared it with.

Each time is the median of several runs, with the range after it. Within each set of files the tools
took turns on the same machines, and we compared every copy with its source afterward, so a tool
that left files behind shows it. The slowest tools ran once each, in a later job on the same kind
of machine, and were stopped if they hadn't finished in 30 or 60 minutes. Rayferry's times are for
commit `9116e57`, for `d67d719` in most of the races added on 18 December, for `de797cc` from S3
to a local disk, for `f2ccb64` when every byte passed through the machine inside Google Cloud
Storage, and for `f0ffd64`, on 21 December, when every byte passed through eight machines. The
other bulk jobs ran on 19 December. [How we measured](#how-we-measured) has the
versions, settings and machines.

## At a glance

<!-- chart faster: Times faster than the fastest other tool we tried | One machine each, two to eight runs per tool. Longer is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-faster-dark.svg">
  <img src="../assets/bench-faster-light.svg" width="800" alt="How many times as fast Rayferry was as the fastest other tool we tried, on one machine. 11 TB between S3 buckets: 6.1 times. 100,000 files from S3 to Google Cloud Storage: 5.4 times. Google Cloud Storage to S3: 3.6 times. 1.1 TB between S3 buckets: 2.6 times. 50 GB inside Google Cloud Storage: 1.9 times. A million files between S3 buckets: 1.7 times. 50 GB between two AWS regions: 1.1 times.">
</picture>

| Copy | Rayferry | Fastest other tool | Their time | Times faster |
|---|---|---|---|---|
| 11 TB between S3 buckets | 77 s | s3p | 468 s | 6.1 |
| 100,000 files, S3 to Google Cloud | 76 s | rclone | 409 s | 5.4 |
| 26.5 GB, Google Cloud to S3 | 30 s | rclone | 107 s | 3.6 |
| 1.1 TB between S3 buckets | 22.5 s | s3p | 58 s | 2.6 |
| 50 GB inside Google Cloud | 54 s | rclone | 105 s | 1.9 |
| A million files between S3 buckets | 268 s | s3p | 443 s | 1.7 |
| 50 GB between AWS regions | 79 s | JuiceFS | 90 s | 1.1 |

These are the races Rayferry won. The rest of this page has every race we ran, including the ones
where another tool was faster.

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

<!-- chart streamed: When every byte passes through the machines, Rayferry and JuiceFS tie | 1.1 TB, 11,651 Parquet files, on eight machines. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-streamed-dark.svg">
  <img src="../assets/bench-streamed-light.svg" width="800" alt="Seconds to copy 1.1 TB on eight machines with every byte passing through them. Rayferry 102, JuiceFS 102.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry, told to stream** | every byte through the machines | 102 (101-102) | |
| JuiceFS 1.4.2 sync | cluster mode, 256 threads a machine | 102 (101-103) | as fast |

This is what a copy between two clouds has to do. Both tools kept the eight network cards full for
most of the copy: in the samples taken each second during the first race on 21 December, the eight
machines received about 99 Gbit/s in all with either one. JuiceFS starts sooner: it moves data
within two seconds, where Rayferry sends its first copies about 3 seconds in, after checking every
machine. Run for run, Rayferry was a second faster twice and a second slower once. That day, in six
jobs that tried versions of these changes, JuiceFS copied this set 18 times and Rayferry 20: 3 of
JuiceFS's copies ended with a file wrong or missing, and none of Rayferry's. On the mixed set, streaming took Rayferry 297 seconds (295-300), against 272 when S3
made the copy.

## From S3 to a local disk

<!-- chart disk: From S3 to a local disk, JuiceFS was fastest | 47,342 files, 50 GB in all, to the NVMe disk of one m6id.8xlarge. Shorter is better. -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/bench-disk-dark.svg">
  <img src="../assets/bench-disk-light.svg" width="800" alt="Seconds to copy 50 GB from S3 to a local disk on one machine. JuiceFS 37, Rayferry 55, s3sync 71, s5cmd 75, rclone 82, AWS CLI 290.">
</picture>

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | 37 (37-38) | 1.5x slower |
| **Rayferry** | its defaults | 55 (52-57) | |
| s3sync 1.65.0 | 256 workers; its default is 16 | 71 (70-72) | 1.3x faster |
| s5cmd 2.3.0 | 256 workers, its default | 75 (75-128) | 1.4x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 82 (79-91) | 1.5x faster |
| AWS CLI 1.46.3 | its defaults | 290 (278-298) | 5.3x faster |

Here every byte comes down the network to the disk, and Rayferry came second of six. The files are
a 50 GB sample of the mixed set, and each tool ran three times, Rayferry at commit `de797cc`.

JuiceFS doesn't wait for the disk. It renames each file into place without asking the disk to keep
it, so when it exits, some of what it wrote is still in memory. In an earlier run of this race,
going by the disk's counters, about 32 of the 49.5 GB had reached the disk when JuiceFS exited.
Rayferry has each file on the disk before it gives it its name, and the disk takes 1.2 GB/s, so
the copy can't take much less than 43 seconds that way.

## Between clouds

Each copy ran on one machine in the destination's cloud, with Rayferry's driver beside it: an
n2-standard-32 in Google Cloud's us-central1, or an m6i.8xlarge in AWS us-west-2. Both read public
data, so the machines needed no account in the other cloud. Every tool ran three times.

### From S3 to Google Cloud Storage

The 100,000 files of ImageNet's test set, 13.6 GB, from `s3://ray-example-data` in us-west-2.

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults | 76 (75-78) | |
| rclone 1.76.1 | 64 transfers; its default is 4 | 409 (371-412) | 5.4x faster |
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | can't | |

### From Google Cloud Storage to S3

365 files, 26.5 GB, from Google's public samples at
`gs://cloud-samples-data/ai-platform/built-in/image`.

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults | 30 (30-31) | |
| rclone 1.76.1 | 64 transfers; its default is 4 | 107 (74-152) | 3.6x faster |
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | can't | |

JuiceFS asks for an account in a bucket's cloud even when the bucket is public, and these machines
had none there.

## Inside Google Cloud Storage

The 50 GB sample, 47,342 files, written to a Google Cloud bucket and copied to another folder of it
on one n2-standard-32. Three runs each.

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | its defaults: Google Cloud makes the copy | 54 (53-56) | |
| rclone 1.76.1 | 64 transfers; its default is 4 | 105 (89-160) | 1.9x faster |
| gcloud storage 595.0.0 | its defaults | 106 (104-106) | 2x faster |

With every byte passing through the machine:

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry, told to stream** | every byte through the machine | 51 (51-52) | |
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | 311 (281-333) | 6.1x faster |

## Between AWS regions

The 50 GB sample, from S3 in us-west-2 to S3 in us-east-1, on one m6i.8xlarge in us-west-2 with
Rayferry's driver beside it. Every tool was told both regions. Three runs each.

| Tool | How | Seconds | Missing | Rayferry is |
|---|---|---|---|---|
| JuiceFS 1.4.2 sync | streams, 256 threads | 91 (91-92) | none | 1.5x slower |
| **Rayferry** | its defaults then: S3 makes the copy | 138 (136-204) | none | |
| s3sync 1.65.0 | S3 makes the copy, 256 workers | 308 (294-323) | none | 2.2x faster |
| rclone 1.76.1 | streams, 64 transfers | 381 (357-384) | none | 2.8x faster |
| s5cmd 2.3.0 | 256 workers, its default | 813 (813-824) | 1 file | 5.9x faster |
| AWS CLI 1.46.3 | its defaults | stopped at 30 min | about 35,000 files | |

Here JuiceFS, which streams every byte through the machine, was faster than every tool that had S3
make the copy. So we timed Rayferry streaming too, against JuiceFS again, in a second job:

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| **Rayferry** | streams, its default between regions now | 79 (78-89) | |
| JuiceFS 1.4.2 sync | streams, 256 threads | 90 (90-91) | 1.1x faster |

Rayferry streams between regions by default since then. [Stores](stores.md#copies-inside-one-store)
says when it lets the store make the copy.

## From a local disk to S3

The 50 GB sample, from the NVMe disk of one m6id.8xlarge to S3, with the page cache emptied before
each run so every tool read from the disk. Three runs each.

| Tool | How | Seconds | Missing | Rayferry is |
|---|---|---|---|---|
| s3sync 1.65.0 | 256 workers; its default is 16 | 36 (35-37) | none | 1.4x slower |
| JuiceFS 1.4.2 sync | 256 threads; its default is 10 | 45 (45-45) | 66 to 71 files each run | |
| **Rayferry** | its defaults | 51 (50-51) | none | |
| s5cmd 2.3.0 | 256 workers, its default | 64 (64-64) | none | 1.3x faster |
| rclone 1.76.1 | 64 transfers; its default is 4 | 115 (113-121) | none | 2.3x faster |
| AWS CLI 1.46.3 | its defaults | 248 (243-250) | none | 4.9x faster |

## Small copies

One file of 1 MB, and 100 files of 1 MB, between two S3 folders on one m6id.8xlarge. Five runs each.
Rayferry took 4 seconds every time. s5cmd, rclone, s3sync and JuiceFS took a second or less, and the
AWS CLI one or two. Nearly all of Rayferry's 4 seconds go to starting up: loading, joining the Ray
cluster and checking the machine.

Since 22 December each machine's check starts as soon as Ray is there, and one of them reads the
first page of the listing. That day, copying 10,000 small files (0.3 GB) from S3 to the NVMe disk of
one m6id.8xlarge took 10 seconds (9-10) from start to exit in three rounds, taking turns with the
commit before, which took 11 (11-12). The listing ended 0.5 to 1 second sooner.

## A sync with nothing to copy

Each tool first copied the 50 GB sample into a folder of its own, then ran the same command three
more times. By then nothing was left to copy, so these times are for comparing the two sides.

| Tool | Command | Seconds |
|---|---|---|
| s3sync 1.65.0 | its own, 256 workers | 1 (1-1) |
| JuiceFS 1.4.2 | `sync`, 256 threads | 1 (1-1) |
| s5cmd 2.3.0 | `sync`, 256 workers | 5 (5-6) |
| **Rayferry** | `copy`, its defaults | 18 (18-19) |
| AWS CLI 1.46.3 | `sync`, its defaults | 18 (17-19) |
| rclone 1.76.1 | `copy`, 64 transfers | 104 (89-107) |

s5cmd left one file out in all four of its runs. Rayferry sent no copies in these runs: its 18
seconds went to starting up and comparing the two listings.

Rayferry starts and lists faster now. On 21 December, on one m6id.8xlarge with its driver on that
machine, the same sync took it 8 seconds (7-8) in three runs: about 4 to start, and 3 to 4 to list
and compare. Taking turns with those runs, the commit before `e0fdfad`, which reads the times in a
listing faster, took 9 (8-9).

## Other bulk jobs

Rayferry's other commands raced another way of doing the same job, inside S3 in us-west-2: rclone
where it has the command, and otherwise a Ray Data pipeline that reads each file whole and writes
it back. That is not the work Ray Data is built for. It is made for the rows inside files:
transforms, joins, batch inference and feeding training, none of which Rayferry does. These races
measure whole-file jobs written as pipelines, not Ray Data at its own work. The
tools took turns on the same machines, and after each run we counted what it had done: the objects
left, the outputs written, or the rows in them. The times are the median of two runs, or of three
for deleting and hashing, with the range after it.

| Job | Rayferry | Fastest other tool | Their time | Times faster |
|---|---|---|---|---|
| JPEG to WebP, 100,000 images | 37 s | Ray Data | 302 s | 8.2 |
| Gzip 100,000 small files | 43 s | Ray Data | 319 s | 7.5 |
| Compact 20,000 Parquet files | 19 s | Ray Data | 102 s | 5.3 |
| Gzip 1,000 files of 168 MB | 51 s | Ray Data | 205 s | 4.1 |
| SHA-256 of 100,000 small files | 25 s | rclone | 48 s | 1.9 |
| Check 100,000 small files | 62 s | rclone | 90 s | 1.4 |
| Pack 100,000 images into shards | 52 s | Ray Data | 64 s | 1.2 |

Two more races don't fit the chart. Moving 100,000 objects to another storage class took Rayferry
40 seconds; rclone had done a quarter of them when we stopped it at 30 minutes. And Ray Data hadn't
finished turning 172 GB of JSON Lines into Parquet after 40 minutes, where Rayferry took 48
seconds. The sections below have every race, including the ones Rayferry didn't win.

### Changing the storage class

Each object moved to STANDARD_IA with a copy onto itself that S3 makes, on one m6id.8xlarge. A
fresh copy of the objects before each run.

| Objects | Tool | How | Seconds | Left |
|---|---|---|---|---|
| 100,000 small ones, 3.3 GB | **Rayferry** | `rewrite --set storage_class=STANDARD_IA` | 40 (38-41) | none |
| | rclone 1.76.1 | `settier`, 64 transfers | stopped at 30 min | about 75,000 |
| 1,000 of 168 MB, 168 GB | **Rayferry** | the same | 10 (9-10) | none |
| | rclone 1.76.1 | the same | stopped at 30 min | 67 and 92 |

### Checking a copy

Two copies of the same objects, read whole at both ends and compared, on one m6id.8xlarge.

| Objects | Tool | How | Seconds | Rayferry is |
|---|---|---|---|---|
| 100,000 small ones | **Rayferry** | `check --checksum` | 62 (61-63) | |
| | rclone 1.76.1 | `check --download`, 64 checkers | 90 (88-92) | 1.4x faster |
| 1,000 of 168 MB | rclone 1.76.1 | the same | 222 (220-223) | 3% slower |
| | **Rayferry** | the same | 228 (227-229) | |

Both tools found the copies alike. On the large objects both read 336 GB at about 1.5 GB/s, which
is all the machine's network takes.

### Deleting

100,000 small objects, 3.3 GB, copied fresh before each run, on one m6id.8xlarge. On 21 December,
three rounds of each in turn, and every run deleted every object.

| Tool | How | Seconds | Rayferry is |
|---|---|---|---|
| rclone 1.76.1 | `delete --fast-list`, 64 checkers | 38 (38-39) | 1.3x slower |
| **Rayferry** | `delete` | 48 (47-51) | |
| Rayferry | `delete --max-delete 10000000` | 68 (68-76) | 1.4x faster |

Rayferry deletes as it lists, unless `--max-delete` has it count everything first, so that it can
refuse the whole job. Its listing took about 10 seconds here, and 17 to 20 the way `--max-delete`
listed then, two listings a machine. Since then that runs sixteen a machine, as the run's own
listing does while nothing else runs: in three more rounds that day, taking turns, `--max-delete`
took 52 seconds (48-53) where two a machine took 65 (61-72), and listed in 5 to 6 seconds instead of
16 to 18. Each object is deleted only as the version listed, so one written again since then stays.
Until 20 December Rayferry sent up to 1,000 a request, as s5cmd does, and S3 answered those batches
with SlowDown from about 2,000 a second, with the versions or without: that day, listing first,
batches took 164 seconds (72-166) and single deletes 79 (59-79). One object a request, as rclone
sends them, S3 took 950 a second from a single process without a throttle, so on AWS Rayferry now
sends each object a request of its own, 64 at once a task. S3 still throttled some of them near
3,000 a second, after which Rayferry sent fewer for a while. That pause pays for itself: in three
rounds taking turns, deleting as listed took 46 seconds each time with S3's estimate cut to 0.7 of
itself on a throttle, as Rayferry does, 45 to 46 cut to 0.85, and 46 to 92 not cut at all. On 19 December rclone took 40 seconds
(39-40), Rayferry with batches 65 (63-105), and s5cmd's `rm` with 256 workers 108 (56-118).
On 22 December, with each request to S3 sent once and an object S3 throttled sent once more within
a second, Rayferry took 45 seconds (44-46) in five rounds, and rclone 40 (39-41) in three rounds
earlier that day. Sent once and left to the run when throttled, Rayferry took 48 (45-49).

### Hashing every file

The SHA-256 of every byte, with each file's name, on one m6id.8xlarge. Rayferry wrote them to a
Parquet file; rclone printed them. Three runs each.

| Objects | Tool | How | Seconds | Rayferry is |
|---|---|---|---|---|
| 100,000 small ones, 3.3 GB | **Rayferry** | `hash --algo sha256` | 25 (25-25) | |
| | rclone 1.76.1 | `hashsum sha256 --download`, 64 checkers | 48 (46-48) | 1.9x faster |
| 1,000 of 168 MB, 168 GB | rclone 1.76.1 | the same | 110 (109-111) | 5% slower |
| | **Rayferry** | the same | 116 (116-119) | |

On the large objects rclone read at 1.5 GB/s, all the machine's network takes, and Rayferry at 1.45.
Listing the 100,000 small ones took 10 of Rayferry's 25 seconds: see [When to use something
else](#when-to-use-something-else).

### Running a function on every file

Each file gzipped with Python's `gzip` at level 6, into another folder, on eight m6id.8xlarge.
Ray Data read the files with `read_binary_files` and wrote each output from a `map_batches` of 16
files, with the same function.

| Files | Tool | Seconds | Rayferry is |
|---|---|---|---|
| 100,000 small ones, 3.3 GB | **Rayferry** `map --fn` | 43 (42-43) | |
| | Ray Data | 319 (267-370) | 7.5x faster |
| 1,000 of 168 MB, 168 GB | **Rayferry** `map --fn` | 51 (50-52) | |
| | Ray Data | 205 (202-209) | 4.1x faster |

Both wrote every file.

### Converting formats

On eight m6id.8xlarge. JSON Lines to Parquet: ten of the 17.2 GB files of the 11 TB set, 172 GB.
Rayferry cuts each file into parts of 256 MiB and converts them side by side, into 640 Parquet
files. Ray Data's `read_json` reads each file whole in one task, so no more than ten of the 256 CPUs
read, and `write_parquet` wrote what they read. Images: the 100,000 ImageNet test JPEGs, 13.7 GB,
to WebP of at most 512 pixels a side at quality 80, with the same function in Ray Data's
`map_batches`.

| Job | Tool | Seconds | Rayferry is |
|---|---|---|---|
| JSON Lines to Parquet, 172 GB | **Rayferry** `convert --to parquet` | 48 (48-49) | |
| | Ray Data | stopped at 40 min, with 80% and 90% of the rows written | over 50x faster |
| JPEG to WebP, 100,000 images | **Rayferry** `convert --to webp` | 37 (35-39) | |
| | Ray Data | 302 (245-359) | 8.2x faster |

Both wrote all 100,000 images, the same 3.5 GB.

### Packing and compacting

Packing: the 100,000 ImageNet test JPEGs, 13.7 GB, into WebDataset shards of about 1 GB, on eight
m6id.8xlarge. Ray Data read them with `read_binary_files` and wrote them with `write_webdataset`.
Compacting: 20,000 Parquet files of 8,000 rows, 160 million rows in ten folders, into files of
about 1 GB, on one m6id.8xlarge. Ray Data read them with `read_parquet` and wrote them with
`write_parquet`.

| Job | Tool | Seconds | Rayferry is |
|---|---|---|---|
| Pack | **Rayferry** `pack` | 52 (38-65) | |
| | Ray Data | 64 (63-65) | 1.2x faster |
| Compact | **Rayferry** `compact` | 19 (19-19) | |
| | Ray Data | 102 (101-103) | 5.3x faster |

Both packed every file and kept every row. Rayferry's first pack took 65 seconds and its second 38,
with Ray Data's two runs between them; each of its 13 tasks reads its shard's files 16 at a time.
Rayferry wrote 10 Parquet files, one or more in each folder; Ray Data wrote 7 for the whole set,
which doesn't keep the folders apart.

### Copying onto every machine

The same files onto the NVMe disk of each of eight m6id.8xlarge. `rayferry stage` runs a copy on
each machine. s5cmd ran on every machine at once, handed the list of files to copy, so it didn't
list them. Two runs each, and every machine got every file.

| Files on each machine | Tool | How | Seconds | Rayferry is |
|---|---|---|---|---|
| 10,000 small ones, 0.3 GB | s5cmd 2.3.0 | `run` of the list, 256 workers, on each | 2 (2-3) | 4.4x slower |
| | **Rayferry** | `stage` | 11 (11-11) | |
| 1,000 of 168 MB, 168 GB | s5cmd 2.3.0 | the same | 115 (111-118) | 1.3x slower |
| | **Rayferry** | the same | 154 (153-156) | |

On the small files each machine's own copy took Rayferry about 6 seconds, and starting the job on
all eight the rest. On the large ones s5cmd wrote 1.4 to 1.5 GB/s to each disk, about all the
network takes, and Rayferry 1.1 GB/s, as in the copy [from S3 to a local
disk](#from-s3-to-a-local-disk).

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

From S3 to a local disk on one machine, JuiceFS was faster, though it doesn't wait for the disk,
and from a local disk to S3, s3sync was. When every byte has to pass through eight machines,
JuiceFS was as fast. For a few small files the other tools were all quicker, and for a sync that
finds nothing to copy s3sync, JuiceFS and s5cmd were, with s3sync among the quickest in both.

Among the other jobs, s5cmd on every machine put files on their disks faster than `rayferry stage`:
4.4 times as fast for 10,000 small files on each, and 1.3 times for 168 GB on each. rclone deleted
100,000 small objects 1.3 times as fast, one object a request without a condition, where S3
throttled some of Rayferry's deletes, each of the version listed, near 3,000 a second. On large
files rclone hashed and checked a few percent faster; both were held by the network. And at the commits these races ran,
Rayferry listed a tree of folders on S3 slowly: 100,000 keys in 100 folders took it 10 to 12
seconds, though work starts on the first files while the rest are listed.

Rayferry is for copies inside a store, on one machine or many, for files over 5 GB, and for sets
that mix a million small files with huge ones, without working out settings for each. Of the other
jobs, it is for those done a whole file at a time, such as converting, compacting, running a
function and hashing, and for checks and changes of storage class over many objects. For work on
the rows inside files, such as transforms across files, joins, batch inference and feeding
training, use Ray Data, which can read what Rayferry wrote.

## How we measured

The machines were m6i.8xlarge on AWS in us-west-2, each with 32 CPUs, 128 GB of memory and a 12.5
Gbit/s network. Rayferry's driver, which plans the copy and runs no copying, was on a smaller
m6i.2xlarge beside them. The other tools ran on the machines that copied, JuiceFS in its cluster
mode on all eight. The copies to a local disk ran on one m6id.8xlarge, which is an m6i.8xlarge
with a local NVMe disk, and Rayferry's driver shared that machine.

The sets were 11,651 Parquet files of ImageNet (1.1 TB); 640 JSON Lines files of 17.2 GB each (11
TB); and 1,052,042 files we generated, from under 64 KB to 50 GB (1.2 TB).

We timed each command from start to exit, with the tools already installed, and counted the copied
files after the clock stopped. A tool that was still running after 30 minutes on the 11 TB and
between regions, or an hour on the other sets, was stopped, and the table says how much it had
copied. Rayferry ran with its defaults. We gave the other tools more requests at once where their
guides suggest it, and [`benchmarks/baselines.py`](../benchmarks/baselines.py) has every setting.

Rayferry was timed on 17 December 2026, at commit `9116e57`. The races between clouds, from a local
disk, of small copies, of syncs, inside Google Cloud Storage with Google Cloud making the copy, and
between AWS regions ran on 18 December with Rayferry at commit `d67d719`, from the benchmark scripts
at `ad1872c` or `360e0ba`. The copy inside Google Cloud Storage with every byte through the machine
ran with Rayferry at `f2ccb64`, from the scripts at `23985b5`. Those three script commits came to
the main branch with #30. Rayferry streamed between regions in a second job, at `650f733` with
`--server-side never`, which is what it now does there by default. The Google Cloud machines were an
n2-standard-32 with an n2-standard-8 driver, in us-central1, and the small copies and syncs ran on
the m6id.8xlarge, like the local disk. The copy from S3 to a local disk was timed again on 18
December, at commit `de797cc`, which adds #25 to the code of `d67d719`. The race with every byte
through eight machines ran again on 21 December, with Rayferry at `f0ffd64`: that day's main branch
(`f627313`) with the changes of #36, #38, #46 and #47, now on the main branch too, and timing marks
that print only when `RAYFERRY_MARKS` is set.

The other bulk jobs ran on 19 December on m6id.8xlarge machines, one or eight. The eight had an
m6i.2xlarge head that ran no work, and every tool ran on all eight. Rayferry was at commit `26f70b2`
for changing the storage class and checking, `3b7f865` for compacting, `fd9a458` for running a
function, converting and packing, `aaf7af4` for hashing, and `5353895` for deleting and staging.
The others were Ray Data from Ray 2.61.0, rclone 1.76.1 and s5cmd 2.3.0. The objects came from the
1.2 TB and 11 TB sets, and from the ImageNet test images in the public bucket
`s3://ray-example-data`. Jobs that change or delete objects worked on a fresh copy each run.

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
