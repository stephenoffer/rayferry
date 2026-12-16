# Benchmarks

All of these ran on AWS in us-west-2. Every copy was compared with the source listing afterward, so
a tool that dropped files shows it. Where there were several runs, the figure is the median and the
range follows in parentheses.

Rayferry used 8 m6i.8xlarge workers (32 CPUs each) for the two S3 to S3 tests, and so did the rows
that say "8 nodes". The other tools ran on one machine, as they normally do.

**The one-machine rows of those two tests are not a fair comparison yet.** s5cmd, rclone and the AWS
CLI ran on the cluster's head node, an m6i.2xlarge with 8 CPUs. We are measuring them again on an
m6i.8xlarge, and the ratios may shrink. In all three tests, the times for tools other than Rayferry
also include listing the copied files at the end and, for command-line tools, a download on the
first run. The new runs time only the copy.

## 1.1 TB of Parquet, S3 to S3

11,651 ImageNet files of about 96 MB, copied between two buckets. "Inside S3" means S3 does the
copying and no bytes reach the machines. "Streamed" means every byte passes through them. The last
column compares each tool with Rayferry working the same way.

| Method | Seconds | Gbit/s | Rayferry is |
|---|---|---|---|
| Rayferry, inside S3 | 18 (16-27, 8 runs) | about 500 | |
| Rayferry, streamed | 122 (121-124, 2 runs) | 73 | |
| s5cmd, 256 workers, inside S3 | 112 (109-116, 3 runs) | 80 | 6.2x faster |
| s5cmd on all 8 nodes, files split by bytes, inside S3 | 18 and 23 (2 runs) | 393-507 | about the same |
| rclone, 64 transfers, inside S3 | 392 (1 run) | 23 | 22x faster |
| rclone, forced to stream (`--disable copy`) | 788 (1 run) | 11 | 6.5x faster |
| AWS CLI, defaults, inside S3 | 3,561 (1 run) | 2.5 | 198x faster |
| Ray Data on 8 nodes, streamed, defaults | 145 (144-147, 2 runs) | 61 | 1.2x faster |
| Ray Data on 8 nodes, streamed, tuned for I/O | 126 (123-129, 2 runs) | 71 | about the same |
| Ray Data on 8 nodes, calling S3's copy itself | 53 (52-54, 3 runs) | 170 | 3x faster |

Two rows are ties. Files this even in size split well by hand, so s5cmd on every node does as well
as Rayferry. And a Ray Data pipeline tuned for I/O (`num_cpus=0.25` for its tasks, files shuffled)
matches Rayferry's streamed mode, because both run close to the limit of the nodes' network.

Ray Data's own reader always pulls the bytes into the cluster. The last row avoids that with a
pipeline we wrote for this test, which maps over the shuffled file list and calls S3's `CopyObject`
for each file, at 0.1 CPU per task.

## 1.2 TB of mixed files, S3 to S3

1,052,042 files in one bucket: a million of them under 64 KiB, and two of 50 GB. The command-line
tools copy inside S3, as they do by default.

| Method | Seconds | Gbit/s | Files copied | Rayferry is |
|---|---|---|---|---|
| Rayferry, streamed | 377 (362-416, 3 runs) | 25.8 | all | |
| Rayferry, inside S3 (the default) | 431 (430-439, 4 runs) | 22.5 | all | |
| s5cmd 2.3.0, 256 workers | 525 | 9.6 | all but 37, but only 52% of the bytes | 1.4x faster |
| s5cmd on all 8 nodes, files split by bytes | 626 | 8.0 | the same | 1.7x faster |
| rclone 1.68.2, 64 transfers | 2,073 | 4.7 | all | 5.5x faster |
| AWS CLI 1.46.3, defaults | stopped at 3,600 | 2.3 | 19,823 | over 9x faster |
| Ray, one task per file (`num_cpus=1`, pyarrow streams) | 9,723 | 1.0 | all | 26x faster |
| Ray Data on 8 nodes, calling S3's copy itself | 456 | 21.3 | all | 1.2x faster |
| Ray Data on 8 nodes, streamed, tuned for I/O | did not finish | | all but 2 of 9,052 tasks | |

The last column uses Rayferry's streamed time. Against its default mode, s5cmd is 1.2x slower and
the Ray Data copy pipeline takes about the same time. The 37 files s5cmd missed are over 5 GB, more
than its S3 copy request allows. They hold 588 of the 1,215 GB, so s5cmd did about half the work.

Ray Data's own reader finished all but two of its tasks in 18 minutes and never finished those. It
reads a file whole, which takes about twice the file's size in memory, and the two 50 GB files are
too big for a 128 GB machine that way. Each retry was killed at 113 to 117 GB, until we gave up
after an hour without progress. An earlier run with the default settings was killed at 116 GB too,
and we stopped it there. The defaults also leave the files in listing order, which put the 42
largest, 608 GB in all, into one task.

S3's request rate sets the floor here, not bandwidth. The run sends 2,300 to 3,000 write requests a
second. S3 documents 3,500 for one key prefix, and a million files at the observed rate take about
400 seconds with any tool.

## 50 GB of mixed files, S3 to one machine

47,342 files from the same mix, copied to the local NVMe disk of one m6id.8xlarge. Every tool
streams every byte here. Three runs each, and six of Rayferry.

| Method | Seconds | Gbit/s | Rayferry is |
|---|---|---|---|
| Rayferry | 64 (57-67) | 6.2 | |
| s5cmd 2.3.0, 256 workers | 74 (71-74) | 5.4 | 1.2x faster |
| rclone 1.68.2, 64 transfers | 95 (86-101) | 4.2 | 1.5x faster |
| AWS CLI 1.46.3, defaults | 282 (274-311) | 1.4 | 4.4x faster |
| Ray Data, tuned for I/O | 354 (339-356) | 1.1 | 5.5x faster |
| Ray Data, defaults | 740 (702-764) | 0.5 | 12x faster |

On one machine s5cmd is close behind.

A few large files explain the Ray Data rows. Every task but one was done in about two minutes, and
the last ran alone for the rest of the time. Ray Data reads a file in one task, over one connection,
which here gave 57 to 70 MB/s whatever the read buffer. The largest file is 17.9 GB and needs over
four minutes at such a rate. By default one task also gets the neighbouring files in listing order,
which here meant the two largest and all 90 of the next size down. Shuffling the files halves the
time. Rayferry reads a large file in parts, many at once. Without very large files the gap would be
far smaller.

## Run them yourself

You need a Ray cluster on AWS and a bucket in the same region. From a checkout on the head node:

```bash
python benchmarks/gen_dataset.py s3://my-bucket/rayferry/data --scale 0.045 --max-gib 20
python benchmarks/run_bench.py s3://my-bucket/rayferry/data s3://my-bucket/rayferry/runs \
  --methods full-server,full,s5cmd,rclone --repeats 3 --out s3://my-bucket/rayferry/results.json
```

`--scale 1.0` writes the full 1.2 TB set. In `--methods`, `full-server` is Rayferry with its
defaults and `full` is its streamed mode. `benchmarks/baselines.py` describes the rest.
