# Benchmarks

All of these ran on AWS in us-west-2. Every copy was compared with the source listing afterward, so
a tool that dropped files shows it. Where there were several runs, the figure is the median and the
range follows in parentheses.

Rayferry used 8 m6i.8xlarge workers for the two S3 to S3 tests. The other tools ran on one of those
machines, as they normally do, except where a row says otherwise.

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
| Ray Data on 8 nodes, streamed, defaults | 167 (161-173, 2 runs) | 54 | 1.4x faster |
| Ray Data on 8 nodes, streamed, tuned for I/O | 127 (121-133, 2 runs) | 70 | about the same |
| Ray Data on 8 nodes, calling S3's copy itself | 53 (52-54, 3 runs) | 170 | 3x faster |

Two rows are ties. Files this even in size split well by hand, so s5cmd on every node does as well
as Rayferry. And a Ray Data pipeline tuned for I/O (`num_cpus=0.25` for its read and write tasks)
matches Rayferry's streamed mode, because both run close to the limit of the nodes' network.

Ray Data's own reader always pulls the bytes into the cluster. The last row avoids that with a
pipeline we wrote for this test, which maps over the shuffled file list and calls S3's `CopyObject`
for each file, at 0.1 CPU per task.

## 1.2 TB of mixed files, S3 to S3

1,052,042 files in one bucket: a million of them under 64 KiB, and two of 50 GB. The command-line
tools copy inside S3, as they do by default.

| Method | Seconds | Gbit/s | Files copied | Rayferry is |
|---|---|---|---|---|
| Rayferry, streamed | 397 (377-416, 2 runs) | 24.5 | all | |
| Rayferry, inside S3 (the default) | 431 (430-439, 3 runs) | 22.5 | all | |
| s5cmd 2.3.0, 256 workers | 525 | 9.6 | all but 37 | 1.3x faster |
| s5cmd on all 8 nodes, files split by bytes | 626 | 8.0 | all but 37 | 1.6x faster |
| rclone 1.68.2, 64 transfers | 2,073 | 4.7 | all | 5.2x faster |
| AWS CLI 1.46.3, defaults | stopped at 3,600 | 2.3 | 19,823 | over 9x faster |
| Ray, one task per file (`num_cpus=1`, pyarrow streams) | 9,723 | 1.0 | all | 24x faster |

The last column uses Rayferry's streamed time. Against its default mode, s5cmd is 1.2x slower. The
37 files s5cmd missed are over 5 GB, more than its S3 copy request allows.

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
| Ray Data, defaults | 705 (694-797) | 0.6 | 11x faster |
| Ray Data, tuned for I/O | 730 (651-762) | 0.5 | 11x faster |

On one machine s5cmd is close behind.

One file explains the Ray Data rows. In the tuned run we looked at, everything else was done after
about a minute, and the largest file, 17.9 GB, took ten more. Ray Data reads a file in one task,
over one connection, which here gave 57 to 70 MB/s whatever the read buffer. That file needs at
least four minutes at such a rate. Rayferry reads it in parts, many at once. Without very large
files the gap would be far smaller.

## Run them yourself

You need a Ray cluster on AWS and a bucket in the same region. From a checkout on the head node:

```bash
python benchmarks/gen_dataset.py s3://my-bucket/rayferry/data --scale 0.045 --max-gib 20
python benchmarks/run_bench.py s3://my-bucket/rayferry/data s3://my-bucket/rayferry/runs \
  --methods full-server,full,s5cmd,rclone --repeats 3 --out s3://my-bucket/rayferry/results.json
```

`--scale 1.0` writes the full 1.2 TB set. In `--methods`, `full-server` is Rayferry with its
defaults and `full` is its streamed mode. `benchmarks/baselines.py` describes the rest.
