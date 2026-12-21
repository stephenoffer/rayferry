# Getting started

Two commands take you from nothing to a copy you can stop and resume: one to install, one to copy.
The same command runs on your laptop, or on every node of a Ray cluster.

## Install

You need Python 3.11 or newer. Ray 2.40 or newer is installed with the package; it's tested with
Ray 2.40 and 2.61. With Ray 2.40 to 2.49, every machine also needs pandas, which Ray Data images
have: those versions of Ray load it to send a table between machines.

```bash
pip install "rayferry[all] @ git+https://github.com/stephenoffer/rayferry"
```

`all` brings in the client libraries for S3, Google Cloud Storage, Azure and SFTP. If you only use one,
name it instead: `rayferry[s3]`, `rayferry[gcs]`, `rayferry[azure]` or `rayferry[sftp]`. Local paths
need no extra. Other stores go through fsspec, and some need a package of their own. `all` also
brings in what `rayferry convert` needs to read Avro (`rayferry[avro]`) and to convert images
(`rayferry[images]`).

## Make your first copy

Start with a listing. `scan` reads nothing but names and sizes:

```bash
rayferry scan s3://my-bucket/data
```

Then copy:

```bash
rayferry copy s3://my-bucket/data /mnt/nvme/data
```

Everything under the source lands under the destination with the same relative paths. If the source
is a single file, it keeps its name and goes inside the destination. If the destination already ends
in that name, it is taken for the file itself, unless it is an existing folder or ends in `/`.

A progress line appears every 5 seconds, then a one-line summary. The full summary is printed to
stdout as JSON, so `rayferry copy … | jq .bytes_per_s` works.

## Run it again

```bash
rayferry copy s3://my-bucket/data /mnt/nvme/data
```

The second run lists both sides, finds the files already there, and copies only what's new or
changed. That's also how you resume after Ctrl-C or a crash. Large files continue from the parts
that had already arrived.

## Credentials

Rayferry uses whatever the store's own library would find: an instance role, workload identity, a
named profile or the usual environment variables. To use different S3 profiles for each side:

```bash
rayferry copy s3://partner/data s3://ours/data --src-opt profile=partner --dst-opt profile=ours
```

Public buckets work without credentials:

```bash
rayferry copy s3://anonymous@ray-example-data/imagenet /mnt/nvme/imagenet
```

[Stores and their options](stores.md) lists every setting, and how to pass keys by environment
variable.

## Other jobs

The same command line runs other bulk jobs over a store's files, on every node of the cluster:

```bash
rayferry check s3://my-bucket/data /mnt/nvme/data       # what is missing or different
rayferry convert s3://my-bucket/logs s3://my-bucket/logs-parquet --to parquet
rayferry stage s3://my-bucket/model /mnt/local_storage/model   # onto every node's own disk
```

[The command line](cli.md) has them all: deleting, hashing, changing storage classes, bringing back
archived or deleted objects, running your own function or AWS Lambda function on every file, packing
files into WebDataset shards and joining small files into bigger ones.

## Use more machines

Run the same command on a node of a Ray cluster and it uses all of them. See
[Running on a cluster](clusters.md).
