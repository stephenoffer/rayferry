# Command line

```
rayferry copy SRC DST [options]     copy what DST lacks or has differently
rayferry move SRC DST [options]     copy, then delete each source file once its copy is safe
rayferry sync SRC DST [options]     copy, then delete what DST has and SRC lacks
rayferry stage SRC DIR [options]    copy everything under SRC to DIR on every node's own disk
rayferry scan SRC [options]         list SRC and report what a copy would move
rayferry check SRC DST [options]    compare SRC with DST: what is missing, different or extra
rayferry hash URI [options]         digest every file under URI into hashes.parquet
rayferry map SRC [DST] --fn M:F     give every file under SRC to a Python function
rayferry map SRC --lambda ARN       give every S3 object under SRC to an AWS Lambda function
rayferry map SRC --lambda M:F       or run that function's handler on the cluster itself
rayferry convert SRC DST --to FMT   convert every table, compressed file or image under SRC
rayferry pack SRC DST [options]     pack every file under SRC into tar shards, as WebDataset reads
rayferry unpack SRC DST [options]   write every file of every tar or zip archive under SRC
rayferry compact SRC DST [options]  join each folder's small Parquet or line files into fewer
rayferry rewrite URI --set K=V      copy every object under URI onto itself, changed
rayferry restore URI [options]      ask for the archived objects under URI to be readable
rayferry undelete URI [options]     bring back what was deleted under URI
rayferry delete URI [options]       delete everything under URI that the filters select
```

## Recipes

Copy across clouds and check every byte with CRC32C:

```bash
rayferry copy s3://data/train gs://backup/train --verify checksum
```

Put a model's weights on every node's local NVMe before training starts. A rerun copies only
what a node lacks, such as a node that joined since:

```bash
rayferry stage s3://models/llama-70b /mnt/local_storage/llama-70b
```

Make a bucket match a folder. Look first, and refuse to delete more than 1,000 files:

```bash
rayferry sync /mnt/data s3://backup/data --max-delete 1000 --dry-run
rayferry sync /mnt/data s3://backup/data --max-delete 1000
```

Copy only Parquet files modified in the last day, and leave half of a 256-CPU cluster free:

```bash
rayferry copy s3://lake/events s3://lake/archive --include '*.parquet' --max-age 1d --max-cpus 128
```

Copy a list of files:

```bash
rayferry copy s3://ours/raw /mnt/nvme/raw --files-from wanted.txt
```

Check a copy, reading every byte at both ends:

```bash
rayferry check s3://data/train gs://backup/train --checksum
```

List every file of a bucket with its MD5 and SHA-256:

```bash
rayferry hash s3://data/train --algo md5,sha256 --state-dir s3://data/inventory
```

Gzip every log file into another bucket with a function of yours, on every node. A rerun does
only the files changed since:

```bash
rayferry map s3://ours/logs s3://ours/logs-gz --fn mytools.logs:gzip_it --suffix .gz
```

Turn a bucket of JSON Lines and CSV files, gzipped or not, into Parquet compressed with zstd.
Big files are converted in parts side by side, a part on each core:

```bash
rayferry convert s3://ours/raw s3://ours/parquet --to parquet --compression zstd
```

Recompress gzipped logs as zstd, and shrink photos to WebP at most 1,024 pixels a side:

```bash
rayferry convert s3://ours/logs s3://ours/logs-zst --to zstd
rayferry convert s3://ours/photos s3://ours/thumbs --to webp --max-side 1024 --level 80
```

Pack a million training images and their labels into WebDataset shards of 1 GB, then unpack
them onto a node's disk:

```bash
rayferry pack s3://ours/images s3://ours/shards --name train
rayferry unpack s3://ours/shards /mnt/local/images
```

Join a table's small Parquet files into files of about 1 GB, and delete the small ones once
they are in:

```bash
rayferry compact s3://lake/events s3://lake/events-compact --max-size 64M --replace
```

Run a Lambda function written for S3 Batch Operations on every object, with no manifest, job or
report bucket:

```bash
rayferry map s3://ours/images --lambda arn:aws:lambda:us-east-1:123456789012:function:thumbnail
```

Or run the same function's handler on the cluster's own machines, with no Lambda function at all:

```bash
rayferry map s3://ours/images --lambda thumbnail:lambda_handler
```

Move logs older than 90 days to a cheaper storage class, in place:

```bash
rayferry rewrite s3://ours/logs --min-age 90d --set storage_class=GLACIER_IR
```

Bring last year's archived logs back for a week, then copy them out once they are readable:

```bash
rayferry restore s3://ours/logs --include '2025/*' --days 7 --tier bulk
rayferry copy s3://ours/logs/2025 /mnt/scratch/logs   # hours later; until then it leaves them out
```

Undo a delete that went wrong in the last hour, after counting what would come back:

```bash
rayferry undelete s3://ours/models --max-age 1h --dry-run
rayferry undelete s3://ours/models --max-age 1h
```

Delete last month's logs, but nothing at all if there turn out to be more than a million:

```bash
rayferry delete s3://ours/logs --include '*.log' --min-age 30d --dry-run
rayferry delete s3://ours/logs --include '*.log' --min-age 30d --max-delete 1000000
```

## Choosing files

These work with every command, including `scan`, `check`, `hash`, `rewrite` and `delete`.

| Option | Meaning |
|---|---|
| `--include GLOB` | Only paths that match. Repeat it to allow several patterns. Only what begins with the text before the first `*`, `?` or `[` is listed. |
| `--exclude GLOB` | Skip paths that match. Repeatable, and it wins over `--include`. |
| `--min-size SIZE`, `--max-size SIZE` | Only files in this range. Units are binary: `512`, `64K`, `1.5G`, `10MiB`. |
| `--min-age AGE`, `--max-age AGE` | Only files last modified at least, or at most, this long ago: `30s`, `15m`, `2h`, `7d`, `1w`. |
| `--files-from FILE` | Only the paths in FILE, one per line, relative to SRC. `-` reads stdin and `#` starts a comment: write `./#name` for a name that begins with one. Spaces around a line are dropped. Only their folders, or in S3 and Google Cloud Storage their names, are looked up, not all of SRC. A path that is not a file there is named in `failures.parquet` and counted as `vanished` in the summary, and the exit code stays 0. `sync` deletes such a path at DST, if DST has it, and then counts it only as `removed`. |
| `--symlinks follow\|skip` | Default `follow`. Links to directories are never followed, so there are no loops. `delete` has no such option: it follows no link, and deletes none. |
| `--src-opt KEY=VALUE` | An option for the source store. See [stores](stores.md). |

Globs match the whole path relative to SRC, and `*` also matches `/`. So `*.parquet` finds Parquet
files at any depth, and `logs/*` covers everything under `logs`.

## Copying

These work with `copy`, `move` and `sync`.

| Option | Default | Meaning |
|---|---|---|
| `--overwrite if-different\|if-size-differs\|never\|always` | `if-different` | See below. |
| `--verify size\|checksum` | `size` | `checksum` computes a CRC32C of every byte Rayferry reads. [What each store does with it](stores.md#checksums). |
| `--server-side auto\|never\|always` | `auto` | `auto` copies inside the store when both ends allow it, except between two S3 regions, where streaming was faster. `always` copies inside the store whenever it can. `never` sends every byte through the cluster. |
| `--dry-run` | | List both sides and report counts and the first ten problems. Nothing is written, except that `sync` [lists what it would delete](#what-sync-deletes), and `--manifest` lists what it would copy. |
| `--max-cpus N` | all free CPUs | The most Ray CPUs to hold across the cluster, listing included. At least 1. |
| `--max-gbps N` | no cap | The most bandwidth into the destination, in Gbit/s. Copies made inside an object store aren't limited: they don't use your network. |
| `--max-connections N` | no cap | The most connections to copy with, across the cluster. Two things aren't counted. Listing opens up to 16 for each task. Deleting from a store other than AWS, and resuming a `move`, open up to 16 for each connection that is counted. |
| `--max-delete N` | no cap | `sync` only. If more than N files would be deleted, delete none. |
| `--state-dir PATH_OR_URI` | `~/.rayferry/<hash>` | Where the run keeps its [state](#state-directory). |
| `--perf-profile FILE` | | Load what an earlier run learned about speeds from FILE, and save the update there. |
| `--profile FILE` | | The same as `--perf-profile`, with a warning: a later release makes `--profile` choose the AWS credentials profile, as `aws` and s5cmd do. For credentials now, use `--src-opt` or `--dst-opt profile=NAME`. |
| `--manifest` | | List every file copied in `copied-*.parquet`, in the state directory. With `--dry-run`, list every file the run would copy, in `planned-*.parquet`, with its size. |
| `--abort-incomplete` | | If the run stops early, abort open multipart uploads instead of keeping them for resume. |
| `--dst-opt KEY=VALUE` | | An option for the destination store. |

`if-different` copies a file when the destination doesn't have it, when the sizes differ, or when
both stores list a checksum and those differ. With no checksums to compare, it copies when the
source was modified after the destination was written.

`if-size-differs` copies a file only when the destination doesn't have it or the sizes differ, as
`--size-only` does for `aws s3 sync` and rclone. It's for destinations whose times or checksums
can't be compared, such as copies that other tools made. A file changed in place at the same size
isn't copied.

`never` leaves every existing file alone. On S3, Google Cloud Storage, Azure and most filesystems
the write itself is conditional, so a file that someone else creates during the run isn't replaced
either. fsspec stores only get a check just before the write, and so do S3-compatible stores with
`conditional=false`, and files of 256 MiB or more on Google Cloud Storage, which has no conditional
way to complete an upload.

## Staging onto every node

`rayferry stage SRC DIR` copies everything under SRC to the directory DIR on every node of the
cluster that has CPUs, each node onto its own disk. Each node runs a copy of its own, as
`rayferry copy` would on a cluster of that node alone: it reads all of SRC itself, lists its
own DIR so that a rerun copies only what that node lacks, and sizes its work to its own network
and disk. They all run at once.

So each byte is read from SRC once for each node. Within a region, S3 and Google Cloud Storage
charge nothing for that, but across regions or clouds each read is billed as data out.

DIR must be a local path. A directory that the nodes share, such as an NFS mount, is refused
before anything is copied, since it would be written once for each node: copy to it once with
`rayferry copy`. Rayferry finds out by writing a file named `.rayferry-stage-*` there on each
node, looking for the others' files, then removing its own.

It takes `--overwrite`, `--verify`, `--dry-run` and the filters, as `copy` does.
`--max-cpus` and `--max-connections` are each node's. With `--state-dir`, each node keeps its
state in a folder of it named for the node's IP address; without it, in `~/.rayferry` on the
node. The summary has each node's run summary under `nodes`, by IP address, and their totals.
The run is complete if every node's is. It stages to the nodes there when it starts: run it
again for nodes that join later.

## What `sync` deletes

Deleting happens last, and only if every copy succeeded. A file goes only if looking for its name
at the source finds nothing, and each name is looked up again just before it is deleted. These stay:

- Files your filters leave out, on either side.
- Names the source has but can't copy, such as archived objects, FIFOs and skipped links.
- Names under a source directory that can't be read or is a link. The directory is reported.
- Names that differ from one at the source only in case, if the destination ignores case.
- Files at the destination in an archive storage class or tier.
- The run's own state directory and profile.

If your filters select no files at the source, nothing is deleted, because an empty source is more
often a mistake than an instruction. If the source disappears partway, the deleting stops. Deletes
are sent as copies are, in batches the store takes at once, and slow down when it says so. `sync`
refuses to start when the source is inside the destination: its own files would be deleted. If the two
may be [one bucket under two names](security.md#private-networks), it checks that first.

To see which files would go, run with `--dry-run`. The first ten are in the summary under
`first_removed`, and all of them are in `removed.parquet` in the [state
directory](#state-directory).

## Checking

`rayferry check SRC DST` compares the two sides and changes neither. It lists both, as a copy
does, and counts each file the filters select:

- `missing`: DST doesn't have it.
- `different`: DST has it at another size, or with another CRC32C where both stores list one.
  Google Cloud Storage lists one for every object, and Azure for blobs Rayferry wrote. S3 doesn't.
- `extra`: only DST has it.
- `same`: alike by all of that.

With `--checksum`, files alike by size and not settled by a listed CRC32C are read at both ends and
compared by the CRC32C of their bytes. Files over 256 MiB are read in pieces at once. Reads go at
the rate each store is estimated to take, as copies do. Each file that isn't the same is in
`failures.parquet`, with its outcome and why: which bytes differ, or the two sizes. The exit code is
1 if anything is missing, different or extra. `check` takes the [filters](#choosing-files),
`--symlinks`, `--dst-opt`, `--max-cpus`, `--max-connections` and `--state-dir`. Its state is kept
apart from a copy's between the same two places.

## Hashing

`rayferry hash URI` reads every file the filters select and writes `hashes.parquet` to the state
directory: a row a file with `rel`, `size`, `mtime`, `version` and a column of hex digests for
each of `--algo`. That's `crc32c` (the default), or any of Python's guaranteed `hashlib` digests,
such as `md5`, `sha1`, `sha256` and `sha512`, comma-separated. `crc32c` is filled in wherever the
store lists one too.

Bytes are digested as they arrive, inside the timed read, so the model learns what each digest
costs per byte, and units get the CPUs it needs. Files whose CRC32C the store lists (Google Cloud
Storage, and Azure blobs Rayferry wrote) aren't read for `--algo crc32c`. For CRC32C alone, files
over 256 MiB are read in pieces at once and the pieces' CRCs joined; other digests read each file
from start to end. `--algo none` reads nothing: the table is an inventory of the listing.
`hash` takes the [filters](#choosing-files), `--symlinks`, `--max-cpus`, `--max-connections` and
`--state-dir`. A rerun reads everything again.

## Mapping

`rayferry map SRC [DST] --fn MODULE:FUNCTION` runs a Python function on every file the filters
select, on the cluster's nodes. Each file is read whole and given to it as
`fn(data, meta, **args)`: its bytes, and a `FileMeta` with its `rel`, `size`, `mtime` and
`version`. What it returns decides what happens:

| The function | Then |
|---|---|
| returns bytes | They are written to DST as the file's output, named as below. Without DST the file fails. |
| returns `None` | Nothing more. |
| returns anything else | Its text, up to 4,096 characters, goes in `results.parquet`. |
| raises `rayferry.TryAgain` | The file is tried again later, three times in all. |
| raises anything else | The file fails, with the exception's message, in `failures.parquet`. |

Every node must be able to import MODULE: install it there, or ship it in the job's working
directory. Each node's preflight imports it, so a missing module stops the run before any work.
From Python, [`rayferry.map`](python-api.md) also takes the function itself, and ships it.

| Option | Default | Meaning |
|---|---|---|
| `--arg KEY=VALUE` | | A keyword argument for the function, as a string. Repeat it for more. |
| `--suffix S` | | Added to each output's name: `a.csv` and `--suffix .gz` make `a.csv.gz`. |
| `--replace-extension` | | The suffix takes the place of the name's extension, and of a compression extension after it: `a.csv.gz` and `--suffix .parquet` make `a.parquet`. Two files that would make one output are left out. |
| `--overwrite if-different\|always\|never` | `if-different` | `if-different` leaves a file whose output is newer than it, so a rerun does only what changed since. `always` does every file again. A file with no output is done again by every run, but for one below. |
| `--dst-opt KEY=VALUE` | | An option for the destination store. |
| `--dry-run` | | List and count, and run nothing. |

It also takes the [filters](#choosing-files), `--symlinks`, `--max-cpus`, `--max-connections`
and `--state-dir`. Units are sized as copies' are, from what each file costs. The model learns
the function's time and CPU per byte, as it learns a store's. It learns the bytes the function
returns per byte, which the write costs. And from each unit's peak memory it learns how much a
thread holds per byte it's given. A function that decodes images into pixels gets fewer threads
a unit, and one that only uses CPU gets one thread a unit and a unit a core. Files over 1 GiB
fail, as each is read whole.

With no DST, nothing a listing would find shows what a run did. A run that stopped partway, run
again, leaves the files it had finished, as its `results.parquet` lists them, unless they have
changed since. Once a run has finished, the next does every file again.

### Lambda functions

`rayferry map SRC --lambda ARN` invokes an AWS Lambda function once for each object under an S3
SRC, with the event S3 Batch Operations sends: schema 2.0, one task an invocation, the key
URL-encoded, and the `--arg` pairs as `userArguments`. A function written for Batch Operations
works unchanged, with no manifest, job or report bucket to set up. No bytes pass through the
cluster: its nodes only invoke.

| The function answers | Then |
|---|---|
| `Succeeded` | Its `resultString` goes in `results.parquet`. |
| `TemporaryFailure` | The object is tried again later, three times in all. |
| `PermanentFailure` | The object fails, with its `resultString`. |
| no result for the task | As its `treatMissingKeysAs` says, else `TemporaryFailure`. |
| with an error | The object fails, with the error's type and message. |

Invocations go at the rate the function takes. The run starts at 1,000 a second, slows down
when Lambda answers `TooManyRequestsException`, and speeds up while it doesn't. A function that
isn't there, or that the credentials may not invoke, stops the run. A run that stopped partway,
run again, invokes only the objects it had not finished. Once a run has finished, the next
invokes every object again: give it `--files-from` with the failed ones to redo only those. Lambda bills each
invocation, and its run time.

#### Running the handler on the cluster

`rayferry map SRC --lambda MODULE:FUNCTION` runs the function's handler on the cluster's own
machines instead, with no Lambda function, Batch Operations job or IAM role to set up. Every node
must be able to import it, as for `--fn`: preflight checks before any object is given to it. It
gets the same event, and a context with Lambda's fields except `memory_limit_in_mb`. Its 15
minutes count from the call, but nothing stops it then. Its answers are taken as in the table
above, with two more:

- An error with HTTP status 429 or 503 that it meets and raises, such as S3's `SlowDown`, is
  waited out, and the run slows down for it.
- `rayferry.TryAgain`, raised, has the object tried again later.

It runs where Rayferry runs, which changes three things for code written for Lambda:

- It reads and writes with each node's credentials and environment variables, not a Lambda
  role's. Set `AWS_REGION` and anything else it reads on the nodes.
- Many calls run at once in each process, as with `--fn`. What it keeps between calls must be
  safe to share between threads: boto3's clients are, its resources and sessions aren't.
- Calls on a node share its `/tmp`, so a file it writes there needs a name of its own.

Nothing is billed for invocations, and the run goes as fast as the cluster and the stores the
handler uses allow. [`examples/batch_handler.py`](../examples/batch_handler.py) is a handler
written this way.

`results.parquet` has a row for each file done: `rel`, `size`, `mtime`, `version`, `output` (the
output's name) and `result`. The summary counts those as `mapped`, files whose output is newer
as `same`, and `failed`.

## Converting

`rayferry convert SRC DST --to FORMAT` is `map` with functions of its own: each file the filters
select, and the format reads, makes one output in DST, under its name with the new extension in
place of the old. Files it does not read are left alone, as a filter leaves them.

| `--to` | Reads | Output |
|---|---|---|
| `parquet`, `orc`, `arrow` | Tables: CSV, TSV, JSON Lines (`.jsonl`, `.ndjson`, `.json`), Parquet, ORC, Arrow and Feather, Avro; each also gzip, bz2, xz, zstd, lz4 or brotli compressed | `a.csv.gz` to `a.parquet` |
| `csv`, `tsv`, `jsonl` | The same tables | `a.parquet` to `a.csv`; with `--compression gzip`, `a.csv.gz` |
| `gzip`, `bz2`, `xz`, `zstd`, `lz4`, `brotli`, `uncompressed` | Any file, compressed by one of those or not: byte for byte | `a.csv.gz` to `a.csv.zst` |
| `jpeg`, `png`, `webp` | Images: JPEG, PNG, WebP, GIF, BMP, TIFF | `a.png` to `a.webp` |

A table's first CSV line names its columns. An empty field is null, and `""` an empty string.
A CSV value may not hold a line break, quoted or not.
Parquet to Parquet rewrites a file with new compression or row groups.

| Option | Default | Meaning |
|---|---|---|
| `--compression C` | the format's own | Inside Parquet (`snappy`, `gzip`, `brotli`, `lz4`, `zstd`, `none`), ORC (`snappy`, `zlib`, `lz4`, `zstd`, `uncompressed`) or Arrow (`lz4`, `zstd`, `uncompressed`); around CSV, TSV or JSON Lines (`gzip`, `bz2`, `xz`, `zstd`, `lz4`, `brotli`). |
| `--level N` | the codec's own | The compression's level, or an image's quality from 1 to 100 (JPEG 85, WebP 80). |
| `--row-group-size ROWS` | pyarrow's | Rows in each Parquet row group. |
| `--max-side PX` | | Shrink each image, in proportion, to at most this many pixels a side. Images are never made larger. An image is turned as its EXIF orientation says. |
| `--split-size SIZE` | `256M` | CSV, TSV and JSON Lines files over this size, not compressed, are converted in parts of it, side by side: `big.jsonl` to `big.part00000.parquet`, `big.part00001.parquet` and so on. A part starts at the first line that begins inside it, and each CSV part starts with the file's first line. A line that runs more than a part's length past its end fails the file: raise the size. |
| `--overwrite`, `--dst-opt`, `--dry-run` | | As for `map`. A file in parts is done once every part's output is there and newer than it. |

Every other file is read whole: one over 1 GiB fails, as with `map`. A compressed file is not
split, and its whole table is held in memory, often several times the file's size. Avro needs `pip install 'rayferry[avro]'`, and images `pip install 'rayferry[images]'`.

Conversions are where a node's CPUs, not its network, set the pace. The model learns each
format's cost per byte, so units are sized for the CPUs a conversion takes. `results.parquet`
has a row for each output, and the summary counts files as `mapped`.

## Packing, unpacking and compacting

These make one output of many files, or many of one. `pack` and `compact` wait for the listing
to end, then group the files in sorted order, so a rerun makes the same outputs of the same
files. Each output is made of files read 16 at a time, in order: up to `--target-size` (1 GiB
at most) or 10,000 files, whichever comes first. A file over 1 GiB fails. Where the destination
allows, an output is written as its files are read: a shard into S3 or a local disk, and a
compacted file into S3, Google Cloud Storage or Azure, in parts of 8 MiB or more once it holds
that much. A compacted Parquet file goes out a row group of 1,048,576 rows at a time. Elsewhere,
and for line files compressed with zstd, lz4 or brotli at a `--level`, an output is made in
memory first.

`rayferry pack SRC DST` writes tar shards that WebDataset reads, `shard-000000.tar` and on. The
files of one sample, those whose paths match up to the first dot of the name (`a/x.jpg`,
`a/x.json`, `a/x.seg.png`), always go in the same shard, which can take a shard past
`--target-size`. `DST/index.parquet` has a row for each file: `rel`, `shard`, and the
`offset` and `size` of its bytes there, so any file can be read with a ranged read. A rerun
writes only the shards that are missing, older than one of their files by more than a second, or
of another size. A
file added in the middle changes the shards after it.

`rayferry unpack SRC DST` writes every file in every archive under SRC: tar, compressed with any
codec Rayferry reads (`.tar.gz`, `.tgz`, `.tar.zst` and so on), and zip. An archive's files go
to DST under its folder: `a/b.tar` holding `c/d.jpg` makes `DST/a/c/d.jpg`. Folders, links and
devices in an archive are left out, and a file named twice is the last one, as `tar -x` leaves
it. An archive of any size streams through, read 64 MiB at a time, and its files are written as
they come, 16 at a time. Each of them is held whole while it is written: a file over 1 GiB fails
the archive, as a name outside its folder (`../x`, `/etc/x`) does. The files before it are
written, and nothing after.

Run again, `unpack` leaves each archive an earlier run unpacked, as that run's `results.parquet`
lists it, if the archive is unchanged and the last file it wrote is still in DST. One lookup an
archive checks that. So a stopped run picks up where it stopped, and a folder that new archives
arrive in can be unpacked again and again: each run unpacks only the new ones and those that
changed. The record is in the [state directory](#state-directory). A run on another machine, or
with a new `--state-dir`, unpacks every archive again. A file deleted from DST is put back only
if it was an archive's last.

`rayferry compact SRC DST` joins the files of each folder that are of one kind into fewer,
in the same folder of DST. Each is named for its place and for the files in it, such as
`part-00000-1f2e3d4c.parquet`: the 8 hexadecimal digits change if any of its files does.

| Files | Joined |
|---|---|
| Parquet | Row after row into Parquet, compressed with `--compression` (snappy if not given). Their columns must match. |
| CSV, TSV | One after another, compressed as they were. Each must start with the same first line, which the output has once. |
| JSON Lines, text (`.txt`), logs (`.log`) | One after another, compressed as they were, each ending with a line break. |

Other files are left out: copy them with `rayferry copy`. `--max-size 64M` picks out the
small files, the ones worth joining. A rerun writes only the outputs whose files changed, whatever
the files' times. A file added in the middle of a folder moves the files after it into other
outputs, and those are written again too. Once an output is written, the one it replaces is
deleted, and so are outputs numbered past the last, after files were deleted from SRC: every row
is in one output. Only names of that pattern, for this `--name` and kind of file, are deleted.

With `--replace`, each file is deleted once its output is written, and outputs are named for
the files in them: `part-` and 16 hexadecimal digits that change if any of those files does.
So a later run, of files that arrived since, writes outputs of its own and never over an
earlier run's, whose files are gone. A run that stopped while deleting deletes the rest of an
output's files when run again with the same `--state-dir`, without joining them again.

| Option | Default | Meaning |
|---|---|---|
| `--target-size SIZE` | `1G` | End an output once it holds this much. At most `1G`. |
| `--name NAME` | `shard`, `part` | What outputs are called before their number. |
| `--overwrite if-different\|always\|never` | `if-different` | `always` writes every output again; `never` leaves any that is there, and, for `compact`, any of its number. |
| `--replace` | | `compact`: delete each file from SRC once its output is written, as `move` does. |
| `--compression C`, `--level N` | | `compact`: for the Parquet files it writes. |
| `--dst-opt`, `--dry-run` | | As for `map`. |

They also take the filters, `--symlinks`, `--max-cpus`, `--max-connections` and `--state-dir`.
`results.parquet` has a row for each file, with the output it went into, and the summary
counts files as `mapped` and outputs as `outputs`. The driver holds a row for each file until
the listing ends: a few hundred bytes each.

## Rewriting

`rayferry rewrite URI --set KEY=VALUE` copies every object the filters select onto itself,
inside its store, with what `--set` gives. It takes the destination options `--dst-opt` takes:
`storage_class`, `sse`, `kms_key_id`, `acl` and `bucket_key` on S3; `storage_class` and `kms_key`
on Google Cloud Storage. Other stores can't copy an object onto itself.

Each object keeps its bytes, content type and metadata, and is copied only as it was listed:
one written since is left as it is now, and says so in `failures.parquet`. Objects over 5 GiB
are copied in parts, as copies inside a store are. With `storage_class` alone, objects already in
that class are left, and counted as `same`, so a rerun goes on where one stopped; with anything
else every object is copied again. Archived objects are left out: restore them first.

A versioned bucket keeps every old version, and bills for it. `rewrite` takes the
[filters](#choosing-files), `--dry-run`, `--max-cpus`, `--max-connections` and `--state-dir`,
but not `--symlinks`.

## Restoring

`rayferry restore URI` asks for every archived object the filters select to be made readable.
On S3 that is Glacier Flexible Retrieval and Glacier Deep Archive: S3 makes a copy that can be
read for `--days`, and keeps the object archived. On Azure it is the archive tier: the blob moves
to the hot tier for good, and `--days` means nothing. Other stores keep nothing out of reach, and
`restore` refuses them.

| Option | Default | Meaning |
|---|---|---|
| `--days N` | 7 | How long S3 keeps each readable copy. |
| `--tier bulk\|standard\|expedited` | `bulk` | How fast, and so how dear. On S3 bulk takes up to 12 hours from Flexible Retrieval and 48 from Deep Archive, standard 3 to 5 and 12, and expedited minutes (Flexible Retrieval only). On Azure expedited asks for high priority, the others for standard. |
| `--dry-run` | | List and count, and ask for nothing. |

It also takes the [filters](#choosing-files), `--max-cpus`, `--max-connections` and
`--state-dir`. Objects readable already, or on their way, are counted and left: the summary
counts what it asked for as `restoring`, what someone had asked for already as
`already_restoring`, and the rest as `same`. Requests go at the rate the store takes them, one an
object. `restore` doesn't wait: a `copy` run picks the objects up once they are readable, and
until then leaves them out as `archived`. Restores are billed per request and per GB retrieved.

## Undeleting

`rayferry undelete URI` brings back every deleted object the filters select. The age filters ask
when it was deleted, not when it was written: `--max-age 1h` brings back what went in the last
hour. Each store needs to have kept what was deleted:

| Store | Needs | What comes back |
|---|---|---|
| S3 | versioning on the bucket | The delete marker that hides the object is deleted, and the version before it is the object again. An object written since keeps its new version. |
| Google Cloud Storage | soft delete on the bucket (the default) | The newest soft-deleted generation, unless a live object has its name. |
| Azure Blob Storage | soft delete for blobs | The blob, unless a live blob has its name. |

It takes the [filters](#choosing-files), `--dry-run`, `--max-cpus`, `--max-connections` and
`--state-dir`, but not `--symlinks`. Objects come back at the rate the store takes them: on S3,
in batches of up to 1,000 delete markers, which count against its 3,500 changes a second as
deletes do. What could not come back, and why, is in `failures.parquet`; the summary counts
the rest as `undeleted`. The listing is of every version under URI, by one task: on a bucket of
many millions of versions it takes minutes.

## Deleting

`rayferry delete URI` deletes everything under URI that the [filters](#choosing-files) select, as
it lists it. With `--max-delete` or `--dry-run` the whole listing comes first, and nothing is
deleted until it is done. Each file is deleted only as it was listed: a file written or changed
since stays, and is named in `failures.parquet`. It takes these options:

| Option | Default | Meaning |
|---|---|---|
| `--max-delete N` | no cap | List everything first, and if more than N files would be deleted, delete none. |
| `--dry-run` | | List and count, and delete nothing. |
| `--max-cpus N`, `--max-connections N` | all free CPUs, no cap | As for [copying](#copying). |
| `--state-dir PATH_OR_URI` | `~/.rayferry/<hash>` | Where the run keeps its [state](#state-directory). |

Deletes are sent as copies are: a few tasks at a time, at the rate the store is estimated to take,
and slower when it says so. On AWS each object is a request of its own, 64 at once a task, since S3
throttled batches of 1,000 far sooner; other stores with S3's API get batches. An object S3
throttles is tried once more, within a second, before the run takes it back. S3 allows a prefix
about 3,500 changes a second, and counts each object deleted as one. Archived objects are deleted
like any other. Links, whatever they lead to, and folders that can't be read stay, and are counted
as `special`. Empty folders on a local disk stay too. URI must be a folder or a prefix, not a
single file. Whatever went, or after a dry run or a refusal would have gone, is in
`removed.parquet` in the state directory, and the first ten in the summary under `first_removed`.
The exit code is 1 if anything failed, a folder couldn't be read, or `--max-delete` stopped it.
Where the store keeps what is deleted, [`undelete`](#undeleting) brings it back.

## Output

| Option | Meaning |
|---|---|
| `-q`, `--quiet` | No progress lines and no one-line summary. |
| `-v`, `--verbose` | Log what the controller is doing every 30 seconds, and each estimate it lowers. |
| `-vv` | Also show what the Ray workers print and log, which is otherwise dropped: warnings from the storage libraries, and errors raised in a task. It goes to stderr, so stdout still carries only JSON. A large run can print one line per problem. From Python, set `RAYFERRY_WORKER_LOGS=1` before the first run; Ray then prints what the workers print on your stdout. |
| `--log-file PATH` | Also append the log to PATH. What the workers print reaches the terminal only, not the file. |
| `--json-progress` | One line of JSON per second on stdout. `event` says what a line is: `progress`, or `summary` for the last one. |
| `--version` | Print the version. |

Progress and logs go to stderr. Stdout carries only JSON: the summary, also when the run stops
early. Its fields are described in the [Python API](python-api.md#the-summary).

The exit code is 0 if everything was copied, 1 if not, and 2 for a mistake in the command. It is 1
when a file failed, when the run stopped early, and when a file that holds data was left out: an
archived object, a folder that can't be read, a name the destination can't take. Links you skip,
links to folders or to nothing, FIFOs, sockets and devices don't count. Links to folders are never
followed, so what is behind one isn't copied. Everything left out is in `failures.parquet`. `scan`
copies nothing, so it exits 0 once the listing is done: check `status` in its summary instead.

## Named stores

Name a store once in `~/.config/rayferry/config.toml`, then use the name in place of its URI and
options. The file can also be at `$XDG_CONFIG_HOME/rayferry/config.toml`, or wherever
`RAYFERRY_CONFIG` points.

```toml
[stores.lake]
uri = "s3://data-lake/events"
region = "us-west-2"
profile = "prod"

[stores.scratch]
uri = "/mnt/scratch"
```

```bash
rayferry copy lake:2025/01 scratch:events/2025/01
```

`NAME:PATH` is the store's URI with PATH after it, and every key but `uri` is one of the store's
options, as with `--src-opt` or `--dst-opt`. An option given on the command line wins over the
file's. Only names in the file are expanded, so `s3://...` and local paths mean what they always
did. A store without a `uri`, or a file that isn't TOML, stops the command with exit code 2.

## Shell completion

`rayferry completion SHELL` prints a completion script for bash, zsh or fish, built from the
command's own options, so it lists whatever this version has. Load it in your shell's startup
file:

```bash
eval "$(rayferry completion bash)"     # ~/.bashrc
eval "$(rayferry completion zsh)"      # ~/.zshrc
rayferry completion fish | source      # ~/.config/fish/config.fish
```

It completes the commands, each command's options, the values of options that take a fixed set,
such as `--overwrite`, and local paths.

## State directory

Each pair of source and destination gets its own folder, so running the same command finds it
again. One run at a time can use it. A second one on the same machine is refused, but when the state
is in a bucket, or in a shared folder without file locks, nothing stops it: give each run its own
`--state-dir`.

| File | Contents |
|---|---|
| `summary.json` | The last run's summary |
| `failures.parquet` | Every path with a problem, and why: not copied (failed, vanished, kept changing, or not a regular file), or copied but not deleted as `move` or `sync` should. Only present when there is something to list. |
| `hashes.parquet` | `rayferry hash`: a row a file, with its digests |
| `results.parquet` | `rayferry map`, `convert`, `pack`, `compact` and `unpack`: a row a file done (a part, for a file in parts), with its output's name (for an archive, the last file it wrote) or what the function returned |
| `removed.parquet` | Every path `sync` deleted at the destination, or `delete` deleted. After a dry run, or when `--max-delete` stopped it, what it would have deleted. |
| `copied-*.parquet` | With `--manifest`: every file copied, its size, version, CRC32C if one was computed, and the time. A resumed run adds its own. A run that is killed outright can leave out the last 5 minutes. |
| `uploads.json` | Open multipart uploads and the parts that have arrived, for resume |
| `pending.json` | Source files a move has still to delete, and uploads still to abort |
| `profile.json` | Speeds learned so far, loaded at the next run |
| `timeline.parquet` | One row per node per second, and fewer in long runs: what it used and what it was estimated to handle |
| `run.json` | When the run started, and which attempt it is |

Only you can read a state directory that Rayferry makes.
