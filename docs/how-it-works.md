# How it works

Copying a million small files is limited by how many requests a store accepts per second. Copying a
few huge ones is limited by bandwidth. Most real datasets hold both. A tool that works through one
kind at a time leaves the other limit idle, so Rayferry runs them side by side and keeps adjusting
the mix.

<img src="../assets/architecture.gif" width="800" alt="Animation of a copy from Amazon S3 to Google Cloud Storage. Ray tasks compare both listings, the driver batches small files and splits large ones into parts, and three Ray nodes copy them in parallel while reporting back to the driver.">

This is a copy from S3 to Google Cloud Storage. When both ends are in the same store, the store can
do the copying itself, and the bytes never reach your nodes.

## List both sides together

Each listing task takes a range of names, lists it at the source and the destination, and keeps
only the files that need work. Nobody has to compare two full listings. On S3 and Google Cloud
Storage the first task lists one page of names, and copying starts as soon as that page comes back.
On a store that is walked, it lists folders until it has 1,000 names, and a folder always comes
whole. What it hands back is listed with four times as many names a task, up to 20,000, while the
first files are copied.

S3 and Google Cloud Storage are split by key range, so a flat folder with a million files lists in
parallel. With `--include 'logs/2025-*'` only the keys that begin with `logs/2025-` are listed. A
range that begins at a folder is first cut at that folder's subfolders, with one request and at most
64 cuts, before any of its keys are listed. A range that still has keys left after a task is cut
where the keys of its first page suggest, and also at the folders past its last key, which takes one
request for each folder above that key. When only the source is split this way, its files are looked
up at the destination by name, so a huge folder there isn't listed to find a few of them. Other
stores are walked directory by directory, and skip the folders an `--include` pattern can't reach.

Up to two listings run at once for each node, or four on a cluster of one or two nodes. While no
file waits to be copied, so that the run waits on listing alone, up to 16 run for each node.

Before the cuts at folders and the wider listing, a tree of folders listed slowly. On S3, 100,000
keys in 100 folders took 10 to 12 seconds in the races of the other jobs. On one machine, `rayferry
scan` of those keys took 10.9 seconds; with eight listings a node it took 9.1, and with ranges cut
only at the folders past each page, 10.6. A copy of those files was no faster with eight listings a
node: 30.9 seconds against 30.4, the median of three each. Copying starts as soon as the first files
are listed, and 100,000 copies in 28 seconds is about 3,500 a second, S3's limit for writes to one
prefix. So while files wait to be copied, listings stay at two a node. A copy of the benchmarks'
50 GB sample, 47,342 files already all at the destination, took 14.1 to 14.8 seconds from S3 to S3
at commit `5a9645d` and 7.7 to 7.8 at `7f7f924`, which added both. To a local disk it took 11.5 to
12.0 seconds, then 8.1 to 8.3.

A directory with more than 100,000 entries on a filesystem is split by name between several tasks. In
Azure and S3 Express such a folder is listed in parts, one after another. One task still lists the
whole folder when neither end can look files up quickly, as between two Azure containers, and in
every fsspec store. It needs memory for all of that folder's names.

Listing pauses when 500,000 files are waiting, and goes on once half of them have been handed out.

## Group files by size

Files wait in queues: under 64 KiB, under 1 MiB, under 16 MiB and under 256 MiB. Anything from
256 MiB up is cut into parts, which can go to different nodes. The file with the most bytes left is
always cut next. Otherwise one giant file could end up finishing alone.

One Ray task takes a batch from one queue, sized to run for about 5 seconds. Batches are shorter at
the start, while Rayferry is still learning, and at the end, so nodes finish together.

## Give each task the right share

Each batch has a predicted use of five things on its node: network in, network out, disk reads, disk
writes and CPU. A node takes a batch only while each of its estimates has room for it, as a store
does for requests. A node running nothing takes any one batch, however large.

The task asks Ray for the CPUs it is predicted to use, rounded up to one of a fixed set of values so
that Ray can reuse its worker processes. A batch that moves an eighth of a 32-CPU node's network at
a tenth of a core asks for an eighth of a CPU. Until December 2026 its share of the network set its
CPUs, 4 of them, and eight such batches held every CPU of a node whose network card was at 80%.

A batch is sized for at most an eighth of each estimate of its node, so that batches pack finely. On
a node with fewer than 16 CPUs it may take more, as one batch per CPU must still fill the node.

When a node has room, Rayferry picks the batch that best fits what is left on the node and at the
stores.

A node runs at most one task per CPU, because each task is a worker process. Where an object store
makes the copy, a task moves no bytes and only waits for replies, so it may keep many requests open
at once: enough to give the store its estimated rate for 5 seconds, shared among all the CPUs in the
cluster, from 128 to 256 a task. With at most 128, a single machine left most of its CPUs idle.
Memory, a short queue and the limits below can give a task fewer.

## Read and write at once

A file of 1 MiB or more, and each part of a larger one, is written while it is read. One thread reads
it into a buffer of 8 MiB, and the task's thread sends on what has arrived, so the network card
carries the file in and out at once. In a simulated run of eight nodes copying between buckets, this
took the copy from 61 s to 38 s, where the network cards allowed 33.

The last bytes go out only once the read has ended well and, with checksums, has matched the
source's CRC32C, so a store never keeps a copy whose read failed. Both stores must support it: S3
over HTTPS, and filesystems. An S3 bucket that checks a CRC32C sent with each write, as AWS buckets
do by default, also needs `awscrt`, which `rayferry[s3]` installs. Without it, and between other
stores, a file is read whole and then written. Uploads to S3 over HTTPS are sent unsigned, as the
AWS SDKs send streamed uploads: TLS and the CRC32C protect them.

## Keep to the limits

A task also keeps to `--max-connections`, to the connections a store's client holds open (`max_pool`
for S3), and to the threads and open files its node allows. A container can allow few.

The S3, Google Cloud and Azure clients of one process share a single look-up of the store's
address, renewed every 5 seconds, and read the trusted certificates once, not once a connection.
Thousands of connections opened the old way took seconds of CPU, and so many look-ups at once can be
more than a cloud network answers. Connections through a proxy are made as before.

## Learn while running

Two things are learned: how long requests take, and how much each node and store can handle.

The time a request takes is modeled as a fixed cost plus a cost per byte, for each store and type of
file. Every finished batch updates the model, and data from 30 seconds ago counts half as much as
new data.

Requests that move no bytes are modeled by kind: looking at a file, starting, finishing or abandoning
a multipart upload, and deleting. Finishing an upload costs more for each part, and a delete for
each name in it. A store counts each name in a delete as a request in its class of writes, as S3
does against its 3,500 a second, so Rayferry does too. A move's deletes at its source have an
estimate of their own, and `sync` deletes through the same batches as copies. Until December 2026
they shared one cost, and a delete of 1,000 names was counted as a single read.

A task of deletes takes the names a quarter of its store's estimate deletes in about a second, and
splits a batch when that is fewer than it holds. On AWS each name is a delete of its own, 64 at
once, and only of the version listed: S3 throttled batches of 1,000 names from about 2,000 a
second, with the versions or without, where one process sent it 950 single deletes a second without
a throttle. Other stores with S3's API, and undeletes, get batches. Sized by threads alone,
one task took every name waiting and ran for ten seconds while the others found none to take.
Names the store throttles go back to the dispatcher, to be sent at the rate it allows once it has
heard. Retried inside the task, they held it for up to 18 seconds while the estimate fell. A move
still deletes a source only once the task that copied it reports, so what the last tasks copied is
deleted after them: in a simulated move of 100,000 small files, about 29,000 deletes were still
waiting when the copies ended.

Capacity is adjusted once a second. An estimate that is holding work back
goes up while requests keep their speed, and a store's only while it finishes about as many requests
as it is sent. It comes down when requests slow, when a store throttles, or when the network starts
resending packets. TCP finds the speed of a link in much the same way.

What was learned is saved, so the next run between the same two places starts from it. `--perf-profile`
carries it to other places too.

## Finish cleanly

Near the end, a batch running more than twice its predicted time can be sent a second time, and the
first try to finish wins. Every write is atomic, so the two can't damage each other's files.

When the bytes pass through the nodes, or the destination is a filesystem, batches of whole files
get a second try on another node in the last 5% of the work, as until then the network is busy with
first tries. Parts of large files don't, and nothing does with a single node. Where an object store
makes the copy, a second try costs the nodes almost nothing, so files and parts get one as soon as
everything has been sent, from another process if there is a single node.

Files sent whole get no second try with `--overwrite never`, and nothing does in a move within one
filesystem, which renames. A second try needs a node with a CPU free, and waits while the store is
at its estimated limit of requests.

## The same loop for other jobs

A copy is one bulk job of many. Each other command runs through the same loop: list, cost each file
from what the listing says of it, fill units that fit what each node and store can take, and learn
from what they report. What changes is the work a file gets, and so what it costs.

| Command | What each file gets | What it is costed as |
|---|---|---|
| `delete` | A delete of its own on AWS, 64 at once; elsewhere a key in a batch, where the store takes them | One request a key, in the store's class of writes. S3 takes about 3,500 a second |
| `check --checksum`, `hash` | A read, digested as the bytes arrive: of both sides, to check | The reads, and the CPU each digest takes per byte, learned while running |
| `rewrite` | A copy onto itself that the store makes, only of the version listed | A copy inside the store |
| `restore`, `undelete` | A request to make it readable, or to bring it back | One request each |
| `map`, `convert` | A read, your function or a converter, and a write | The function as a resource of its own: its time, CPU and memory per byte, and the bytes it returns per byte it is given, learned while running |
| `map --lambda` | An invocation of your Lambda function | A request to Lambda, whose limit is learned from its throttles |
| `pack`, `compact` | A place in a group of files that becomes one output | The group's reads, 16 at a time, and one write |
| `stage` | A copy onto every node's own disk | A copy for each node, run on that node alone |

So a conversion that needs every CPU gets them, a delete runs at the rate the store takes keys, and
a function that holds a lot of memory for each byte it is given gets fewer files at once.

## Where to look in the code

| Module | Job |
|---|---|
| `scan.py`, `listing.py` | Paired listings |
| `packer.py` | Queues, batches and `num_cpus` |
| `model.py` | Request times |
| `control.py` | Capacity estimates, and pausing bad nodes |
| `dispatch.py` | The loop that ties these together |
| `worker.py` | The Ray task that moves bytes |
| `sync.py` | What a `sync` may delete |
| `maps.py`, `formats.py` | `map`'s functions and Lambda, and `convert`'s formats |
| `shards.py` | `pack`, `compact` and `unpack` |
| `roots.py` | Which place a URI means, and whether a node sees it |
| `backends/` | One module per kind of store |
