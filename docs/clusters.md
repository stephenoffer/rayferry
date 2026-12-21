# Running on a cluster

Log in to any node of a Ray cluster and run the command there. That's all. Rayferry finds the cluster
through `RAY_ADDRESS` or Ray's own discovery and uses each node that has CPUs. With no cluster to
join, it starts Ray on the local machine.

Its own code is sent to the workers for you. Its libraries aren't, so install them on all the nodes,
including the one for your store (`boto3` for S3, say).

Connecting from outside the cluster through Ray Client isn't supported. Submit a job instead:

```bash
ray job submit --address http://HEAD_NODE:8265 \
  --runtime-env-json '{"pip": ["rayferry[all] @ git+https://github.com/stephenoffer/rayferry"]}' \
  -- python -m rayferry.cli copy s3://source/data s3://dest/data
```

The job installs everything on the workers too. [`examples/ray_job.sh`](../examples/ray_job.sh)
wraps this command. The cluster's Python needs `pip` for this, which `uv venv` leaves out unless you
add `--seed`.

## Each node is checked first

Before a node gets work, it has to list the source and read a byte of one of its files, then write
and delete a small object at the destination. If large files will be split, it opens and aborts a multipart upload as well. For a
local destination it writes 64 MiB, deletes it, and uses the speed as a starting estimate. A dry run
only reads. Each node also reports how many threads and open files it allows, as a container can
allow few, and its tasks stay within them.

A node that fails, or hasn't answered after 2 minutes, gets no work and is checked again after 5
minutes. Nodes that join during the run
go through the same checks and are then used. Scale up before you start, though: Rayferry doesn't
ask an autoscaler for more nodes.

## Local paths

A local path is only useful to the nodes that can see it. Rayferry puts a marker file in the
directory and looks for it from each node:

- On a shared filesystem they all see the marker, so they all work.
- On a local disk only the node running the command sees it. That node does the whole copy.

Where it can't write a marker, as in a read-only source, it compares a few of the directory's
entries instead. Every task looks again before it starts and before it reports, so a node that loses
a mount partway stops getting work, and its empty mount point isn't mistaken for an empty source.

## Sharing the cluster

CPUs that other work already holds are left alone. Rayferry's tasks reserve theirs through Ray like
any other. To keep some free from the start, set a cap:

```bash
rayferry copy s3://lake/events s3://lake/archive --max-cpus 128
```

The cap is for the whole cluster and covers listing, copying and deleting. The small process that
checks each node isn't counted: it reserves no CPU.

`--max-connections` limits how many connections the copying uses in the whole cluster, for a store,
a firewall or a NAT gateway that can't take thousands.

`--max-gbps` limits bandwidth into the destination instead. It slows the copying itself, so a few
large files keep to it as well as many small ones. A copy made inside an object store isn't limited,
because the data never crosses your network.

Each task also reserves the memory it will need: 160 MiB for its worker process, and about twice the
data its threads hold at once. A thread that writes a file while it reads it holds about 10 MiB,
whatever the file's size. A copy made inside a store holds no data, so its task reserves 160
MiB plus about 1.4 MiB a connection, rounded up to 256 or 512 MiB. Large files are sent in parts
sized to the node. Some stores demand large parts for very large files, 4 GB for a file of 40 TB on
S3 for example. If no node has the memory for one, that file fails and says so.
