"""Other ways to copy the same files, timed by run_bench.py exactly as rayferry is.

    s5cmd        s5cmd, 256 workers (its default)
    s5cmd-nodes  s5cmd on every node, the files split evenly by bytes: static sharding
    awscli       aws s3 cp --recursive, default settings
    awscli-tuned the same with 64 requests at once and, to or from a local disk, its faster
                 transfer client (CRT), which it does not use between two S3 locations
    rclone       rclone copy --transfers 64 --checkers 64 (its default is 4 and 8)
    rclone-stream  the same with --disable copy: every byte through its node, as when the
                 source and destination need different credentials
    s3sync       s3sync, 256 workers and 32 parts at once (its default is 16 and 16)
    s3p          s3p, 500 copies at once (its default), S3 only; copy requests up to 5 GiB,
                 the AWS CLI for anything larger
    juicefs      juicefs sync, 256 threads and 16 listing (its default is 10 and 1)
    juicefs-nodes  the same in its cluster mode, on every node
    juicefs-nodes-32, juicefs-nodes-default  with 32 threads a node, and with its own settings
    msc-nodes    NVIDIA's Multi-Storage Client, msc sync on this Ray cluster, as it comes: 8
                 workers of 8 threads, each batch of files staged on local disk
    msc-nodes-tuned  the same with 32 workers of 4 threads, its Rust client, and batches of 10
                 files staged in memory, which no file may then exceed. (With more workers on a
                 node, some are refused credentials by EC2 and their files fail.)
    raydata      Ray Data: its binary-file reader, then map_batches writing each file
    raydata-io   the same, tuned: 0.25 CPU a task for both, as they mostly wait on I/O, and
                 files shuffled, as in listing order the largest share one task
    raydata-copy Ray Data over the shuffled file list, each task copying a few files inside
                 S3 with copy_object (boto3's multipart copy over 5 GB, 64 parts at once),
                 0.1 CPU a task; S3 only
    naive        one Ray task per file, num_cpus=1, streamed with pyarrow

Between two S3 locations s5cmd, the AWS CLI, rclone, s3sync and s3p copy inside S3
(CopyObject); JuiceFS, msc, Ray Data and naive move every byte through the cluster. The
command-line tools run on one of the nodes that take work, or on all of them for -nodes,
and never on a head node that may be smaller. The Ray Data pipelines are set up as a careful
user would: S3 clients that wait out throttling, one request per small file, tasks that are
retried when they fail, rather than failing the job, and an hour without progress before Ray
Data gives up, as it reads a 50 GB file in one stream. Each returns a tool's exit code, if it
has one. run_bench installs the tools before any timing, and lists what landed after it, so a
tool that copies some files and fails others shows both.
"""

from __future__ import annotations

import hashlib
import heapq
import io
import json
import os
import random
import subprocess
import sys
import tarfile
import urllib.request
import uuid
import zipfile
from collections.abc import Callable, Iterable
from typing import Any, Literal

import boto3
import pyarrow as pa
import pyarrow.fs as pafs
import ray
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from ray.data._internal.datasource.binary_datasource import BinaryDatasource
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry.cluster import alive_nodes

CHUNK = 8 << 20
TOOLS = "/tmp/rayferry-bench-tools"
GITHUB = "https://github.com"  # downloads.rclone.org refuses Python's default client (HTTP 403)
# Pinned releases and the SHA-256 their projects publish beside them.
RELEASES = {
    "s5cmd": (f"{GITHUB}/peak/s5cmd/releases/download/v2.3.0/s5cmd_2.3.0_Linux-64bit.tar.gz",
              "de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4"),
    "rclone": (f"{GITHUB}/rclone/rclone/releases/download/v1.76.1/rclone-v1.76.1-linux-amd64.zip",
               "76e009a1d5d9325eeec3f9e0f6140c48f7b06a8cc66cec4d8ce8f1024ffa6c31"),
    "s3sync": (f"{GITHUB}/nidor1998/s3sync/releases/download/v1.65.0/"
               "s3sync-1.65.0-linux-glibc2.28-x86_64.tar.gz",
               "9fd09c96137267352c11976efc2f97ee7e472b529767afb5919a7568db59c8df"),
    "juicefs": (f"{GITHUB}/juicedata/juicefs/releases/download/v1.4.2/"
                "juicefs-1.4.2-linux-amd64.tar.gz",
                "79648a0a67145bf42ca4e8336578c13a5bbc9a0bd34df340b3b93dac1e975247"),
    "node": ("https://nodejs.org/dist/v26.15.0/node-v26.15.0-linux-x64.tar.gz",
             "a531f5c08156828506cb0db029ef0ed4c4411482a2961763bcb1408ff2dbc0c0"),
}
AWSCLI = "awscli[crt]==1.46.3"
JUICEFS = ("--threads", "256", "--list-threads", "16", "--list-depth", "3")
MSC = "multi-storage-client[boto3,ray]==1.7.0"
S3P = ("s3p@3.7.2", "--before=2026-12-01")  # the date settles its dependencies' versions
TIMEOUT: float | None = None  # seconds a command-line tool may run (set by run_bench)
TIMED_OUT = 124  # the exit code `timeout` uses
STALLED = 3600.0  # seconds without progress before a Ray Data pipeline fails


def listing(uri: str) -> list[tuple[str, int]]:
    fs, root = pafs.FileSystem.from_uri(uri.rstrip("/"))
    infos = fs.get_file_info(pafs.FileSelector(root, recursive=True, allow_not_found=True))
    return [(i.path[len(root) + 1:], i.size or 0) for i in infos
            if i.type == pafs.FileType.File]


def landed(dst: str) -> dict[str, Any]:
    files = listing(dst)
    return {"files": len(files), "bytes": sum(s for _, s in files)}


def _fetch(name: str) -> bytes:
    """A release archive, refused unless it hashes to what its project published."""
    url, sha256 = RELEASES[name]
    with urllib.request.urlopen(url, timeout=300) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise RuntimeError(f"{url}: SHA-256 does not match the published checksum")
    return data


def tool(name: str) -> str:
    """The path of a release's program on this node, downloaded on first use."""
    path = f"{TOOLS}/{name}"
    if not os.path.exists(path):
        os.makedirs(TOOLS, exist_ok=True)
        data = io.BytesIO(_fetch(name))
        if RELEASES[name][0].endswith(".zip"):
            with zipfile.ZipFile(data) as z:
                program = z.read(next(n for n in z.namelist() if n.endswith(f"/{name}")))
        else:
            with tarfile.open(fileobj=data) as tar:
                program = next(tar.extractfile(m).read() for m in tar  # type: ignore[union-attr]
                               if m.isfile() and os.path.basename(m.name) == name)
        with open(path, "wb") as f:
            f.write(program)
        os.chmod(path, 0o755)
    return path


def _venv(name: str, program: str, *packages: str) -> str:
    """A program from packages in a venv of their own, so their pins stay out of ours."""
    venv = f"{TOOLS}/{name}"
    if not os.path.exists(f"{venv}/bin/{program}"):
        subprocess.run([sys.executable, "-m", "venv", venv], check=True, timeout=600)
        subprocess.run([f"{venv}/bin/pip", "install", "-q", *packages], check=True, timeout=900)
    return f"{venv}/bin/{program}"


def aws_path() -> str:
    return _venv("awscli", "aws", AWSCLI)


def msc_path() -> str:
    return _venv("msc", "msc", MSC, f"ray=={ray.__version__}")


def s3p_path() -> str:
    """s3p, with Node.js to run it and the AWS CLI it calls for files over 5 GiB."""
    aws_path()
    home = f"{TOOLS}/s3p"
    if not os.path.exists(f"{home}/node_modules/.bin/s3p"):
        with tarfile.open(fileobj=io.BytesIO(_fetch("node"))) as tar:
            tar.extractall(TOOLS, filter="data")
        os.replace(f"{TOOLS}/node-v26.15.0-linux-x64", f"{TOOLS}/node")
        subprocess.run([f"{TOOLS}/node/bin/npm", "install", "--prefix", home, "--ignore-scripts",
                        "--no-audit", "--no-fund", *S3P], check=True, timeout=600, env=_s3p_env())
    return f"{home}/node_modules/.bin/s3p"


def _s3p_env() -> dict[str, str]:
    return {**os.environ,
            "PATH": f"{TOOLS}/node/bin:{TOOLS}/awscli/bin:{os.environ.get('PATH', '')}"}


@ray.remote(num_cpus=1)
def _call(function: Callable[..., Any], *args: Any) -> Any:
    return function(*args)


def _on(node_id: str, function: Callable[..., Any], *args: Any) -> Any:
    pinned = NodeAffinitySchedulingStrategy(node_id, soft=False)
    return _call.options(scheduling_strategy=pinned).remote(function, *args)


def on_worker(run: Callable[[str, str], dict[str, Any]]) -> Callable[[str, str], dict[str, Any]]:
    """Run a command-line tool on one of the nodes that take work, the machines Rayferry
    uses: the head node this script runs on may be smaller and would hold the tool back."""
    return lambda src, dst: ray.get(_on(next(iter(alive_nodes())), run, src, dst))


def install(methods: Iterable[str]) -> None:
    """Put the tools the methods need on every node, so no timing includes a download."""
    for needed in {NEEDS[m] for m in methods if m in NEEDS}:
        ray.get([_on(node, needed) for node in alive_nodes()])


def _run(cmd: list[str], env: dict[str, str] | None = None) -> int:
    """Run a tool to the end or TIMEOUT; what landed by then is still counted."""
    try:
        return subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, env=env,
                              timeout=TIMEOUT).returncode
    except subprocess.TimeoutExpired:
        return TIMED_OUT


def run_s5cmd(src: str, dst: str) -> dict[str, Any]:
    return {"exit": _run([tool("s5cmd"), "--numworkers", "256", "cp", src.rstrip("/") + "/*",
                          dst.rstrip("/") + "/"])}


def _s5cmd_commands(lines: list[str]) -> int:
    path = f"/tmp/s5cmd-{uuid.uuid4().hex}.txt"
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return _run([tool("s5cmd"), "--numworkers", "256", "run", path])


def run_s5cmd_nodes(src: str, dst: str) -> dict[str, Any]:
    """Split the files across nodes by bytes (largest first, to the least loaded), once."""
    nodes = list(alive_nodes())
    loads = [(0, i) for i in range(len(nodes))]
    shards: list[list[str]] = [[] for _ in nodes]
    for rel, size in sorted(listing(src), key=lambda f: -f[1]):
        load, i = heapq.heappop(loads)
        shards[i].append(f'cp "{src.rstrip("/")}/{rel}" "{dst.rstrip("/")}/{rel}"')
        heapq.heappush(loads, (load + size, i))
    codes = ray.get([_on(node, _s5cmd_commands, lines)
                     for node, lines in zip(nodes, shards, strict=True) if lines])
    return {"exit": max(codes, default=0)}


def run_awscli(src: str, dst: str) -> dict[str, Any]:
    return {"exit": _run([aws_path(), "s3", "cp", "--recursive", "--only-show-errors", src, dst])}


def run_awscli_tuned(src: str, dst: str) -> dict[str, Any]:
    config = f"{TOOLS}/awscli.ini"
    with open(config, "w") as f:
        f.write("[default]\ns3 =\n  max_concurrent_requests = 64\n  max_queue_size = 10000\n"
                "  preferred_transfer_client = crt\n  target_bandwidth = 12.5Gb/s\n")
    return {"exit": _run([aws_path(), "s3", "cp", "--recursive", "--only-show-errors", src, dst],
                         env={**os.environ, "AWS_CONFIG_FILE": config})}


def _rclone_target(uri: str) -> str:
    return ":s3:" + uri.removeprefix("s3://") if uri.startswith("s3://") else uri


def run_rclone(src: str, dst: str, *flags: str) -> dict[str, Any]:
    env = {**os.environ, "RCLONE_S3_PROVIDER": "AWS", "RCLONE_S3_ENV_AUTH": "true",
           "RCLONE_S3_REGION": os.environ.get("AWS_REGION", "us-east-1")}
    return {"exit": _run([tool("rclone"), "copy", _rclone_target(src), _rclone_target(dst),
                          "--transfers", "64", "--checkers", "64", *flags], env=env)}


def run_s3sync(src: str, dst: str) -> dict[str, Any]:
    inside = ["--server-side-copy"] if dst.startswith("s3://") else []
    return {"exit": _run([tool("s3sync"), *inside, "--worker-size", "256",
                          "--max-parallel-uploads", "32", src.rstrip("/") + "/",
                          dst.rstrip("/") + "/"])}


def run_s3p(src: str, dst: str) -> dict[str, Any]:
    (sbucket, _, sroot), (dbucket, _, droot) = (
        u.removeprefix("s3://").rstrip("/").partition("/") for u in (src, dst))
    return {"exit": _run([s3p_path(), "cp", "--bucket", sbucket, "--prefix", f"{sroot}/",
                          "--to-bucket", dbucket, "--to-prefix", f"{droot}/",
                          "--large-copy-threshold", str(5 << 30)], env=_s3p_env())}


def run_juicefs(src: str, dst: str, workers: list[str] | None = None,
                flags: Iterable[str] = JUICEFS) -> dict[str, Any]:
    """juicefs sync; with workers, the addresses of the other nodes it should start on."""
    env, cluster = dict(os.environ), []
    if workers:
        env["PATH"] = f"{_remote_shell()}:{env.get('PATH', '')}"
        cluster = ["--worker", ",".join(workers)]
    return {"exit": _run([tool("juicefs"), "sync", *flags, *cluster, src.rstrip("/") + "/",
                          dst.rstrip("/") + "/"], env=env)}


def run_juicefs_nodes(src: str, dst: str, flags: Iterable[str] = JUICEFS) -> dict[str, Any]:
    first, *others = alive_nodes().values()
    return ray.get(_on(first.id, run_juicefs, src, dst, [n.ip for n in others], flags))


SSH = """#!{python}
import subprocess, sys
import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
host, command = sys.argv[1], " ".join(sys.argv[2:]).replace("/tmp/juicefs", "{tools}/juicefs")
ray.init(address="auto", logging_level="ERROR", log_to_driver=False)
node = next(n["NodeID"] for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"] == host)
@ray.remote(num_cpus=1, scheduling_strategy=NodeAffinitySchedulingStrategy(node, soft=False))
def run(command):
    done = subprocess.run(command, shell=True, capture_output=True, text=True)
    return done.returncode, done.stderr[-2000:]
code, errors = ray.get(run.remote(command))
sys.stderr.write(errors)
sys.exit(code)
"""


def _remote_shell() -> str:
    """A directory with an `ssh` that starts a command through Ray, as JuiceFS starts its
    workers over SSH, and an `rsync` that does nothing, as `install` has put it everywhere."""
    folder = f"{TOOLS}/remote"
    os.makedirs(folder, exist_ok=True)
    for name, text in (("ssh", SSH.format(python=sys.executable, tools=TOOLS)),
                       ("rsync", "#!/bin/sh\n")):
        with open(f"{folder}/{name}", "w") as f:
            f.write(text)
        os.chmod(f"{folder}/{name}", 0o755)
    return folder


# What `msc sync --ray-cluster` runs, with workers that use its venv and see its settings.
MSC_SYNC = """
import os, sys
import multistorageclient as msc, ray
from multistorageclient.types import ExecutionMode
seen = {k: v for k, v in os.environ.items() if k.startswith(("MSC_", "AWS_")) or k == "TMPDIR"}
ray.init(address="auto", log_to_driver=False,
         runtime_env={"py_executable": sys.executable, "env_vars": seen})
msc.sync(sys.argv[1], sys.argv[2], execution_mode=ExecutionMode.RAY)
"""


def run_msc_nodes(src: str, dst: str, **settings: str) -> dict[str, Any]:
    python = os.path.join(os.path.dirname(msc_path()), "python")
    env = {**os.environ, "RAY_OVERRIDE_JOB_RUNTIME_ENV": "1", "MSC_SUPPRESS_PROGRESS_BAR": "1",
           **settings}
    env.pop("RAY_RUNTIME_ENV_HOOK", None)  # a hook from the cluster's Python, not in this venv
    return {"exit": _run([python, "-c", MSC_SYNC, src, dst], env=env)}


def run_msc_nodes_tuned(src: str, dst: str) -> dict[str, Any]:
    (sbucket, _, sroot), (dbucket, _, droot) = (
        u.removeprefix("s3://").rstrip("/").partition("/") for u in (src, dst))
    config = f"{TOOLS}/msc.json"
    with open(config, "w") as f:
        json.dump({"profiles": {name: {"storage_provider": {"type": "s3", "options": {
            "base_path": bucket, "region_name": os.environ.get("AWS_REGION", "us-east-1"),
            "rust_client": {}}}} for name, bucket in (("src", sbucket), ("dst", dbucket))}}, f)
    return run_msc_nodes(f"msc://src/{sroot}", f"msc://dst/{droot}", MSC_CONFIG=config,
                         MSC_NUM_PROCESSES="32", MSC_NUM_THREADS_PER_PROCESS="4",
                         MSC_SYNC_BATCH_SIZE="10", TMPDIR="/dev/shm")


class StoredBytes(BinaryDatasource):
    """read_binary_files' datasource, reading the bytes as stored. Ray takes compression=None
    to mean "infer it from the name", so read_binary_files gunzips anything named *.gz (and
    fails on a .gz that is not gzip): it cannot copy such files byte for byte."""

    def resolve_compression(self, path: str, open_args: dict[str, Any]) -> str | None:
        return None


def patient(uri: str) -> tuple[pafs.FileSystem, str]:
    """A pyarrow filesystem for uri that rides out S3 throttling, where pyarrow's default
    gives up on SlowDown within a few tries, and that writes a small file with one request
    rather than the three of a multipart upload (allow_delayed_open)."""
    fs, path = pafs.FileSystem.from_uri(uri.rstrip("/"))
    if isinstance(fs, pafs.S3FileSystem):
        anonymous = uri.startswith("s3://anonymous@")
        fs = pafs.S3FileSystem(region=pafs.resolve_s3_region(path.partition("/")[0]),
                               anonymous=anonymous, allow_delayed_open=True,
                               retry_strategy=pafs.AwsStandardS3RetryStrategy(max_attempts=10))
    return fs, path


def run_raydata(src: str, dst: str, num_cpus: float | None = None,
                shuffle: Literal["files"] | None = None) -> dict[str, Any]:
    ray.data.DataContext.get_current().execution_no_progress_timeout_s = STALLED
    sfs, root = patient(src)

    def write(batch: pa.Table) -> dict[str, list[int]]:  # Arrow: the bytes are not copied again
        fs, droot = patient(dst)
        for path, data in zip(batch["path"].to_pylist(), batch["bytes"], strict=True):
            target = f"{droot}/{path[len(root) + 1:]}"
            if isinstance(fs, pafs.LocalFileSystem):
                os.makedirs(os.path.dirname(target), exist_ok=True)
            with fs.open_output_stream(target, compression=None) as out:
                out.write(data.as_buffer())
        return {"files": [batch.num_rows]}

    source = StoredBytes(root, include_paths=True, filesystem=sfs, shuffle=shuffle)
    ds = ray.data.read_datasource(source, num_cpus=num_cpus,
                                  ray_remote_args={"retry_exceptions": True})
    ds.map_batches(write, batch_format="pyarrow", num_cpus=num_cpus,
                   retry_exceptions=True).materialize()
    return {}


def run_raydata_copy(src: str, dst: str) -> dict[str, Any]:
    (sbucket, _, sroot), (dbucket, _, droot) = (
        u.removeprefix("s3://").rstrip("/").partition("/") for u in (src, dst))
    ray.data.DataContext.get_current().execution_no_progress_timeout_s = STALLED
    clients: dict[int, Any] = {}  # one per worker process: each unpickles its own copy

    def copy(row: dict[str, Any]) -> dict[str, Any]:
        if os.getpid() not in clients:
            clients[os.getpid()] = boto3.client("s3", config=Config(
                retries={"mode": "adaptive", "max_attempts": 10}, max_pool_connections=64))
        s3 = clients[os.getpid()]
        source = {"Bucket": sbucket, "Key": f"{sroot}/{row['rel']}"}
        if row["size"] <= 5 << 30:  # S3's limit for one CopyObject
            s3.copy_object(CopySource=source, Bucket=dbucket, Key=f"{droot}/{row['rel']}")
        else:
            # Built here: a TransferConfig pickled into the task comes out broken (boto3 1.44).
            wide = TransferConfig(multipart_chunksize=128 << 20, max_concurrency=64)
            s3.copy(source, dbucket, f"{droot}/{row['rel']}", Config=wide)
        return row

    files = [{"rel": rel, "size": size} for rel, size in listing(src)]
    random.Random(0).shuffle(files)  # in listing order the largest files share one task
    # About three files a block, so the tasks, not the blocks, limit concurrency.
    ds = ray.data.from_items(files, override_num_blocks=max(1, min(len(files) // 3, 20_000)))
    ds.map(copy, num_cpus=0.1, retry_exceptions=True).materialize()
    return {}


@ray.remote(num_cpus=1, max_retries=3, retry_exceptions=True)
def _naive_copy(src: str, dst: str, rel: str) -> int:
    sfs, sroot = pafs.FileSystem.from_uri(src)
    dfs, droot = pafs.FileSystem.from_uri(dst)
    target = f"{droot}/{rel}"
    if isinstance(dfs, pafs.LocalFileSystem):
        os.makedirs(os.path.dirname(target), exist_ok=True)
    moved = 0
    # compression=None both ways: copy stored bytes, never gunzip or gzip by file name
    with sfs.open_input_stream(f"{sroot}/{rel}", compression=None) as fin, \
            dfs.open_output_stream(target, compression=None) as fout:
        while chunk := fin.read(CHUNK):
            fout.write(chunk)
            moved += len(chunk)
    return moved


def run_naive(src: str, dst: str) -> dict[str, Any]:
    refs = [_naive_copy.remote(src, dst, rel) for rel, _ in listing(src)]
    for i in range(0, len(refs), 10_000):  # a file that fails after its retries is missing
        ray.wait(refs[i:i + 10_000], num_returns=len(refs[i:i + 10_000]))
    return {}


RUNNERS: dict[str, Callable[[str, str], dict[str, Any]]] = {
    "s5cmd": on_worker(run_s5cmd), "s5cmd-nodes": run_s5cmd_nodes,
    "awscli": on_worker(run_awscli), "awscli-tuned": on_worker(run_awscli_tuned),
    "rclone": on_worker(run_rclone),
    "rclone-stream": on_worker(lambda src, dst: run_rclone(src, dst, "--disable", "copy")),
    "s3sync": on_worker(run_s3sync), "s3p": on_worker(run_s3p),
    "juicefs": on_worker(run_juicefs), "juicefs-nodes": run_juicefs_nodes,
    "juicefs-nodes-32": lambda src, dst: run_juicefs_nodes(
        src, dst, ("--threads", "32", *JUICEFS[2:])),
    "juicefs-nodes-default": lambda src, dst: run_juicefs_nodes(src, dst, ()),
    "msc-nodes": on_worker(run_msc_nodes), "msc-nodes-tuned": on_worker(run_msc_nodes_tuned),
    "raydata": run_raydata, "naive": run_naive, "raydata-copy": run_raydata_copy,
    "raydata-io": lambda src, dst: run_raydata(src, dst, num_cpus=0.25, shuffle="files"),
}
_programs = {name: (lambda name=name: tool(name)) for name in RELEASES}
NEEDS: dict[str, Callable[[], str]] = {
    "awscli": aws_path, "awscli-tuned": aws_path, "s3p": s3p_path,
    "msc-nodes": msc_path, "msc-nodes-tuned": msc_path,
    **{m: _programs[m.split("-")[0]] for m in (
        "s5cmd", "s5cmd-nodes", "rclone", "rclone-stream", "s3sync", "juicefs", "juicefs-nodes",
        "juicefs-nodes-32", "juicefs-nodes-default")},
}
