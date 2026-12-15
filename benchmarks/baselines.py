"""Other ways to copy the same files, timed by run_bench.py exactly as rayferry is.

    s5cmd        s5cmd on the driver's node, 256 workers (its default)
    s5cmd-nodes  s5cmd on every node, the files split evenly by bytes: static sharding
    awscli       aws s3 cp --recursive, default settings
    rclone       rclone copy --transfers 64 --checkers 64 (its default is 4 and 8)
    rclone-stream  the same with --disable copy: every byte through its node, as when the
                 source and destination need different credentials
    raydata      Ray Data: its binary-file reader, then map_batches writing each file
    raydata-io   the same, reserving 0.25 CPU a task for both, as tuned for waiting on I/O
    raydata-copy Ray Data over the shuffled file list, each task copying a few files inside
                 S3 with copy_object (boto3's multipart copy over 5 GB, 64 parts at once),
                 0.1 CPU a task; S3 only
    naive        one Ray task per file, num_cpus=1, streamed with pyarrow

Between two S3 locations s5cmd, the AWS CLI and rclone copy inside S3 (CopyObject), as they
do by default; Ray Data and naive move every byte through the cluster. The Ray Data pipelines
are set up as a careful user would: S3 clients that wait out throttling, one request per small
file, tasks that are retried when they fail, rather than failing the job, and an hour without
progress before Ray Data gives up, as it reads a 50 GB file in one stream. Each returns what
landed at the destination, and a tool's exit code, however it ended: run_bench compares
what landed with the source, so a tool that copies some files and fails others shows both.
"""

from __future__ import annotations

import hashlib
import heapq
import io
import os
import random
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import uuid
import zipfile
from collections.abc import Callable
from typing import Any

import boto3
import pyarrow.fs as pafs
import ray
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from ray.data._internal.datasource.binary_datasource import BinaryDatasource
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from rayferry.cluster import alive_nodes

CHUNK = 8 << 20
TOOLS = "/tmp/rayferry-bench-tools"
# Pinned releases and the SHA-256 their projects publish (s5cmd_checksums.txt, SHA256SUMS),
# from GitHub: downloads.rclone.org refuses Python's default client (HTTP 403).
S5CMD = ("https://github.com/peak/s5cmd/releases/download/v2.3.0/s5cmd_2.3.0_Linux-64bit.tar.gz",
         "de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4")
RCLONE = ("https://github.com/rclone/rclone/releases/download/v1.68.2/rclone-v1.68.2-linux-amd64.zip",
          "0e6fa18051e67fc600d803a2dcb10ddedb092247fc6eee61be97f64ec080a13c")
AWSCLI = "awscli==1.46.3"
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


def _fetch(release: tuple[str, str]) -> bytes:
    """A release archive, refused unless it hashes to what its project published."""
    url, sha256 = release
    with urllib.request.urlopen(url, timeout=300) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise RuntimeError(f"{url}: SHA-256 does not match the published checksum")
    return data


def s5cmd_path() -> str:
    path = f"{TOOLS}/s5cmd"
    if not os.path.exists(path):
        os.makedirs(TOOLS, exist_ok=True)
        with tarfile.open(fileobj=io.BytesIO(_fetch(S5CMD))) as tar:
            tar.extract("s5cmd", TOOLS, filter="data")
    return path


def rclone_path() -> str:
    path = f"{TOOLS}/rclone"
    if not os.path.exists(path):
        os.makedirs(TOOLS, exist_ok=True)
        with zipfile.ZipFile(io.BytesIO(_fetch(RCLONE))) as z:
            data = z.read(next(n for n in z.namelist() if n.endswith("/rclone")))
        with open(path, "wb") as f:
            f.write(data)
        os.chmod(path, 0o755)
    return path


def aws_path() -> str:
    """The image's AWS CLI, or one in its own venv so its botocore pin stays out of ours."""
    if found := shutil.which("aws"):
        return found
    venv = f"{TOOLS}/awscli"
    if not os.path.exists(f"{venv}/bin/aws"):
        subprocess.run([sys.executable, "-m", "venv", venv], check=True)
        subprocess.run([f"{venv}/bin/pip", "install", "-q", AWSCLI], check=True)
    return f"{venv}/bin/aws"


def _run(cmd: list[str], env: dict[str, str] | None = None) -> int:
    """Run a tool to the end or TIMEOUT; what landed by then is still counted."""
    try:
        return subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, env=env,
                              timeout=TIMEOUT).returncode
    except subprocess.TimeoutExpired:
        return TIMED_OUT


def run_s5cmd(src: str, dst: str) -> dict[str, Any]:
    code = _run([s5cmd_path(), "--numworkers", "256", "cp", src.rstrip("/") + "/*",
                 dst.rstrip("/") + "/"])
    return {**landed(dst), "exit": code}


@ray.remote(num_cpus=1)
def _s5cmd_commands(lines: list[str]) -> int:
    path = f"/tmp/s5cmd-{uuid.uuid4().hex}.txt"
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return _run([s5cmd_path(), "--numworkers", "256", "run", path])


def run_s5cmd_nodes(src: str, dst: str) -> dict[str, Any]:
    """Split the files across nodes by bytes (largest first, to the least loaded), once."""
    nodes = list(alive_nodes())
    loads = [(0, i) for i in range(len(nodes))]
    shards: list[list[str]] = [[] for _ in nodes]
    for rel, size in sorted(listing(src), key=lambda f: -f[1]):
        load, i = heapq.heappop(loads)
        shards[i].append(f'cp "{src.rstrip("/")}/{rel}" "{dst.rstrip("/")}/{rel}"')
        heapq.heappush(loads, (load + size, i))
    codes = ray.get([_s5cmd_commands.options(scheduling_strategy=NodeAffinitySchedulingStrategy(
        node, soft=False)).remote(lines) for node, lines in zip(nodes, shards, strict=True)
        if lines])
    return {**landed(dst), "exit": max(codes, default=0)}


def run_awscli(src: str, dst: str) -> dict[str, Any]:
    code = _run([aws_path(), "s3", "cp", "--recursive", "--only-show-errors", src, dst])
    return {**landed(dst), "exit": code}


def _rclone_target(uri: str) -> str:
    return ":s3:" + uri.removeprefix("s3://") if uri.startswith("s3://") else uri


def run_rclone(src: str, dst: str, *flags: str) -> dict[str, Any]:
    env = {**os.environ, "RCLONE_S3_PROVIDER": "AWS", "RCLONE_S3_ENV_AUTH": "true",
           "RCLONE_S3_REGION": os.environ.get("AWS_REGION", "us-east-1")}
    code = _run([rclone_path(), "copy", _rclone_target(src), _rclone_target(dst),
                 "--transfers", "64", "--checkers", "64", *flags], env=env)
    return {**landed(dst), "exit": code}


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


def run_raydata(src: str, dst: str, num_cpus: float | None = None) -> dict[str, Any]:
    ray.data.DataContext.get_current().execution_no_progress_timeout_s = STALLED
    sfs, root = patient(src)

    def write(batch: dict[str, Any]) -> dict[str, list[int]]:
        fs, droot = patient(dst)
        for path, data in zip(batch["path"], batch["bytes"], strict=True):
            target = f"{droot}/{path[len(root) + 1:]}"
            if isinstance(fs, pafs.LocalFileSystem):
                os.makedirs(os.path.dirname(target), exist_ok=True)
            with fs.open_output_stream(target, compression=None) as out:
                out.write(data)
        return {"files": [len(batch["path"])], "bytes": [sum(len(b) for b in batch["bytes"])]}

    ds = ray.data.read_datasource(StoredBytes(root, include_paths=True, filesystem=sfs),
                                  num_cpus=num_cpus, ray_remote_args={"retry_exceptions": True})
    ds.map_batches(write, batch_format="numpy", num_cpus=num_cpus,
                   retry_exceptions=True).materialize()
    return landed(dst)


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
    return landed(dst)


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
    return landed(dst)


RUNNERS: dict[str, Callable[[str, str], dict[str, Any]]] = {
    "s5cmd": run_s5cmd, "s5cmd-nodes": run_s5cmd_nodes, "awscli": run_awscli,
    "rclone": run_rclone, "raydata": run_raydata, "naive": run_naive,
    "rclone-stream": lambda src, dst: run_rclone(src, dst, "--disable", "copy"),
    "raydata-io": lambda src, dst: run_raydata(src, dst, num_cpus=0.25),
    "raydata-copy": run_raydata_copy,
}
