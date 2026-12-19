"""Other ways to copy the same files, timed by run_bench.py exactly as rayferry is.

    s5cmd        s5cmd, 256 workers (its default)
    s5cmd-nodes  s5cmd on every node, the files split evenly by bytes: static sharding
    awscli       aws s3 cp --recursive, default settings
    awscli-tuned the same with 64 requests at once and, to or from a local disk, its faster
                 transfer client (CRT), which it does not use between two S3 locations
    rclone       rclone copy --transfers 64 --checkers 64
    rclone-default  rclone copy with its own settings: 4 and 8
    rclone-stream  the same with --disable copy: every byte through its node, as when the
                 source and destination need different credentials
    s3sync       s3sync, 256 workers and 32 parts at once (its default is 16 and 16)
    s3p          s3p, 500 copies at once (its default), S3 only; copy requests up to 5 GiB,
                 the AWS CLI for anything larger
    juicefs      juicefs sync, 256 threads and 16 listing (its default is 10 and 1)
    juicefs-nodes  the same in its cluster mode, on every node
    juicefs-nodes-32, juicefs-nodes-default  with 32 threads a node, and with its own settings
    msc-nodes    NVIDIA's Multi-Storage Client, msc sync --ray-cluster, as it comes; it must be
                 installed on every node: pip install "multi-storage-client[boto3,ray]==1.7.0"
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
Data gives up, as it reads a 50 GB file in one stream. They and naive run as a command of their
own, so that every method is timed from start to exit and can be ended when it takes too long.
Each returns its exit code. run_bench installs the tools before any timing, and lists what landed
after it, so a tool that copies some files and fails others shows both.
"""

from __future__ import annotations

import contextlib
import hashlib
import heapq
import io
import os
import platform
import random
import shutil
import signal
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
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
from verify import listing  # beside this script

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
    # Google's download page gives a checksum for its latest archive only, which changes. This is
    # the SHA-256 of the 595.0.0 archive whose MD5 matched the one Google's storage keeps for it,
    # 10Xn3XPTQZ6t/tvT/fxBiQ== (gs://cloud-sdk-release).
    "gcloud": ("https://storage.googleapis.com/cloud-sdk-release/"
               "google-cloud-cli-595.0.0-linux-x86_64.tar.gz",
               "74261a128caf8741c2b6aefff463cc452d2d39c0ece612b8d105a50526853134"),
}
AWSCLI = "awscli[crt]==1.46.3"
RCLONE = ("--transfers", "64", "--checkers", "64")
JUICEFS = ("--threads", "256", "--list-threads", "16", "--list-depth", "3")
S3P = ("s3p@3.7.2", "--before=2026-12-01")  # the date settles its dependencies' versions
# Where the two buckets are, when they differ: each tool is told in its own way. The job sets
# these, so they reach the nodes that run the tools.
SRC_REGION, DST_REGION = os.environ.get("BENCH_SRC_REGION"), os.environ.get("BENCH_DST_REGION")
TIMEOUT: float | None = None  # seconds a method may run (set by run_bench)
GRACE = 30.0  # seconds it then has to end by itself
TIMED_OUT = 124  # the exit code `timeout` uses
STALLED = 3600.0  # seconds without progress before a Ray Data pipeline fails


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


def aws_path() -> str:
    """The AWS CLI in its own venv, so its botocore pin stays out of ours."""
    venv = f"{TOOLS}/awscli"
    if not os.path.exists(f"{venv}/bin/aws"):
        subprocess.run([sys.executable, "-m", "venv", venv], check=True, timeout=600)
        subprocess.run([f"{venv}/bin/pip", "install", "-q", AWSCLI], check=True, timeout=600)
    return f"{venv}/bin/aws"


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


def gcloud_path() -> str:
    """The Google Cloud CLI, whole: its gcloud is a script that runs the rest of the SDK."""
    if not os.path.exists(f"{TOOLS}/google-cloud-sdk/bin/gcloud"):
        os.makedirs(TOOLS, exist_ok=True)
        with tarfile.open(fileobj=io.BytesIO(_fetch("gcloud"))) as tar:
            tar.extractall(TOOLS, filter="data")
    return f"{TOOLS}/google-cloud-sdk/bin/gcloud"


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
    return lambda src, dst: _wait(_on(next(iter(alive_nodes())), run, src, dst))


def _wait(refs: Any) -> Any:
    """What tasks that run a tool return. Its own limit comes first, unless a node hangs."""
    return ray.get(refs, timeout=TIMEOUT and TIMEOUT + 2 * GRACE)


def disposable() -> list[str]:
    """The nodes a script may break: not the one it runs on, nor the one that tools start on."""
    here = ray.get_runtime_context().get_node_id()
    return [node for node in list(alive_nodes())[1:] if node != here]


def install(methods: Iterable[str]) -> None:
    """Put the tools the methods need on every node, so no timing includes a download."""
    for needed in {NEEDS[m] for m in methods if m in NEEDS}:
        ray.get([_on(node, needed) for node in alive_nodes()])


def stop_tools() -> None:
    """End what a tool that ran out of time, or its node, left running anywhere: it would write
    into the next method's copy."""
    ray.get([_on(node, subprocess.run, ["pkill", "-9", "-f", f"{TOOLS}/"])
             for node in alive_nodes()], timeout=120)


def machine() -> dict[str, Any]:
    """The size of the node this runs on and, on AWS, its type and region."""
    out: dict[str, Any] = {
        "cpus": os.cpu_count(), "system": platform.platform(),
        "memory": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")}

    def ask(path: str, method: str, **headers: str) -> str:
        request = urllib.request.Request(f"http://169.254.169.254/latest/{path}", method=method,
                                         headers={f"X-aws-ec2-metadata-{k.replace('_', '-')}": v
                                                  for k, v in headers.items()})
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.read().decode()

    with contextlib.suppress(OSError):  # not on AWS
        token = ask("api/token", "PUT", token_ttl_seconds="60")
        for name in ("instance-type", "placement/region"):
            out[name] = ask(f"meta-data/{name}", "GET", token=token)
    return out


def machines() -> list[dict[str, Any]]:
    return ray.get([_on(node, machine) for node in alive_nodes()], timeout=120)


def run_command(cmd: list[str], env: dict[str, str] | None = None, cwd: str | None = None) -> int:
    """Run a command to its end or TIMEOUT, and the processes it started with it; what landed by
    then is still counted."""
    process = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, env=env, cwd=cwd,
                               start_new_session=True)
    try:
        return process.wait(TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGTERM)  # rayferry writes its summary, then
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(GRACE)
        return TIMED_OUT
    finally:
        with contextlib.suppress(ProcessLookupError, PermissionError):  # none is left
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def in_own_process(method: str) -> Callable[[str, str], dict[str, Any]]:
    """One of PIPELINES, run as a user's script would be."""
    return lambda src, dst: {"exit": run_command(
        [sys.executable, os.path.abspath(__file__), method, src, dst])}


def _regions(src_flag: str, dst_flag: str) -> list[str]:
    return [*([src_flag, SRC_REGION] if SRC_REGION else []),
            *([dst_flag, DST_REGION] if DST_REGION else [])]


def run_s5cmd(src: str, dst: str, command: str = "cp") -> dict[str, Any]:
    return {"exit": run_command([tool("s5cmd"), "--numworkers", "256", command,
                                 *_regions("--source-region", "--destination-region"),
                                 src.rstrip("/") + "/*", dst.rstrip("/") + "/"])}


def run_s5cmd_sync(src: str, dst: str) -> dict[str, Any]:
    return run_s5cmd(src, dst, "sync")


def _s5cmd_commands(lines: list[str]) -> int:
    path = f"/tmp/s5cmd-{uuid.uuid4().hex}.txt"
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return run_command([tool("s5cmd"), "--numworkers", "256", "run", path])


def run_s5cmd_nodes(src: str, dst: str) -> dict[str, Any]:
    """Split the files across nodes by bytes (largest first, to the least loaded), once."""
    nodes = list(alive_nodes())
    loads = [(0, i) for i in range(len(nodes))]
    shards: list[list[str]] = [[] for _ in nodes]
    for rel, size in sorted(listing(src).items(), key=lambda f: -f[1]):
        load, i = heapq.heappop(loads)
        shards[i].append(f'cp "{src.rstrip("/")}/{rel}" "{dst.rstrip("/")}/{rel}"')
        heapq.heappush(loads, (load + size, i))
    codes = _wait([_on(node, _s5cmd_commands, lines)
                   for node, lines in zip(nodes, shards, strict=True) if lines])
    return {"exit": max(codes, key=abs, default=0)}  # one killed by a signal has a negative code


def run_awscli(src: str, dst: str, env: dict[str, str] | None = None,
               command: tuple[str, ...] = ("cp", "--recursive")) -> dict[str, Any]:
    return {"exit": run_command([aws_path(), "s3", *command, "--only-show-errors",
                                 *_regions("--source-region", "--region"), src, dst], env)}


def run_awscli_sync(src: str, dst: str) -> dict[str, Any]:
    return run_awscli(src, dst, command=("sync",))


def run_awscli_tuned(src: str, dst: str) -> dict[str, Any]:
    config = f"{TOOLS}/awscli.ini"
    with open(config, "w") as f:
        f.write("[default]\ns3 =\n  max_concurrent_requests = 64\n  max_queue_size = 10000\n"
                "  preferred_transfer_client = crt\n  target_bandwidth = 12.5Gb/s\n")
    return run_awscli(src, dst, {**os.environ, "AWS_CONFIG_FILE": config})


def _rclone_target(uri: str, region: str | None = None) -> str:
    """An on-the-fly remote. With a region, each side has its own, so rclone streams the bytes
    between them: it copies inside S3 only within one remote. A public bucket is read with no
    credentials, written as anonymous@bucket, as pyarrow takes it."""
    if uri.startswith("s3://anonymous@"):
        return (f":s3,provider=AWS,env_auth=false,region={region or 'us-west-2'}:"
                + uri.removeprefix("s3://anonymous@"))
    if uri.startswith("gs://anonymous@"):
        return ":gcs,anonymous=true:" + uri.removeprefix("gs://anonymous@")
    if uri.startswith("s3://") and region:
        return f":s3,region={region}:" + uri.removeprefix("s3://")
    for scheme, remote in (("s3://", ":s3:"), ("gs://", ":gcs:")):
        if uri.startswith(scheme):
            return remote + uri.removeprefix(scheme)
    return uri


def run_rclone(src: str, dst: str, *flags: str) -> dict[str, Any]:
    env = {**os.environ, "RCLONE_S3_PROVIDER": "AWS", "RCLONE_S3_ENV_AUTH": "true",
           "RCLONE_S3_REGION": os.environ.get("AWS_REGION", "us-east-1"),
           # The machine's own credentials, and buckets that have no per-object ACLs.
           "RCLONE_GCS_ENV_AUTH": "true", "RCLONE_GCS_BUCKET_POLICY_ONLY": "true"}
    return {"exit": run_command([tool("rclone"), "copy", _rclone_target(src, SRC_REGION),
                                 _rclone_target(dst, DST_REGION), *flags], env)}


def run_s3sync(src: str, dst: str) -> dict[str, Any]:
    inside = ["--server-side-copy"] if src.startswith("s3://") and dst.startswith("s3://") else []
    return {"exit": run_command([tool("s3sync"), *inside,
                                 *_regions("--source-region", "--target-region"),
                                 "--worker-size", "256", "--max-parallel-uploads", "32",
                                 src.rstrip("/") + "/", dst.rstrip("/") + "/"])}


def run_gcloud(src: str, dst: str) -> dict[str, Any]:
    """gcloud storage at its defaults, which pick processes and threads from the machine."""
    return {"exit": run_command([gcloud_path(), "storage", "cp", "--recursive",
                                 "--verbosity=error", src.rstrip("/") + "/*",
                                 dst.rstrip("/") + "/"],
                                {**os.environ, "CLOUDSDK_CORE_DISABLE_PROMPTS": "1"})}


def run_s3p(src: str, dst: str) -> dict[str, Any]:
    (sbucket, _, sroot), (dbucket, _, droot) = (
        u.removeprefix("s3://").rstrip("/").partition("/") for u in (src, dst))
    return {"exit": run_command([s3p_path(), "cp", "--bucket", sbucket, "--prefix", f"{sroot}/",
                                 "--to-bucket", dbucket, "--to-prefix", f"{droot}/",
                                 "--large-copy-threshold", str(5 << 30)], _s3p_env())}


def run_juicefs(src: str, dst: str, workers: list[str] | None = None,
                flags: Iterable[str] = JUICEFS) -> dict[str, Any]:
    """juicefs sync; with workers, the addresses of the other nodes it should start on."""
    env, cluster = dict(os.environ), []
    if workers:
        env["PATH"] = f"{_remote_shell()}:{env.get('PATH', '')}"
        cluster = ["--worker", ",".join(workers)]
    return {"exit": run_command([tool("juicefs"), "sync", *flags, *cluster,
                                 _juicefs_target(src, SRC_REGION),
                                 _juicefs_target(dst, DST_REGION)], env)}


def _juicefs_target(uri: str, region: str | None) -> str:
    """JuiceFS takes a bucket's region in its address, and no account for a public bucket."""
    uri = uri.rstrip("/").replace("://anonymous@", "://") + "/"
    if uri.startswith("s3://") and region:
        bucket, _, rest = uri.removeprefix("s3://").partition("/")
        return f"s3://{bucket}.s3.{region}.amazonaws.com/{rest}"
    return uri


def run_juicefs_nodes(src: str, dst: str, flags: Iterable[str] = JUICEFS) -> dict[str, Any]:
    first, *others = alive_nodes().values()
    return _wait(_on(first.id, run_juicefs, src, dst, [n.ip for n in others], flags))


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


def run_msc_nodes(src: str, dst: str) -> dict[str, Any]:
    if not (msc := shutil.which("msc")):
        raise RuntimeError("msc is not installed: see the top of baselines.py")
    return {"exit": run_command([msc, "sync", src, "--target-url", dst, "--ray-cluster", "auto"])}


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


def stored_bytes(paths: str | list[str], **kw: Any) -> Any:
    """read_binary_files' datasource, reading the bytes as stored. Ray takes compression=None
    to mean "infer it from the name", so read_binary_files gunzips anything named *.gz (and
    fails on a .gz that is not gzip): it cannot copy such files byte for byte."""
    from ray.data._internal.datasource.binary_datasource import BinaryDatasource

    class StoredBytes(BinaryDatasource):
        def resolve_compression(self, path: str, open_args: dict[str, Any]) -> str | None:
            return None

    return StoredBytes(paths, **kw)


def run_raydata(src: str, dst: str, num_cpus: float | None = None,
                shuffle: Literal["files"] | None = None) -> None:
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

    source = stored_bytes(root, include_paths=True, filesystem=sfs, shuffle=shuffle)
    ds = ray.data.read_datasource(source, num_cpus=num_cpus,
                                  ray_remote_args={"retry_exceptions": True})
    ds.map_batches(write, batch_format="pyarrow", num_cpus=num_cpus,
                   retry_exceptions=True).materialize()


def run_raydata_copy(src: str, dst: str) -> None:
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

    files = [{"rel": rel, "size": size} for rel, size in listing(src).items()]
    random.Random(0).shuffle(files)  # in listing order the largest files share one task
    # About three files a block, so the tasks, not the blocks, limit concurrency.
    ds = ray.data.from_items(files, override_num_blocks=max(1, min(len(files) // 3, 20_000)))
    ds.map(copy, num_cpus=0.1, retry_exceptions=True).materialize()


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


def run_naive(src: str, dst: str) -> None:
    refs = [_naive_copy.remote(src, dst, rel) for rel in listing(src)]
    for i in range(0, len(refs), 10_000):  # a file that fails after its retries is missing
        ray.wait(refs[i:i + 10_000], num_returns=len(refs[i:i + 10_000]))


PIPELINES: dict[str, Callable[[str, str], None]] = {
    "raydata": run_raydata, "naive": run_naive, "raydata-copy": run_raydata_copy,
    "raydata-io": lambda src, dst: run_raydata(src, dst, num_cpus=0.25, shuffle="files"),
}
RUNNERS: dict[str, Callable[[str, str], dict[str, Any]]] = {
    "s5cmd": on_worker(run_s5cmd), "s5cmd-nodes": run_s5cmd_nodes,
    "s5cmd-sync": on_worker(run_s5cmd_sync), "awscli-sync": on_worker(run_awscli_sync),
    "awscli": on_worker(run_awscli), "awscli-tuned": on_worker(run_awscli_tuned),
    "rclone": on_worker(lambda src, dst: run_rclone(src, dst, *RCLONE)),
    "rclone-default": on_worker(run_rclone),
    "rclone-stream": on_worker(lambda src, dst: run_rclone(src, dst, *RCLONE, "--disable", "copy")),
    "s3sync": on_worker(run_s3sync), "s3p": on_worker(run_s3p), "gcloud": on_worker(run_gcloud),
    "juicefs": on_worker(run_juicefs), "juicefs-nodes": run_juicefs_nodes,
    "juicefs-nodes-32": lambda src, dst: run_juicefs_nodes(
        src, dst, ("--threads", "32", *JUICEFS[2:])),
    "juicefs-nodes-default": lambda src, dst: run_juicefs_nodes(src, dst, ()),
    "msc-nodes": on_worker(run_msc_nodes),
    **{method: in_own_process(method) for method in PIPELINES},
}
_programs = {name: (lambda name=name: tool(name)) for name in RELEASES}
NEEDS: dict[str, Callable[[], str]] = {
    "awscli": aws_path, "awscli-tuned": aws_path, "awscli-sync": aws_path, "s3p": s3p_path,
    "gcloud": gcloud_path,
    **{m: _programs[m.split("-")[0]] for m in (
        "s5cmd", "s5cmd-nodes", "s5cmd-sync", "rclone", "rclone-default", "rclone-stream", "s3sync",
        "juicefs", "juicefs-nodes", "juicefs-nodes-32", "juicefs-nodes-default")},
}

if __name__ == "__main__":  # for in_own_process
    ray.init(address="auto")
    PIPELINES[sys.argv[1]](sys.argv[2], sys.argv[3])
