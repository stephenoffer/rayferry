"""rayferry map: a function of the user's on every file, or an AWS Lambda function on every object,
on Lambda or with its handler run here.

A map's function takes a file's bytes and its FileMeta. What it returns decides the rest: bytes
are written to the destination as the file's output; None writes nothing; anything else is kept,
as text, in results.parquet. It raises TryAgain to have the file tried again later, and anything
else to fail the file, with its message.
"""

from __future__ import annotations

import importlib
import json
import math
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from rayferry.backends.base import classify_os, http_class
from rayferry.meta import Classified, Kind, MapJob, Scope, TryAgain

COMPRESSED = (".gz", ".bz2", ".xz", ".zst", ".lz4", ".br", ".snappy")  # taken off with the type
LINED = (".csv", ".tsv", ".jsonl", ".ndjson", ".json")  # convert splits these at line ends
HEADED = (".csv", ".tsv")  # and gives each part after the first the file's first line


def out_name(rel: str, suffix: str, swap: str = "") -> str:
    """A file's output name: rel with suffix added. swap "ext": in place of its extension and
    any compression extension after it (a.csv.gz -> a.parquet); "codec": in place of its
    compression extension alone (a.csv.gz -> a.csv.zst)."""
    if swap:
        head, slash, name = rel.rpartition("/")
        for ext in COMPRESSED:
            if name.endswith(ext) and len(name) > len(ext):
                name = name[:-len(ext)]
                break
        if swap == "ext":
            stem, dot, _ = name.rpartition(".")
            name = stem if dot and stem else name
        rel = f"{head}{slash}{name}"
    return rel + suffix


def kind_of(rel: str) -> tuple[str, str]:
    """A file name's format and compression extensions, lowercase: a.CSV.gz -> (".csv", ".gz")."""
    name, codec = rel.rpartition("/")[2].lower(), ""
    for ext in COMPRESSED:
        if name.endswith(ext) and len(name) > len(ext):
            name, codec = name[:-len(ext)], ext
            break
    stem, dot, ext = name.rpartition(".")
    return (f".{ext}" if dot and stem else ""), codec


def parts(rel: str, size: int, split: int) -> int:
    """How many parts a line file over split bytes is converted in; 0 for one whole."""
    if not split or size <= split or kind_of(rel) not in [(ext, "") for ext in LINED]:
        return 0
    return math.ceil(size / split)


def outputs(rel: str, size: int, suffix: str, swap: str, split: int = 0) -> list[str]:
    """Every output a file makes: one, or name.partNNNNN + suffix for each of its parts."""
    n = parts(rel, size, split)
    return [out_name(rel, f".part{i:05d}{suffix}", swap) for i in range(n)] if n else [
        out_name(rel, suffix, swap)]


def endpoint(fn: Any) -> str:
    """Where the model keeps what it learns of a function: fn://module.function."""
    name = fn.replace(":", ".") if isinstance(fn, str) else (
        f"{getattr(fn, '__module__', '')}.{getattr(fn, '__qualname__', type(fn).__name__)}")
    return f"fn://{name}"


_loaded: dict[Any, Callable[..., Any]] = {}
_lock = threading.Lock()


def load(fn: Any) -> Callable[..., Any]:
    """The function itself, once a process: "module:function" imported, or a Ray reference to
    a callable fetched."""
    with _lock:
        if fn not in _loaded:
            if isinstance(fn, str):
                module, _, name = fn.partition(":")
                found: Any = importlib.import_module(module)
                for part in name.split("."):
                    found = getattr(found, part)
                _loaded[fn] = found
            else:
                import ray

                _loaded[fn] = ray.get(fn)
        return _loaded[fn]


class Function:
    """A map's Python function, timed by the unit's meter as a store's requests are."""

    def __init__(self, job: MapJob) -> None:
        self.fn, self.kw, self.endpoint = load(job.fn), dict(job.args), job.endpoint

    def __call__(self, data: Any, meta: Any) -> Any:  # a group's: lists of each
        return self.fn(data, meta, **self.kw)

    @staticmethod
    def classify(exc: BaseException) -> Classified:
        """TryAgain asks for it; anything else the function raises is this file's failure."""
        return Classified(Kind.TRANSIENT if isinstance(exc, TryAgain) else Kind.PERMANENT)


def unloadable(fn: str) -> str:
    """Why fn, "module:function", cannot be loaded here, or "". Every node's preflight asks."""
    if ":" not in fn:
        return f"{fn!r} must be module:function"
    try:
        found = load(fn)
    except Exception as exc:
        return f"cannot load {fn}: {type(exc).__name__}: {exc}"[:300]
    return "" if callable(found) else f"{fn} is not a function"


class Lambda:
    """An AWS Lambda function, invoked once an object with the event S3 Batch Operations sends
    (invocationSchemaVersion 2.0, one task), so that functions written for it work unchanged.
    Each task also has s3BucketArn, as version 1.0 has it, and its key URL-encoded, as Batch
    Operations sends keys. A function that gives no result for the task leaves it as the
    response's treatMissingKeysAs says, by default TemporaryFailure."""

    def __init__(self, arn: str) -> None:
        self.arn = arn
        parts = arn.split(":")
        name = parts[6] if len(parts) > 6 and parts[5] == "function" else arn
        self.endpoint = f"lambda://{name}"
        region = parts[3] if len(parts) > 6 else None
        import boto3  # rayferry[s3]
        from botocore.config import Config

        # An invocation may run for 15 minutes; rayferry owns retries, so one attempt each
        # (botocore's max_attempts counts retries: 1 would invoke a function twice).
        self.client = boto3.client("lambda", region_name=region, config=Config(
            read_timeout=910, connect_timeout=10, max_pool_connections=128,  # a unit's threads
            retries={"total_max_attempts": 1, "mode": "standard"}))

    def invoke(self, bucket: str, key: str, args: dict[str, str], job: str) -> tuple[str, str]:
        """(resultCode, resultString) for one object."""
        event = batch_event(bucket, key, args, job)
        resp = self.client.invoke(FunctionName=self.arn, Payload=json.dumps(event).encode())
        body = resp["Payload"].read()
        if resp.get("FunctionError"):
            raise FunctionFailed(_error(body))
        return task_result(json.loads(body or b"null"), event)

    def classify(self, exc: BaseException) -> Classified:
        if isinstance(exc, FunctionFailed):
            return Classified(Kind.PERMANENT)
        response = getattr(exc, "response", None)  # botocore's ClientError
        if isinstance(response, dict):
            code = str(response.get("Error", {}).get("Code", ""))
            if code in ("TooManyRequestsException", "ThrottlingException"):
                return Classified(Kind.THROTTLED, Scope.ENDPOINT)
            if code in ("ResourceNotFoundException", "AccessDeniedException"):
                return Classified(Kind.PERMANENT, Scope.RUN)
            status = int(response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
            return http_class(status) if status else Classified(Kind.TRANSIENT)
        return classify_os(exc)


def batch_event(bucket: str, key: str, args: dict[str, str], job: str) -> dict[str, Any]:
    """The event S3 Batch Operations sends for one object: schema 2.0, one task, the key
    URL-encoded. The task also has s3BucketArn, as schema 1.0 has it."""
    task = {"taskId": uuid.uuid4().hex, "s3Bucket": bucket,
            "s3BucketArn": f"arn:aws:s3:::{bucket}", "s3Key": quote(key, safe="/"),
            "s3VersionId": None}
    return {"invocationSchemaVersion": "2.0", "invocationId": uuid.uuid4().hex,
            "job": {"id": job, "userArguments": args}, "tasks": [task]}


def task_result(out: Any, event: dict[str, Any]) -> tuple[str, str]:
    """(resultCode, resultString) a function's response gives the event's task: with no result
    for it, what the response's treatMissingKeysAs says, by default TemporaryFailure."""
    out = out if isinstance(out, dict) else {}
    task = event["tasks"][0]["taskId"]
    result = next((r for r in out.get("results") or () if isinstance(r, dict) and (
        r.get("taskId") == task)), None)
    if result is None:
        return str(out.get("treatMissingKeysAs") or "TemporaryFailure"), "no result"
    return str(result.get("resultCode")), str(result.get("resultString") or "")


class Handler:
    """A Lambda function's handler, run here in the unit's thread rather than on Lambda: given
    the event Lambda would give it, and a context with Lambda's fields but memory_limit_in_mb.
    It reads and writes with this node's credentials and environment. Like a map's --fn, it
    runs many at once in a process and on a node: what it keeps between calls must be safe for
    threads (boto3's clients are), and files it writes under /tmp need names of their own."""

    def __init__(self, job: MapJob) -> None:
        self.fn, self.endpoint = load(job.fn), job.endpoint

    def invoke(self, bucket: str, key: str, args: dict[str, str], job: str) -> tuple[str, str]:
        """(resultCode, resultString) for one object."""
        event = batch_event(bucket, key, args, job)
        context = Context(self.endpoint.removeprefix("fn://"), event["invocationId"])
        return task_result(self.fn(event, context), event)

    @staticmethod
    def classify(exc: BaseException) -> Classified:
        """TryAgain, or a store's throttle the handler met (HTTP 429 or 503, as S3's SlowDown
        is), is tried again; anything else it raises fails the object, as on Lambda."""
        if isinstance(exc, TryAgain):
            return Classified(Kind.TRANSIENT)
        response = getattr(exc, "response", None)  # botocore's ClientError
        if isinstance(response, dict):
            status = int(response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
            if status in (429, 503):
                return http_class(status)
        return Classified(Kind.PERMANENT)


class Context:
    """What Lambda gives a handler as its context, as far as it means anything off Lambda. Its
    15 minutes, the most a Lambda function runs, count from the call: nothing stops it then."""

    function_version = "$LATEST"
    invoked_function_arn = log_group_name = log_stream_name = ""
    identity = client_context = None

    def __init__(self, function_name: str, request_id: str) -> None:
        self.function_name, self.aws_request_id = function_name, request_id
        self.deadline = time.monotonic() + 900

    def get_remaining_time_in_millis(self) -> int:
        return max(0, int((self.deadline - time.monotonic()) * 1000))


class FunctionFailed(Exception):
    """The Lambda function raised: its error message."""


def _error(body: bytes) -> str:
    try:
        err = json.loads(body)
        return f"{err.get('errorType', 'Error')}: {err.get('errorMessage', '')}"[:1000]
    except (ValueError, AttributeError):
        return body[:1000].decode(errors="replace")


_lambdas: dict[str, Lambda] = {}


def lambda_for(arn: str) -> Lambda:
    """One client a function a process: boto3 clients are shared by threads."""
    with _lock:
        if arn not in _lambdas:
            _lambdas[arn] = Lambda(arn)
        return _lambdas[arn]
