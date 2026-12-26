"""rayferry map: output names, the Lambda event, a Lambda handler run here, the worker's handling
of what a function returns, the plan, the scan's pairing with outputs, and the costs the model
learns."""

import io
import json
import math
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast
from urllib.parse import unquote_plus

import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

import rayferry
from rayferry import cli, maps, worker
from rayferry.backends.base import GiB, MiB
from rayferry.backends.posixfs import Posix
from rayferry.ledger import Ledger
from rayferry.meta import (
    FileMeta,
    Kind,
    MapJob,
    Op,
    OpKind,
    OpResult,
    Outcome,
    Scope,
    Spec,
    TryAgain,
)
from rayferry.model import MAP_HELD, Model
from rayferry.packer import MAP_RANGE, Route, candidate, cost_of, footprint, held_by, op_cost
from rayferry.plan import TOO_BIG, Plan
from rayferry.scan import ScanConfig, _beside, _Collector, needs_copy
from rayferry.state import State
from rayferry.worker import Ctx, Meter, Pace, TokenBucket
from tests.unit.test_pack import S3 as S3_CAPS

ARN = "arn:aws:lambda:us-east-1:123456789012:function:tag-it"
WRITES = MapJob("tests.unit.test_map:shout", "fn://tests.unit.test_map.shout", (("end", "!"),),
                ".up", writes=True)


def shout(data: bytes, meta: FileMeta, end: str = "") -> Any:
    """Each of what a map's function may do, by the file's name."""
    if meta.rel.startswith("none"):
        return None
    if meta.rel.startswith("count"):
        return len(data)
    if meta.rel.startswith("later"):
        raise TryAgain("the service is busy")
    if meta.rel.startswith("bad"):
        raise ValueError("not a table")
    return data.upper() + end.encode()


HANDLER = MapJob("tests.unit.test_map:handler", "fn://tests.unit.test_map.handler",
                 (("tag", "x"),), run="r1", handler=True)
SEEN: list[tuple[dict[str, Any], Any]] = []
THROTTLED = {"p/slow"}


def handler(event: dict[str, Any], context: Any) -> Any:
    """A handler written for S3 Batch Operations, as AWS's examples are: what it answers, by the
    object's name."""
    SEEN.append((event, context))
    task = event["tasks"][0]
    key = unquote_plus(task["s3Key"])
    name = key.rpartition("/")[2]
    if name == "raise":
        raise ValueError("not a jpeg")
    if name == "later":
        raise TryAgain("the service is busy")
    if key in THROTTLED:  # once: S3 answered SlowDown to the handler's own request
        THROTTLED.discard(key)
        raise ClientError({"Error": {"Code": "SlowDown"},
                           "ResponseMetadata": {"HTTPStatusCode": 503}}, "GetObject")
    if name == "none":
        return None
    code = {"temp": "TemporaryFailure", "perm": "PermanentFailure"}.get(name, "Succeeded")
    return {"invocationSchemaVersion": "2.0", "treatMissingKeysAs": "PermanentFailure",
            "invocationId": event["invocationId"], "results": [{
                "taskId": task["taskId"], "resultCode": code,
                "resultString": f"{key} {event['job']['userArguments']['tag']}"}]}


@pytest.fixture(autouse=True)
def keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


@pytest.mark.parametrize(("rel", "suffix", "swap", "out"), [
    ("d/b.csv", ".parquet", "ext", "d/b.parquet"),
    ("d/b.csv.gz", ".parquet", "ext", "d/b.parquet"),  # and the compression with it
    ("d/b", ".parquet", "ext", "d/b.parquet"),
    ("d/.hidden", ".x", "ext", "d/.hidden.x"),
    ("x.gz", ".txt", "ext", "x.txt"),
    ("a.b/c", ".p", "ext", "a.b/c.p"),  # a dot in a folder's name is not an extension
    ("d/b.csv", ".out", "", "d/b.csv.out"),
    ("d/b.csv.gz", ".zst", "codec", "d/b.csv.zst"),  # the compression alone
    ("d/b.csv", ".gz", "codec", "d/b.csv.gz"),
    ("d/b.csv.gz", "", "codec", "d/b.csv"),
])
def test_output_names(rel: str, suffix: str, swap: str, out: str) -> None:
    assert maps.out_name(rel, suffix, swap) == out


class FakeLambda:
    """boto3's Lambda client, as far as invoke goes: what it was sent, and its replies."""

    def __init__(self, reply: Any, error: str = "") -> None:
        self.reply, self.error, self.sent = reply, error, []

    def invoke(self, FunctionName: str, Payload: bytes) -> dict[str, Any]:
        event = json.loads(Payload)
        self.sent.append((FunctionName, event))
        out = {"Payload": io.BytesIO(json.dumps(self.reply(event)).encode())}
        return {**out, "FunctionError": self.error} if self.error else out


def task_result(code: str, text: str = "") -> Any:
    return lambda event: {
        "invocationSchemaVersion": "2.0", "treatMissingKeysAs": "PermanentFailure",
        "invocationId": event["invocationId"], "results": [{
            "taskId": event["tasks"][0]["taskId"], "resultCode": code, "resultString": text}]}


def test_a_lambda_function_gets_the_event_batch_operations_sends() -> None:
    """Schema 2.0 with one task, its key URL-encoded as Batch Operations sends keys: decoded
    with unquote_plus, as AWS's own examples do, a '+' must have come as %2B."""
    fn = maps.Lambda(ARN)
    fn.client = cast(Any, FakeLambda(task_result("Succeeded", "tagged")))
    assert fn.endpoint == "lambda://tag-it"
    assert fn.invoke("b", "p/a b+c.txt", {"tag": "x"}, "run1") == ("Succeeded", "tagged")
    name, event = cast(FakeLambda, fn.client).sent[0]
    assert name == ARN and event["invocationSchemaVersion"] == "2.0"
    assert event["job"] == {"id": "run1", "userArguments": {"tag": "x"}}
    [task] = event["tasks"]
    assert task["s3Bucket"] == "b" and task["s3BucketArn"] == "arn:aws:s3:::b"
    assert task["s3Key"] == "p/a%20b%2Bc.txt" and task["s3VersionId"] is None
    from urllib.parse import unquote_plus

    assert unquote_plus(task["s3Key"]) == "p/a b+c.txt"


def test_a_result_missing_is_what_the_function_said_or_a_temporary_failure() -> None:
    fn = maps.Lambda(ARN)
    fn.client = cast(Any, FakeLambda(lambda event: {"results": []}))
    assert fn.invoke("b", "k", {}, "r") == ("TemporaryFailure", "no result")
    fn.client = cast(Any, FakeLambda(lambda event: {"treatMissingKeysAs": "PermanentFailure"}))
    assert fn.invoke("b", "k", {}, "r")[0] == "PermanentFailure"
    fn.client = cast(Any, FakeLambda(lambda event: {"errorType": "KeyError", "errorMessage": "x"},
                                     error="Unhandled"))
    with pytest.raises(maps.FunctionFailed, match="KeyError: x"):
        fn.invoke("b", "k", {}, "r")


def test_a_handler_is_run_here_with_the_event_lambda_would_give_it() -> None:
    SEEN.clear()
    fn = maps.Handler(HANDLER)
    assert fn.endpoint == "fn://tests.unit.test_map.handler"
    assert fn.invoke("b", "p/a b+c.jpg", {"tag": "x"}, "r1") == ("Succeeded", "p/a b+c.jpg x")
    [(event, context)] = SEEN
    assert event["invocationSchemaVersion"] == "2.0"
    assert event["job"] == {"id": "r1", "userArguments": {"tag": "x"}}
    [task] = event["tasks"]
    assert task["s3Bucket"] == "b" and task["s3Key"] == "p/a%20b%2Bc.jpg"
    assert context.aws_request_id == event["invocationId"]
    assert context.function_name == "tests.unit.test_map.handler"
    assert 890_000 < context.get_remaining_time_in_millis() <= 900_000
    assert fn.invoke("b", "p/none", {}, "r1") == ("TemporaryFailure", "no result")


def test_a_handler_is_run_for_each_object(monkeypatch: pytest.MonkeyPatch) -> None:
    """As a Lambda function's answers are taken; and, run here, a throttle the handler meets is
    waited out in the unit, and TryAgain hands the object back for later at once, as a map's
    function does, not tried again in the unit."""
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    THROTTLED.add("p/slow")
    SEEN.clear()
    results, written, meter = run(HANDLER, ["ok", "temp", "perm", "raise", "later", "slow"])
    assert [r.outcome for r in results] == [Outcome.DONE, Outcome.RETRY, Outcome.FAILED,
                                            Outcome.FAILED, Outcome.RETRY, Outcome.DONE]
    assert dict(results[0].attrs) == {"result": "p/ok x"}
    assert "PermanentFailure" in results[2].detail and "not a jpeg" in results[3].detail
    assert "busy" in results[4].detail and not written
    assert [e["tasks"][0]["s3Key"] for e, _ in SEEN].count("p/later") == 1
    assert ("fn://tests.unit.test_map.handler", "w") in meter.throttled


class LambdaService(BaseHTTPRequestHandler):
    """Lambda's Invoke API, as boto3 speaks it: a function that answers by the object's key.
    `keys` are those it was invoked for."""

    keys: ClassVar[list[str]] = []

    def do_POST(self) -> None:
        assert self.path.startswith("/2015-03-31/functions/") and self.path.endswith(
            "/invocations")
        event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        key = event["tasks"][0]["s3Key"]
        self.keys.append(key)
        status, headers, body = 200, {}, task_result("Succeeded", f"saw {key}")(event)
        if key == "p/boom":
            headers = {"X-Amz-Function-Error": "Unhandled"}
            body = {"errorType": "ValueError", "errorMessage": "boom"}
        elif key == "p/busy":
            status, headers = 429, {"x-amzn-ErrorType": "TooManyRequestsException"}
            body = {"Type": "User", "message": "Rate exceeded"}
        out = json.dumps(body).encode()
        self.send_response(status)
        for name, value in {**headers, "Content-Length": str(len(out))}.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, format: str, *args: Any) -> None:
        pass


def test_lambda_is_invoked_over_its_own_api(monkeypatch: pytest.MonkeyPatch) -> None:
    """boto3 itself, against a stand-in for the service: what it sends, and how its function
    errors and throttles come back. Each is invoked once: rayferry owns retries, and botocore's
    max_attempts of 1 had invoked a throttled function a second time."""
    LambdaService.keys = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), LambdaService)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        monkeypatch.setenv("AWS_ENDPOINT_URL_LAMBDA", f"http://127.0.0.1:{server.server_port}")
        fn = maps.Lambda(ARN)
        assert fn.invoke("b", "p/a b", {}, "r") == ("Succeeded", "saw p/a%20b")
        with pytest.raises(maps.FunctionFailed, match="ValueError: boom"):
            fn.invoke("b", "p/boom", {}, "r")
        with pytest.raises(ClientError) as busy:
            fn.invoke("b", "p/busy", {}, "r")
        assert fn.classify(busy.value).kind is Kind.THROTTLED
        assert LambdaService.keys == ["p/a%20b", "p/boom", "p/busy"]  # quoted, as sent
    finally:
        server.shutdown()


@pytest.mark.parametrize(("code", "status", "kind", "scope"), [
    ("TooManyRequestsException", 429, Kind.THROTTLED, Scope.ENDPOINT),
    ("ResourceNotFoundException", 404, Kind.PERMANENT, Scope.RUN),
    ("AccessDeniedException", 403, Kind.PERMANENT, Scope.RUN),
    ("ServiceException", 500, Kind.TRANSIENT, Scope.OP),
])
def test_what_lambda_answers_is_classified(code: str, status: int, kind: Kind,
                                            scope: Scope) -> None:
    err = ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
                      "Invoke")
    c = maps.Lambda(ARN).classify(err)
    assert (c.kind, c.scope) == (kind, scope)
    assert maps.Lambda(ARN).classify(maps.FunctionFailed("x")).kind is Kind.PERMANENT


def run(job: MapJob, names: list[str], data: bytes = b"abc", invoke: Any = None,
        ) -> tuple[list[OpResult], dict[str, bytes], Meter]:
    """Each name as a file of a unit of the job, through the worker as a unit runs ops."""
    written: dict[str, bytes] = {}
    src = SimpleNamespace(endpoint="s3://s", bucket="b", key=lambda rel: f"p/{rel}",
                          read=lambda rel, *_: (data, {}), classify=maps.Function.classify)
    dst = SimpleNamespace(endpoint="s3://d", classify=maps.Function.classify,
                          write=lambda rel, out, *_: written.__setitem__(rel, out))
    unit = SimpleNamespace(verify=False, no_clobber=False, threads=2, map=job,
                           src=Spec("s3://b/p"))
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    ops = [Op(OpKind.MAP, FileMeta(name, len(data), version="v")) for name in names]
    results = worker._results(ops, x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 2), threading.Event()))
    return results, written, x.meter


def test_a_unit_says_once_when_its_function_has_run_on_all_its_files() -> None:
    """What is left of it is writing, which holds no core: its node may run a unit more
    meanwhile. A file the function failed on counts, as its op is over."""
    events: list[str] = []
    src = SimpleNamespace(endpoint="s3://s", bucket="b", key=lambda rel: f"p/{rel}",
                          read=lambda rel, *_: (b"abc", {}), classify=maps.Function.classify)
    dst = SimpleNamespace(endpoint="s3://d", classify=maps.Function.classify,
                          write=lambda rel, out, *_: events.append(rel))
    ops = [Op(OpKind.MAP, FileMeta(name, 3, version="v")) for name in ("a", "bad", "b")]
    unit = SimpleNamespace(verify=False, no_clobber=False, threads=1, map=WRITES,
                           src=Spec("s3://b/p"), ops=ops)
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf),
            tell_ran=lambda: events.append("ran"))
    results = worker._results(ops, x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 1), threading.Event()))
    assert [r.outcome for r in results] == [Outcome.DONE, Outcome.FAILED, Outcome.DONE]
    assert events == ["a.up", "ran", "b.up"]


@pytest.mark.parametrize(("job", "tells"), [
    (WRITES, True),
    (replace(WRITES, writes=False), False),  # its results alone: done once the function is
    (replace(WRITES, gather="pack"), False),  # an output made as its files are read
    (replace(WRITES, unpacks=True), False),
    (replace(WRITES, fn=ARN), False),  # Lambda runs it
    (None, False),
])
def test_which_units_say_when_their_function_has_run(job: MapJob | None, tells: bool) -> None:
    assert worker.tells_ran(job) is tells


def test_what_a_function_returns_decides_what_is_done() -> None:
    results, written, meter = run(WRITES, ["a.txt", "none", "count", "later", "bad"])
    assert [r.outcome for r in results] == [Outcome.DONE, Outcome.DONE, Outcome.DONE,
                                            Outcome.RETRY, Outcome.FAILED]
    assert written == {"a.txt.up": b"ABC!"}
    assert dict(results[0].attrs) == {"output": "a.txt.up"} and not results[1].attrs
    assert dict(results[2].attrs) == {"result": "3"}
    assert "busy" in results[3].detail and "ValueError: not a table" in results[4].detail
    # Timed as a store's requests are: the model learns the function's cost per byte.
    assert sum(st.n for (ep, side, _), st in meter.stats.items()
               if (ep, side) == ("fn://tests.unit.test_map.shout", "f")) == 3


@pytest.mark.parametrize("version", ["v", None])
def test_a_larger_file_is_read_in_ranges_side_by_side(version: str | None) -> None:
    """Read whole at a connection's 90 MB/s, a 250 MB file kept its function's core idle 3 s
    of every 16. In ranges the function still gets every byte, in order. A file listed with no
    version is read whole: its size is only a guess until it has been read."""
    data = bytes(range(97)) * (MAP_RANGE * 5 // 2 // 97)  # two ranges and a half
    asked: list[tuple[int, int | None]] = []
    written: dict[str, bytes] = {}

    def read(rel: str, start: int, end: int | None, v: str | None) -> tuple[bytes, dict[str, str]]:
        asked.append((start, end))
        return data[start:end], {}

    src = SimpleNamespace(endpoint="s3://s", read=read, classify=maps.Function.classify)
    dst = SimpleNamespace(endpoint="s3://d", classify=maps.Function.classify,
                          write=lambda rel, out, *_: written.__setitem__(rel, out))
    unit = SimpleNamespace(verify=False, no_clobber=False, threads=1, map=WRITES,
                           src=Spec("s3://b/p"))
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, dst), Meter(), Pace(math.inf))
    op = Op(OpKind.MAP, FileMeta("a.txt", len(data), version=version))
    results = worker._results([op], x, lambda i, op: worker._run_op(
        i, op, x, TokenBucket(math.inf, 1), threading.Event()))
    assert [r.outcome for r in results] == [Outcome.DONE]
    assert written == {"a.txt.up": data.upper() + b"!"}
    assert sorted(asked) == ([(0, MAP_RANGE), (MAP_RANGE, 2 * MAP_RANGE),
                              (2 * MAP_RANGE, len(data))] if version else [(0, None)])


def test_bytes_with_nowhere_to_go_fail_the_file() -> None:
    results, written, _ = run(MapJob(WRITES.fn, WRITES.endpoint), ["a.txt", "count"])
    assert [r.outcome for r in results] == [Outcome.FAILED, Outcome.DONE] and not written
    assert "no destination" in results[0].detail


def test_a_lambda_function_is_invoked_for_each_object(monkeypatch: pytest.MonkeyPatch) -> None:
    """Succeeded keeps its resultString, TemporaryFailure is tried later, PermanentFailure
    fails; a throttle is waited out in the unit, and slows the run down."""
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    replies = {"p/ok": ("Succeeded", "done"), "p/later": ("TemporaryFailure", "busy"),
               "p/no": ("PermanentFailure", "not a jpeg")}
    throttled = {"p/slow"}

    class Fake:
        endpoint = "lambda://tag-it"
        classify = maps.Lambda.classify

        def invoke(self, bucket: str, key: str, args: dict[str, str], run: str) -> Any:
            assert (bucket, args, run) == ("b", {"tag": "x"}, "r1")
            if key in throttled:
                throttled.discard(key)
                raise ClientError({"Error": {"Code": "TooManyRequestsException"}}, "Invoke")
            return replies.get(key, ("Succeeded", ""))

    monkeypatch.setitem(maps._lambdas, ARN, cast(Any, Fake()))
    job = MapJob(ARN, "lambda://tag-it", (("tag", "x"),), run="r1")
    results, written, meter = run(job, ["ok", "later", "no", "slow"])
    assert [r.outcome for r in results] == [Outcome.DONE, Outcome.RETRY, Outcome.FAILED,
                                            Outcome.DONE]
    assert dict(results[0].attrs) == {"result": "done"} and "not a jpeg" in results[2].detail
    assert ("lambda://tag-it", "w") in meter.throttled and not written


def plan_of(job: MapJob, kind: str, tmp_path: Path) -> Plan:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "s3://o", {})
    route = Route("s3://a", "s3://o", True, True, False, False, False, S3_CAPS, job=kind, map=job)
    return Plan(route, cast(Any, None), state, Ledger(state), move=False, verify=False)


def test_the_plan_keeps_a_row_a_file_and_tries_again_three_times(tmp_path: Path) -> None:
    plan = plan_of(WRITES, "map", tmp_path)
    plan.add([FileMeta("a", 10), FileMeta("b", 10), FileMeta("huge", 2 * GiB)])
    assert plan.ledger.failures.first == [{"rel": "huge", "outcome": "failed", "detail": TOO_BIG}]
    a, b = plan.queues.take(0, 2)
    assert a.kind is OpKind.MAP
    plan.outcome(a, OpResult(0, Outcome.DONE, attrs=(("output", "a.up"),)))
    for _ in range(3):
        plan.outcome(b, OpResult(0, Outcome.RETRY, "busy"))
        assert plan.queues.take(0, 1) == [b]
    plan.outcome(b, OpResult(0, Outcome.RETRY, "busy"))
    assert plan.queues.empty() and plan.ledger.counts["mapped"] == 1
    assert plan.ledger.failures.first[-1] == {"rel": "b", "outcome": "failed", "detail": "busy"}
    rows = pq.read_table(io.BytesIO(plan.results.parquet())).to_pylist()
    assert rows == [{"rel": "a", "size": 10, "mtime": 0.0, "version": None, "output": "a.up",
                     "result": None}]


def test_a_lambda_function_takes_an_object_of_any_size(tmp_path: Path) -> None:
    plan = plan_of(MapJob(ARN, "lambda://tag-it"), "lambda", tmp_path)
    plan.add([FileMeta("huge", 2 * GiB)])
    assert plan.queues.count[3] == 1 and not plan.ledger.failures.first


def test_a_file_is_done_while_its_output_is_newer() -> None:
    cfg = ScanConfig("if-different", 0, outputs=(".parquet", "ext", 0))
    out = FileMeta("a.csv", 3, mtime=200.0)  # the output, under its source's name
    assert not needs_copy(FileMeta("a.csv", 10, mtime=100.0), out, cfg)
    assert needs_copy(FileMeta("a.csv", 10, mtime=300.0), out, cfg)
    assert needs_copy(FileMeta("a.csv", 10, mtime=300.0), None, cfg)
    assert needs_copy(FileMeta("a.csv", 10, mtime=100.0), out, ScanConfig(
        "always", 0, outputs=(".parquet", "ext", 0)))
    assert not needs_copy(FileMeta("a.csv", 10, mtime=300.0), out, ScanConfig(
        "never", 0, outputs=(".parquet", "ext", 0)))


def test_sources_are_paired_with_their_outputs(tmp_path: Path) -> None:
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "a.parquet").write_bytes(b"x")
    (tmp_path / "d" / "z.parquet").write_bytes(b"x")  # of no source of this page
    cfg = ScanConfig("if-different", 0, outputs=(".parquet", "ext", 0))
    page = SimpleNamespace(files=[FileMeta("d/a.csv.gz", 5), FileMeta("d/b.csv", 5)], at="d",
                           part=False)
    for ranged in (False, True):
        found = _beside(Posix(Spec(str(tmp_path))), cast(Any, page),
                        cast(Any, SimpleNamespace(ranged=ranged, lo="d/a")), cfg)
        assert [(f.rel, f.size) for f in found] == [("d/a.csv.gz", 1)]


def test_two_sources_of_one_output_are_left_out() -> None:
    c = _Collector()
    c.decide([FileMeta("a.csv", 5), FileMeta("a.json", 5), FileMeta("b.csv", 5)], [],
             ScanConfig("if-different", 0, outputs=(".parquet", "ext", 0)))
    assert [f.rel for f in c.small] == ["a.csv", "b.csv"]
    assert c.info.special == [("a.json", "output-name-conflict")]


def test_costs_of_a_function_and_of_a_lambda_function() -> None:
    model, size = Model(), 4 * MiB
    route = Route("s3://a", "s3://o", True, True, False, False, False, S3_CAPS, job="map",
                  map=WRITES)
    t, cpu, moved, held, reqs = op_cost(Op(OpKind.MAP, FileMeta("a", size)), route, model)
    assert moved == size and held == size * MAP_HELD
    assert dict(reqs) == {"s3://a|r": 1, "s3://o|w": 1}
    # A larger file's ranges are requests each, read side by side: the time of one, not eight.
    big = Op(OpKind.MAP, FileMeta("a", 8 * MAP_RANGE, version="v"))
    one = model.predict("s3://a", "r", "", MAP_RANGE)[0]
    t8, _, _, _, reqs = op_cost(big, route, model)
    tf = model.predict(WRITES.endpoint, "f", "", 8 * MAP_RANGE)[0]
    tw = model.predict("s3://o", "w", "", int(8 * MAP_RANGE * model.map_ratios(
        WRITES.endpoint, 3)[0]))[0]
    assert dict(reqs)["s3://a|r"] == 8 and t8 == pytest.approx(one + tf + tw)
    assert cpu >= size / 50e6  # the function's own, until it is learned
    remote = Route("s3://a", "lambda://tag-it", True, True, False, False, False, S3_CAPS,
                   job="lambda", map=MapJob(ARN, "lambda://tag-it"))
    t, cpu, moved, held, reqs = op_cost(Op(OpKind.MAP, FileMeta("a", size)), remote, model)
    assert (moved, held, reqs) == (0, 0, (("lambda://tag-it|w", 1),)) and t >= 0.2
    here = replace(remote, dst_ep=HANDLER.endpoint, map=HANDLER)
    t, cpu, moved, held, reqs = op_cost(Op(OpKind.MAP, FileMeta("a", size)), here, model)
    assert (moved, held, reqs) == (0, 0, ((f"{HANDLER.endpoint}|w", 1),))


def test_what_a_function_holds_is_learned_at_once_and_forgotten_slowly() -> None:
    model = Model()
    model.mapped("fn://f", 2, 100, 20, 30.0)  # an image decoded: thirty times its bytes
    assert model.map_ratios("fn://f", 2) == (0.2, 30.0)
    model.mapped("fn://f", 2, 100, 20, 10.0)
    assert model.map_ratios("fn://f", 2) == (0.2, pytest.approx(24.0))
    model.mapped("fn://f", 2, 100, 40, 50.0)
    assert model.map_ratios("fn://f", 2) == (pytest.approx(0.26), 50.0)
    assert model.map_ratios("fn://f", 1) == (1.0, MAP_HELD)  # each queue its own


def test_a_map_asks_of_its_destination_what_its_function_returns() -> None:
    """Charged all it read, a function that returned 30% held its node's units back on a card
    that sent a fifth of its speed."""
    model, route = Model(), Route("s3://a", "s3://o", True, True, False, False, False, S3_CAPS,
                                  job="map", map=WRITES)
    ops = [Op(OpKind.MAP, FileMeta(f"f{i}", 4 * MiB)) for i in range(4)]

    def asks() -> dict[str, float]:
        return candidate(2, cost_of(ops, route, model), 4, route, model).demand

    d = asks()  # until a unit tells, as much as it reads
    assert d["tx"] == pytest.approx(d["rx"]) and d["s3://o|w|bytes"] == pytest.approx(d["rx"])
    model.mapped(WRITES.endpoint, 2, 100, 30, 3.0)
    d = asks()
    assert d["tx"] == pytest.approx(0.3 * d["rx"])
    assert d["s3://o|w|bytes"] == pytest.approx(0.3 * d["s3://a|r|bytes"])
    copy = replace(route, job="copy", map=None)
    d = candidate(2, cost_of([Op(OpKind.FILE, FileMeta("f", 4 * MiB))], copy, model), 1, copy,
                  model).demand
    assert d["tx"] == pytest.approx(d["rx"])


def test_held_by_inverts_the_footprint() -> None:
    for threads, size, held in ((1, MiB, 3.0), (8, 64 * 1024, 40.0), (32, 10 * MiB, 1.5)):
        peak = footprint(threads, int(size * held))
        assert held_by(peak, threads, size) == pytest.approx(held, rel=1e-6)


def test_a_function_that_will_not_load_fails_preflight() -> None:
    assert "module:function" in maps.unloadable("json")
    assert "cannot load" in maps.unloadable("no_such_module_here:f")
    assert "cannot load" in maps.unloadable("json:no_such_function")
    assert "not a function" in maps.unloadable("math:pi")
    assert maps.unloadable("json:dumps") == ""


@pytest.mark.parametrize(("kw", "match"), [
    ({}, "fn, or lambda_function"),
    ({"fn": "a:b", "lambda_function": ARN}, "not both"),
    ({"fn": "nomodule"}, "module:function"),
    ({"fn": 3}, "must be a function"),
    ({"lambda_function": "arn:aws:s3:::b"}, "not the ARN"),
    ({"lambda_function": ARN, "dst": "s3://o"}, "no destination"),
    ({"lambda_function": "nomodule"}, "an ARN, or module:function"),
    ({"lambda_function": 3}, "an ARN, or a handler"),
    ({"lambda_function": "a:b", "dst": "s3://o"}, "no destination"),
    ({"fn": "a:b", "suffix": ".x"}, "give a destination"),
    ({"fn": "a:b", "dst": "s3://o", "replace_extension": True}, "needs a suffix"),
])
def test_map_refuses_what_makes_no_sense(kw: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        rayferry.map("s3://b/p", **kw)
    with pytest.raises(ValueError, match="source must be S3"):
        rayferry.map("gs://b/p", lambda_function=ARN)
    with pytest.raises(ValueError, match="source must be S3"):
        rayferry.map("gs://b/p", lambda_function="a:b")


def test_the_map_command_and_its_summary(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    def map_files(*places: str | None, **kw: Any) -> dict[str, Any]:
        got.update(places=places, **kw)
        return {"status": "complete", "mapped": 2, "bytes": 4e9, "seconds": 3.0,
                "state_dir": "/st", "same": 1, "failed": 1, "special": 0}

    monkeypatch.setattr(cli, "map_files", map_files)
    assert cli._main(["map", "s3://b/in", "s3://b/out", "--fn", "m:f", "--arg", "level=9",
                      "--suffix", ".gz", "-q"], io.StringIO()) == 0
    assert got["places"] == ("s3://b/in", "s3://b/out") and got["fn"] == "m:f"
    assert (got["args"], got["suffix"], got["lambda_function"], got["overwrite"]) == (
        {"level": "9"}, ".gz", None, "if-different")
    assert cli._main(["map", "s3://b/in", "--lambda", ARN, "-q"], io.StringIO()) == 0
    assert got["places"] == ("s3://b/in", None) and got["lambda_function"] == ARN
    with pytest.raises(SystemExit):
        cli._parser().parse_args(["map", "s3://b/in", "--fn", "m:f", "--lambda", ARN])
    s = cast(dict[str, Any], {"mapped": 2, "bytes": 4e9, "seconds": 3.0, "state_dir": "/st",
                              "same": 1, "failed": 1})
    assert cli.describe(s, "map") == ("rayferry: mapped 2 files (4.0 GB read) in 3 s; see "
                                      "/st/results.parquet; 1 done already, 1 failed; "
                                      "failures.parquet says why")


@pytest.mark.parametrize("run", [
    lambda: rayferry.map("/a", "/b", fn="json:dumps", overwrite="if-size-differs"),
    lambda: rayferry.convert("/a", "/b", to="parquet", overwrite="if-size-differs"),
    lambda: rayferry.compact("/a", "/b", overwrite="if-size-differs"),
])
def test_outputs_are_not_compared_by_size(run: Any) -> None:
    """An output's size says nothing of its source's: if-size-differs would have redone outputs
    by time, as if-different does, without a word."""
    with pytest.raises(ValueError, match="not 'if-size-differs'"):
        run()
