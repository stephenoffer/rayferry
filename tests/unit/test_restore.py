"""rayferry restore: what it asks of each store, what it counts, and what it refuses."""

import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from azure.core.exceptions import HttpResponseError
from botocore.stub import Stubber

import rayferry
from rayferry import cli, worker
from rayferry.backends.azure import Azure
from rayferry.backends.s3 import S3
from rayferry.ledger import Ledger
from rayferry.meta import RESTORING, FileMeta, Op, OpKind, OpResult, Outcome, Spec
from rayferry.model import Model
from rayferry.packer import Route, byte_dims, op_cost, store_bytes
from rayferry.plan import Plan
from rayferry.scan import ScanConfig, _Collector
from rayferry.state import State
from rayferry.worker import Ctx, Meter, Pace
from tests.unit.test_pack import S3 as S3_CAPS

ROUTE = Route("s3://a", "memory://r", True, False, False, False, False, S3_CAPS, job="restore",
              restore=(3, "standard"))


@pytest.fixture(autouse=True)
def keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


def test_only_archived_objects_are_planned() -> None:
    src = [FileMeta("cold", 5, special="archived"), FileMeta("warm", 5),
           FileMeta("pipe", 0, special="fifo"), FileMeta("out", 5, special="archived")]
    c = _Collector()
    c.decide(src, [], ScanConfig("if-different", 0, restore=True, exclude=("out",)))
    assert [f.rel for f in c.small] == ["cold"] and c.info.same == 2 and not c.info.special


def test_s3_is_asked_for_a_copy_for_days_at_a_tier() -> None:
    store = S3(Spec("s3://b/p", (("region", "us-east-1"),)))
    assert store.caps.restores
    with Stubber(store.client) as stub:
        stub.add_response("restore_object", {}, {"Bucket": "b", "Key": "p/a", "RestoreRequest": {
            "Days": 3, "GlacierJobParameters": {"Tier": "Standard"}}})
        stub.add_client_error("restore_object", "RestoreAlreadyInProgress", http_status_code=409)
        stub.add_client_error("restore_object", "InvalidObjectState", http_status_code=403)
        assert store.restore("a", 3, "standard") == ""
        assert store.restore("a", 3, "standard") == RESTORING
        with pytest.raises(Exception, match="InvalidObjectState"):
            store.restore("a", 3, "standard")


@pytest.mark.parametrize(("tier", "priority"), [("expedited", "High"), ("bulk", "Standard")])
def test_azure_moves_a_blob_to_the_hot_tier(tier: str, priority: str) -> None:
    asked: list[tuple[str, str]] = []

    def set_tier(to: str, rehydrate_priority: str) -> None:
        asked.append((to, rehydrate_priority))
        if len(asked) > 1:
            err = HttpResponseError("being rehydrated")
            setattr(err, "error_code", "BlobBeingRehydrated")  # noqa: B010
            raise err

    store = cast(Any, SimpleNamespace(
        _client=lambda rel: SimpleNamespace(set_standard_blob_tier=set_tier)))
    assert Azure.restore(store, "a", 7, tier) == ""
    assert Azure.restore(store, "a", 7, tier) == RESTORING
    assert asked == [("Hot", priority)] * 2


def test_a_restore_is_one_request_that_changes_its_object() -> None:
    op = Op(OpKind.RESTORE, FileMeta("a", 10 << 30, type_key="bin|glacier|"))
    _, _, nbytes, held, requests = op_cost(op, ROUTE, Model())
    assert (nbytes, held, requests) == (0, 0, (("s3://a|w", 1),))
    assert byte_dims(ROUTE) == ("rx",) and store_bytes(ROUTE) == ("s3://a|r|bytes",)


def test_the_worker_asks_with_the_runs_days_and_tier() -> None:
    asked: list[tuple[str, int, str]] = []
    src = SimpleNamespace(endpoint="s3://a",
                          restore=lambda rel, days, tier: asked.append((rel, days, tier)) or "")
    unit = SimpleNamespace(restore=(3, "standard"))
    x = Ctx(cast(Any, unit), cast(Any, src), cast(Any, None), Meter(), Pace(math.inf))
    f = FileMeta("a", 5)
    r = worker._restore(0, Op(OpKind.RESTORE, f), f, x)
    assert (r.outcome, r.detail, asked) == (Outcome.DONE, "", [("a", 3, "standard")])
    assert x.meter.requests == {("s3://a", "u"): 1}


def test_what_was_asked_already_and_what_failed_are_counted_apart(tmp_path: Path) -> None:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://r", {})
    ledger = Ledger(state)
    plan = Plan(ROUTE, cast(Any, None), state, ledger, move=False, verify=False)
    files = [FileMeta(rel, 4) for rel in ("new", "old", "bad", "slow")]
    plan.add(files)
    assert plan.queues.count[0] == 4  # no bytes to read: the smallest files' queue
    ops = plan.queues.take(0, 4)
    assert [op.kind for op in ops] == [OpKind.RESTORE] * 4
    for op, r in zip(ops, [OpResult(0, Outcome.DONE), OpResult(0, Outcome.DONE, RESTORING),
                           OpResult(0, Outcome.FAILED, "AccessDenied"),
                           OpResult(0, Outcome.RETRY, "SlowDown")], strict=True):
        plan.outcome(op, r)
    assert (ledger.counts["restoring"], ledger.counts["already_restoring"]) == (1, 1)
    assert [(f["rel"], f["outcome"]) for f in ledger.failures.first] == [("bad", "failed")]
    assert [op.file.rel for q in plan.queues.files for op in q if op.file] == ["slow"]
    assert ledger.done_files == 2 and ledger.done_bytes == 8


def test_restore_refuses_a_store_with_nothing_archived_and_odd_options(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Amazon S3 and Azure"):
        rayferry.restore(str(tmp_path))
    with pytest.raises(ValueError, match="tier must be"):
        rayferry.restore("s3://b/p", tier="fast")
    with pytest.raises(ValueError, match="days"):
        rayferry.restore("s3://b/p", days=0)


def test_the_restore_command_and_its_summary() -> None:
    args = cli._parser().parse_args(["restore", "s3://b/p", "--days", "2", "--tier", "expedited",
                                     "--include", "*.csv"])
    assert (args.uri, args.days, args.tier, args.include) == ("s3://b/p", 2, "expedited",
                                                              ["*.csv"])
    assert not hasattr(args, "symlinks")
    s = cast(dict[str, Any], {"restoring": 3, "already_restoring": 1, "same": 5, "failed": 0,
                              "bytes": 4e9, "seconds": 2.0, "state_dir": "/st"})
    assert cli.describe(s, "restore") == ("rayferry: asked to restore 3 archived objects (4.0 GB) "
                                          "in 2 s; 1 already on their way, 5 readable already")
    dry = cast(dict[str, Any], {"dry_run": True, "files_planned": 4, "bytes_planned": 4e9,
                                "same": 0, "failed": 0, "state_dir": "/st"})
    assert cli.describe(dry, "restore") == "rayferry: would restore 4 archived objects (4.0 GB)"
