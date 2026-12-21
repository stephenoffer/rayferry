"""rayferry undelete: what each store lists to bring back, and how the core sends and counts it."""

import math
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from botocore.stub import Stubber

import rayferry
from rayferry import cli, worker
from rayferry.backends.azure import Azure
from rayferry.backends.gcs import GCS
from rayferry.backends.s3 import S3
from rayferry.ledger import Ledger
from rayferry.meta import FileMeta, Op, OpKind, OpResult, Outcome, Spec
from rayferry.model import Model
from rayferry.packer import Queues, Route, deletes_candidate
from rayferry.plan import Plan
from rayferry.state import State
from rayferry.worker import Ctx, Meter, Pace
from tests.unit.test_pack import S3 as S3_CAPS

ROUTE = Route("s3://a", "memory://u", True, False, False, False, False, S3_CAPS)
WHEN = datetime(2026, 12, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


def s3() -> S3:
    return S3(Spec("s3://b/p", (("region", "us-east-1"),)))


def test_s3_lists_what_a_delete_marker_hides_across_pages() -> None:
    """b's versions go on into the second page; c has a marker and nothing under it; d lives."""
    store = s3()
    marker = {"IsLatest": True, "LastModified": WHEN}
    with Stubber(store.client) as stub:
        stub.add_response("list_object_versions", {
            "IsTruncated": True, "NextKeyMarker": "p/b", "NextVersionIdMarker": "vb2",
            "DeleteMarkers": [{"Key": "p/a", "VersionId": "ma", **marker},
                              {"Key": "p/b", "VersionId": "mb", **marker}],
            "Versions": [{"Key": "p/a", "VersionId": "va2", "IsLatest": False, "Size": 5,
                          "LastModified": WHEN}, {"Key": "p/a", "VersionId": "va1",
                                                  "IsLatest": False, "Size": 3,
                                                  "LastModified": WHEN}]})
        stub.add_response("list_object_versions", {
            "IsTruncated": False,
            "DeleteMarkers": [{"Key": "p/c", "VersionId": "mc", **marker}],
            "Versions": [{"Key": "p/b", "VersionId": "vb1", "IsLatest": False, "Size": 7,
                          "LastModified": WHEN}, {"Key": "p/d", "VersionId": "vd",
                                                  "IsLatest": True, "Size": 1,
                                                  "LastModified": WHEN}]})
        pages = list(store.deleted(""))
    assert [[(f.rel, f.size, f.version) for f in page] for page in pages] == [
        [("a", 5, "ma")], [("b", 7, "mb")]]
    assert pages[0][0].mtime == WHEN.timestamp()


def test_s3_undeletes_by_deleting_each_marker() -> None:
    store = s3()
    with Stubber(store.client) as stub:
        stub.add_response("delete_objects", {"Errors": [
            {"Key": "p/b", "Code": "AccessDenied", "Message": "no"}]}, {
                "Bucket": "b", "Delete": {"Quiet": True, "Objects": [
                    {"Key": "p/a", "VersionId": "ma"}, {"Key": "p/b", "VersionId": "mb"}]}})
        assert store.undelete({"a": "ma", "b": "mb"}) == {"b": "AccessDenied: no"}


def test_gcs_lists_the_newest_soft_deleted_generation_of_each_name() -> None:
    def blob(name: str, generation: int) -> Any:
        return SimpleNamespace(name=name, generation=generation, size=generation,
                               soft_delete_time=WHEN)

    pages = [[blob("p/a", 1), blob("p/a", 3), blob("p/b", 2)], [blob("p/b", 4), blob("p/c", 1)]]
    store = cast(Any, SimpleNamespace(
        _base=lambda rel_dir="": "p/", _soft=GCS._soft, bucket=None,
        client=SimpleNamespace(list_blobs=lambda *a, **k: SimpleNamespace(pages=iter(pages)))))
    found = [(f.rel, f.version) for page in GCS.deleted(store, "") for f in page]
    assert found == [("a", "3"), ("b", "4"), ("c", "1")]


def test_azure_lists_soft_deleted_blobs_without_a_live_one_of_that_name() -> None:
    page = [SimpleNamespace(name="p/a", deleted=True, deleted_time=WHEN, size=1),
            SimpleNamespace(name="p/b", deleted=False, deleted_time=None, size=1),
            SimpleNamespace(name="p/b", deleted=True, deleted_time=WHEN, size=2)]
    store = cast(Any, SimpleNamespace(prefix="p", _gone=Azure._gone, container=SimpleNamespace(
        list_blobs=lambda **k: SimpleNamespace(by_page=lambda: iter([page])))))
    assert [[f.rel for f in p] for p in Azure.deleted(store, "")] == [["a"]]


def test_undeletes_are_sized_by_their_own_model_and_go_alone() -> None:
    q = Queues()
    q.meta.extend([Op(OpKind.UNDELETE, spent=tuple(FileMeta(f"u{i}", 1) for i in range(1000))),
                   Op(OpKind.DELETE, spent=(FileMeta("d", 1),))])
    model = Model()
    # A store estimate cut to 1,000 keys a second: a quarter of it is less than one batch asks.
    cand = deletes_candidate(q, ROUTE, model, 16, {"s3://a|w|ops": 1000.0})
    assert {op.kind for op in cand.ops} == {OpKind.UNDELETE}
    assert sum(len(op.spent) for op in cand.ops) < 1000  # a batch split to what the share takes
    assert cand.demand["s3://a|w|ops"] > 0


def test_the_worker_brings_back_a_batch_and_times_it_apart() -> None:
    asked: list[dict[str, str | None]] = []
    src = SimpleNamespace(endpoint="s3://a", undelete=lambda old: asked.append(dict(old)) or {},
                          delete=lambda old: pytest.fail("deleted"))
    x = Ctx(cast(Any, None), cast(Any, src), cast(Any, None), Meter(), Pace(math.inf))
    spent = (FileMeta("a", 1, version="ma"), FileMeta("b", 1, version="mb"))
    r = worker._delete(0, Op(OpKind.UNDELETE, spent=spent), x)
    assert (r.outcome, asked) == (Outcome.DONE, [{"a": "ma", "b": "mb"}])
    assert x.meter.stats[("s3://a", "d", "undelete")].s == 2


def test_what_came_back_and_what_did_not_are_counted(tmp_path: Path) -> None:
    state = State(Spec(str(tmp_path / "state")), "s3://a", "memory://u", {})
    ledger = Ledger(state)
    plan = Plan(ROUTE, cast(Any, None), state, ledger, move=False, verify=False)
    op = Op(OpKind.UNDELETE, spent=(FileMeta("a", 1, version="m"), FileMeta("b", 1, version="m")))
    plan.outcome(op, OpResult(0, Outcome.DONE, kept=(("b", "AccessDenied: no"),)))
    assert ledger.counts["undeleted"] == 1
    assert [(f["rel"], f["outcome"]) for f in ledger.failures.first] == [("b", "failed")]
    plan.outcome(op, OpResult(0, Outcome.RETRY, "SlowDown"))
    assert list(plan.queues.meta) == [op]


def test_undelete_refuses_a_store_that_keeps_nothing_deleted(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="versioning"):
        rayferry.undelete(str(tmp_path))


def test_the_undelete_command_and_its_summary() -> None:
    args = cli._parser().parse_args(["undelete", "s3://b/p", "--max-age", "1h", "--dry-run"])
    assert (args.uri, args.max_age, args.dry_run) == ("s3://b/p", 3600, True)
    assert not hasattr(args, "symlinks")
    s = cast(dict[str, Any], {"undeleted": 3, "failed": 1, "seconds": 2.0, "state_dir": "/st"})
    assert cli.describe(s, "undelete") == (
        "rayferry: brought back 3 files in 2 s; 1 failed: see /st/failures.parquet")
    dry = cast(dict[str, Any], {"undeleted": 3, "dry_run": True, "failed": 0, "state_dir": "/st"})
    assert cli.describe(dry, "undelete") == "rayferry: would bring back 3 files"
