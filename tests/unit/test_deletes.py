"""A delete names the version that was copied; anything newer stays."""

import errno
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from rayferry.backends import open_backend
from rayferry.backends.base import CHANGED, aside, delete_each
from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.posixfs import Posix
from rayferry.backends.s3 import S3, SINGLE_DELETES
from rayferry.meta import Classified, FileMeta, Kind, Spec


@pytest.fixture
def disk(tmp_path: Path) -> tuple[Posix, Path, str]:
    (tmp_path / "f").write_text("old")
    posix = Posix(Spec(str(tmp_path)))
    meta = posix.head("f")
    assert meta is not None and meta.version is not None
    return posix, tmp_path / "f", meta.version


def swap(path: Path, text: str) -> None:
    new = path.with_name("incoming")
    new.write_text(text)
    os.replace(new, path)


def names(root: Path) -> list[str]:
    return sorted(p.name for p in root.iterdir())


def test_a_file_replaced_in_the_last_instant_goes_back(disk: Any,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Between the check and the unlink someone can rename a new file into place. An unlink
    would take that one; taking it aside first shows which file it was."""
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        swap(path, "new")
        rename(a, b)

    monkeypatch.setattr(os, "rename", race)
    assert posix.delete({"f": version}) == {"f": CHANGED}
    assert path.read_text() == "new" and names(path.parent) == ["f"]


def test_a_link_to_nothing_put_there_in_that_instant_goes_back(
        disk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        path.unlink()
        path.symlink_to("nowhere")
        rename(a, b)

    monkeypatch.setattr(os, "rename", race)
    assert posix.delete({"f": version}) == {"f": CHANGED}
    assert os.readlink(path) == "nowhere" and names(path.parent) == ["f"]


def test_two_replacements_in_that_instant_are_both_kept(disk: Any,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        swap(path, "second")
        rename(a, b)
        swap(path, "third")

    monkeypatch.setattr(os, "rename", race)
    why = posix.delete({"f": version})["f"]
    assert why.startswith(CHANGED) and path.read_text() == "third"
    [other] = [p for p in path.parent.iterdir() if p.name != "f"]
    assert other.read_text() == "second" and other.name in why


def fail(monkeypatch: pytest.MonkeyPatch, owner: Any, name: str, times: int = 1) -> None:
    """Have a call fail on a file that a delete took aside, as a bad disk or a lost connection
    makes it."""
    real, left = getattr(owner, name), [None] * times

    def call(path: Any, *args: Any, **kw: Any) -> Any:
        if left and ".rayferry-old-" in str(path):
            left.pop()
            raise OSError(errno.EIO, "Input/output error")
        return real(path, *args, **kw)

    monkeypatch.setattr(owner, name, call)


@pytest.mark.parametrize("call", ["stat", "unlink"])
def test_an_error_after_the_rename_puts_the_file_back(disk: Any, call: str,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """It stayed under its hidden name; the retry found nothing and counted it as deleted."""
    posix, path, version = disk
    fail(monkeypatch, os, call)
    with pytest.raises(OSError, match="Input/output"):
        posix.delete({"f": version})
    assert path.read_text() == "old" and names(path.parent) == ["f"]
    assert posix.delete({"f": version}) == {} and names(path.parent) == []


def test_a_newer_file_that_an_error_hides_is_named_and_the_retry_brings_it_back(
        disk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    posix, path, version = disk
    rename = os.rename

    def race(a: str, b: str) -> None:
        swap(path, "new")
        rename(a, b)

    monkeypatch.setattr(os, "rename", race)
    fail(monkeypatch, os, "stat")
    fail(monkeypatch, os, "link")
    with pytest.raises(OSError) as err:
        posix.delete({"f": version})
    assert posix.classify(err.value).retryable
    assert names(path.parent) == [f".rayferry-{aside('f')}.tmp"]
    assert names(path.parent)[0] in str(err.value)
    monkeypatch.setattr(os, "rename", rename)
    assert posix.delete({"f": version}) == {"f": CHANGED}
    assert path.read_text() == "new" and names(path.parent) == ["f"]


def test_a_rename_that_worked_but_says_not_found_is_believed_by_what_is_there(
        disk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """NFS sends a request again when the reply is lost, and the second finds nothing."""
    posix, path, version = disk
    rename = os.rename

    def lost(a: str, b: str) -> None:
        rename(a, b)
        raise FileNotFoundError(a)

    monkeypatch.setattr(os, "rename", lost)
    assert posix.delete({"f": version}) == {} and names(path.parent) == []


def test_what_a_killed_delete_left_is_settled_and_never_written_over(disk: Any) -> None:
    posix, path, version = disk
    taken = path.with_name(f".rayferry-{aside('f')}.tmp")
    path.rename(taken)
    assert posix.delete({"f": version}) == {} and names(path.parent) == []
    taken.write_text("second")
    path.write_text("third")
    meta = posix.head("f")
    assert meta is not None
    assert taken.name in posix.delete({"f": meta.version})["f"]
    assert (taken.read_text(), path.read_text()) == ("second", "third")
    path.unlink()
    os.link(taken, path)  # cut short between its two steps of going back
    meta = posix.head("f")
    assert meta is not None and posix.delete({"f": meta.version}) == {}
    assert names(path.parent) == []


def test_a_move_finds_a_source_that_a_failed_delete_had_hidden(tmp_path: Path) -> None:
    for name in ("s", "d"):
        (tmp_path / name).mkdir()
    src, dst = Posix(Spec(str(tmp_path / "s"))), Posix(Spec(str(tmp_path / "d")))
    (tmp_path / "s" / "f").write_text("x")
    meta = src.head("f")
    assert meta is not None
    (tmp_path / "s" / "f").rename(tmp_path / "s" / f".rayferry-{aside('f')}.tmp")
    dst.rename_from(src, "f", meta, False)
    assert names(tmp_path / "s") == [] and names(tmp_path / "d") == ["f"]


def test_a_link_goes_and_its_target_stays(tmp_path: Path) -> None:
    (tmp_path / "out").write_text("x")
    (tmp_path / "d").mkdir()
    os.symlink("../out", tmp_path / "d" / "l")
    posix = Posix(Spec(str(tmp_path / "d")))
    meta = posix.head("l")
    assert meta is not None
    assert posix.delete({"l": meta.version}) == {}
    assert names(tmp_path / "d") == [] and (tmp_path / "out").exists()


def test_the_longest_name_a_disk_allows_can_be_written_and_deleted(tmp_path: Path) -> None:
    """Temporary names were made from the file's own, and had no room left."""
    posix, rel = Posix(Spec(str(tmp_path))), "n" * 255
    (tmp_path / rel).write_text("x")
    meta = posix.head(rel)
    assert meta is not None
    posix.write(rel, b"y", {}, meta, False, None)
    upload = posix.mpu_start(rel, {}, meta, False)
    posix.mpu_abort(rel, upload)
    meta = posix.head(rel)
    assert meta is not None and posix.delete({rel: meta.version}) == {}
    assert names(tmp_path) == []


def test_aborting_an_upload_of_version_0_1_removes_its_file(tmp_path: Path) -> None:
    (tmp_path / ".big.rayferry-u1.tmp").write_text("x")
    Posix(Spec(str(tmp_path))).mpu_abort("big", "u1")
    assert names(tmp_path) == []


def s3(**options: str) -> S3:
    opts = {"region": "us-east-1", **options}
    return S3(Spec("s3://b/p", tuple(sorted(opts.items()))))


@pytest.fixture(autouse=True)
def keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


class Deletes:
    """S3's DeleteObject, as far as a delete goes: what each key was sent with, and S3's answer
    by key. Its requests come from many threads at once."""

    def __init__(self, answers: dict[str, str | list[str]], wait: float = 0.0) -> None:
        self.answers, self.sent, self.lock = answers, dict[str, dict[str, Any]](), threading.Lock()
        self.calls: dict[str, int] = {}
        self.status = {"PreconditionFailed": 412, "SlowDown": 503, "AccessDenied": 403,
                       "NoSuchKey": 404}
        self.wait, self.out, self.most = wait, 0, 0  # seconds each takes; how many at once

    def delete_object(self, Bucket: str, Key: str, **kw: Any) -> dict[str, Any]:
        with self.lock:
            self.sent[Key] = kw
            self.calls[Key] = self.calls.get(Key, 0) + 1
            self.out += 1
            self.most = max(self.most, self.out)
        time.sleep(self.wait)
        with self.lock:
            self.out -= 1
        code = self.answers.get(Key)
        if isinstance(code, list):  # an answer for each time it is sent, then success
            code = code.pop(0) if code else None
        if code:
            raise ClientError({"Error": {"Code": code, "Message": "no"}, "ResponseMetadata": {
                "HTTPStatusCode": self.status[code]}}, "DeleteObject")
        return {}


def aws_deletes(answers: dict[str, str | list[str]]) -> tuple[S3, Deletes]:
    store, fake = s3(), Deletes(answers)
    store.client = cast(Any, fake)
    return store, fake


def test_s3_deletes_each_key_only_as_the_version_listed() -> None:
    """A request a key, each with its ETag as If-Match: S3 throttled DeleteObjects of 1,000 keys,
    with ETags or without, and not single deletes. The local test servers ignore If-Match, so
    check what is asked of the real one."""
    store, fake = aws_deletes({"p/b": "PreconditionFailed", "p/c": "AccessDenied",
                               "p/gone": "NoSuchKey"})
    kept = store.delete({"a": '"1"', "b": '"2"', "c": '"3"', "any": None, "gone": '"4"'})
    assert kept.keys() == {"b", "c"} and kept["b"] == CHANGED and "AccessDenied" in kept["c"]
    assert fake.sent == {"p/a": {"IfMatch": '"1"'}, "p/b": {"IfMatch": '"2"'},
                         "p/c": {"IfMatch": '"3"'}, "p/any": {}, "p/gone": {"IfMatch": '"4"'}}


def test_s3_keys_throttled_alone_are_all_that_is_left_to_delete() -> None:
    """S3 answers SlowDown request by request. Sent whole again, a batch counted every key
    against S3's limit once more."""
    store, _ = aws_deletes({"p/b": "SlowDown", "p/c": "PreconditionFailed"})
    with pytest.raises(ClientError) as err:
        store.delete({"a": '"1"', "b": '"2"', "c": '"3"'})
    assert (getattr(err.value, "left"), getattr(err.value, "kept")) == (  # noqa: B009
        {"b": '"2"'}, {"c": CHANGED})


def test_s3_tries_a_key_it_throttled_once_more_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    """botocore sent every request twice, unseen, until each was sent once (rayferry owns
    retries). Then each SlowDown reached the run, and deletes slowed: a key S3 refused so, S3 did
    nothing with, so the thread tries it once more after up to a second. Throttled again, it is
    left, and the run hears of it."""
    monkeypatch.setattr("rayferry.backends.s3.time.sleep", lambda s: None)
    store, fake = aws_deletes({"p/a": ["SlowDown"], "p/b": ["SlowDown", "SlowDown"],
                               "p/c": ["AccessDenied"]})
    with pytest.raises(ClientError) as err:
        store.delete({"a": '"1"', "b": '"2"', "c": '"3"'})
    assert (getattr(err.value, "left"), fake.calls) == (  # noqa: B009
        {"b": '"2"'}, {"p/a": 2, "p/b": 2, "p/c": 1})
    assert "AccessDenied" in getattr(err.value, "kept")["c"]  # noqa: B009


def test_s3_deletes_no_more_keys_at_once_than_a_process_sends_fast() -> None:
    """A unit's threads each delete a batch: 64 keys at once each, four of them would overflow
    the client's connections, for no more speed than 64 at once in all."""
    store, fake = aws_deletes({})
    fake.wait = 0.01
    batches = [{f"{t}-{i}": None for i in range(200)} for t in range(4)]
    with ThreadPoolExecutor(4) as pool:
        assert list(pool.map(store.delete, batches)) == [{}] * 4
    assert len(fake.sent) == 800 and fake.most == SINGLE_DELETES


def test_s3_refusing_every_key_refuses_the_batch() -> None:
    """As DeleteObjects refused whole: the op fails, and a run without the right to delete
    stops, rather than reporting each key kept."""
    store, _ = aws_deletes({"p/a": "AccessDenied", "p/b": "AccessDenied"})
    with pytest.raises(ClientError, match="AccessDenied"):
        store.delete({"a": '"1"', "b": '"2"'})


def test_a_store_that_deletes_one_at_a_time_leaves_what_it_had_not_reached() -> None:
    done: list[str] = []

    def one(rel: str, version: str | None) -> None:
        if rel == "b":
            raise TimeoutError("slow")
        done.append(rel)

    store = SimpleNamespace(classify=lambda exc: Classified(Kind.TRANSIENT))
    with pytest.raises(TimeoutError) as err:
        delete_each(cast(Any, store), {"a": None, "b": "2", "c": None}, one)
    assert done == ["a"] and getattr(err.value, "left") == {"b": "2", "c": None}  # noqa: B009


@pytest.mark.parametrize(("conditional", "sent"), [
    ("true", {"Key": "p/a", "ETag": '"1"'}), ("false", {"Key": "p/a"})])
def test_other_s3_servers_are_looked_at_first(conditional: str, sent: dict[str, str]) -> None:
    """They may ignore the ETag, or refuse a request that has one (conditional=false)."""
    store = s3(endpoint_url="http://minio:9000", conditional=conditional, max_pool="1")
    current = {"a": '"1"', "b": '"9"'}
    store.head = lambda rel: None if rel == "c" else store._meta(  # type: ignore[method-assign]
        rel, {"ETag": current[rel], "Size": 1, "LastModified": datetime.now(UTC)})
    with Stubber(store.client) as stub:
        stub.add_response("delete_objects", {}, {"Bucket": "b", "Delete": {
            "Quiet": True, "Objects": [sent, {**sent, "Key": "p/c"}]}})
        assert store.delete({"a": '"1"', "b": '"1"', "c": '"1"'}) == {"b": CHANGED}


@pytest.fixture
def sftp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Fsspec, str]:
    """A local directory treated as a store whose rename is one step. fsspec's own was a copy
    and a delete before 2024.3, which gives the file a new time, and so a new version."""
    (tmp_path / "f").write_text("old")
    store = open_backend(Spec(f"local://{tmp_path}"))
    assert isinstance(store, Fsspec)
    monkeypatch.setattr("rayferry.backends.fsspec_._RENAMES", {"local"})
    monkeypatch.setattr(store.fs, "mv", lambda old, new, **_: os.replace(old, new))
    meta = store.head("f")
    assert meta is not None and meta.version is not None
    return store, meta.version


@pytest.mark.parametrize("call", ["info", "rm"])
def test_fsspec_stores_put_a_file_back_after_an_error(
        sftp: Any, call: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store, version = sftp
    if call == "info":  # the first look is for what an earlier try left
        move = store.fs.mv

        def then_fail(a: str, b: str) -> None:
            move(a, b)
            monkeypatch.setattr(store.fs, "mv", move)
            fail(monkeypatch, store.fs, "info")

        monkeypatch.setattr(store.fs, "mv", then_fail)
    else:
        fail(monkeypatch, store.fs, "rm")
    with pytest.raises(OSError, match="Input/output"):
        store.delete({"f": version})
    assert (tmp_path / "f").read_text() == "old" and names(tmp_path) == ["f"]
    assert store.delete({"f": version}) == {} and names(tmp_path) == []


def test_fsspec_names_a_file_it_cannot_put_back_and_the_retry_does(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store, version = sftp
    fail(monkeypatch, store.fs, "rm")
    fail(monkeypatch, store.fs, "mv")  # only the one that starts from the hidden name
    with pytest.raises(OSError) as err:
        store.delete({"f": version})
    [left] = names(tmp_path)
    assert left == f".rayferry-{aside('f')}.tmp" and left in str(err.value)
    assert store.classify(err.value).retryable
    assert store.delete({"f": version}) == {} and names(tmp_path) == []


class SMBOSError(OSError):
    """smbprotocol's: it has the number of a missing file, and is no FileNotFoundError."""


def test_a_store_with_its_own_error_for_a_missing_file(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """No delete on SMB worked, nor any new file with --overwrite never."""
    store, version = sftp

    def own(real: Any) -> Any:
        def call(*args: Any, **kw: Any) -> Any:
            try:
                return real(*args, **kw)
            except FileNotFoundError as exc:
                raise SMBOSError(errno.ENOENT, "no such file") from exc
        return call

    for name in ("info", "ls", "mv", "rm"):
        monkeypatch.setattr(store.fs, name, own(getattr(store.fs, name)))
    assert store.head("none") is None and store.list_dir("none") == ([], [])
    (tmp_path / "incoming").write_text("x")
    store.place(str(tmp_path / "incoming"), str(tmp_path / "new"), 1, True)
    assert names(tmp_path) == ["f", "new"]
    assert store.delete({"f": version, "none": version}) == {} and names(tmp_path) == ["new"]
    assert store.classify(SMBOSError(errno.ENOENT, "no such file")).kind is Kind.NOT_FOUND


def test_a_folder_that_changes_while_it_is_listed_is_not_empty(
        sftp: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """SMB looks at each entry: one that has just gone must not make a sync's source look bare."""
    store, _ = sftp

    def gone(path: str, **kw: Any) -> None:
        raise SMBOSError(errno.ENOENT, "no such file")

    monkeypatch.setattr(store.fs, "ls", gone)
    with pytest.raises(OSError, match="changed while") as err:
        store.list_dir("")
    assert store.classify(err.value).retryable


def test_a_rename_that_the_store_refuses_without_saying_so_is_an_error(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """WebHDFS answers false, which fsspec drops: files it did not replace counted as copied."""
    store, version = sftp
    (tmp_path / "incoming").write_text("new")
    monkeypatch.setattr(store.fs, "mv", lambda old, new: None)
    assert store.delete({"f": version}) == {"f": CHANGED}  # at the least, not deleted
    monkeypatch.setattr("rayferry.backends.fsspec_._SILENT", {"local"})
    with pytest.raises(OSError, match="refused") as err:
        store.place(str(tmp_path / "incoming"), str(tmp_path / "f"), 3, False)
    assert store.classify(err.value).kind is Kind.PERMANENT
    assert "refused" in store.delete({"f": version})["f"]
    assert names(tmp_path) == ["f", "incoming"] and (tmp_path / "f").read_text() == "old"


def test_a_file_is_replaced_where_a_rename_does_not_replace(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """On SMB the new version of a file counted as skipped, and the old one stayed."""
    store, _ = sftp
    move, meta = store.fs.mv, FileMeta("f", 3)

    def keeps(old: str, new: str) -> None:
        if os.path.exists(new):
            raise FileExistsError(new)
        move(old, new)

    monkeypatch.setattr(store.fs, "mv", keeps)
    monkeypatch.setattr("rayferry.backends.fsspec_._KEEPS", {"local"})
    store.write("f", b"new", {}, meta, False, None)
    assert (tmp_path / "f").read_text() == "new" and names(tmp_path) == ["f"]

    def fails(old: str, new: str) -> None:
        if new.endswith("f") and Path(old).read_text() == "newer":
            raise OSError(errno.EIO, "Input/output error")
        keeps(old, new)

    monkeypatch.setattr(store.fs, "mv", fails)
    with pytest.raises(OSError, match="Input/output"):
        store.write("f", b"newer", {}, meta, False, None)
    assert (tmp_path / "f").read_text() == "new" and names(tmp_path) == ["f"]
    with pytest.raises(FileExistsError):
        store.write("f", b"newer", {}, meta, True, None)
    (tmp_path / "folder").mkdir()
    with pytest.raises(IsADirectoryError):  # or it would count as a file that is there already
        store.write("folder", b"newer", {}, meta, True, None)
    assert names(tmp_path) == ["f", "folder"]


def test_a_store_that_takes_part_of_the_data_gets_the_rest_or_an_error(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store, _ = sftp
    writer = store.open_write("g", {}, FileMeta("g", 10))
    real = writer.handle
    writer.handle = SimpleNamespace(write=lambda data: real.write(data[:3]), close=real.close)
    writer.write(b"0123456789")
    writer.commit(False)
    assert (tmp_path / "g").read_bytes() == b"0123456789"
    writer = store.open_write("h", {}, FileMeta("h", 10))
    real = writer.handle
    writer.handle = SimpleNamespace(write=lambda data: 0, close=real.close)
    with pytest.raises(OSError, match="takes no more"):
        writer.write(b"0123456789")
    writer.handle = SimpleNamespace(write=len, close=real.close)  # says that it took it all
    writer.write(b"0123456789")
    with pytest.raises(OSError, match="0 bytes of 10"):
        writer.commit(False)
    writer.abort()
    pipe = store.fs.pipe_file
    monkeypatch.setattr(store.fs, "pipe_file", lambda path, data: pipe(path, data[:4]))
    with pytest.raises(OSError, match="4 bytes of 10"):
        store.write("h", b"0123456789", {}, FileMeta("h", 10), False, None)
    assert names(tmp_path) == ["f", "g"]


def test_folders_are_made_though_another_task_makes_them_too(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """SFTP servers refuse a folder that is there, and two listings can make one at once."""
    store = open_backend(Spec(f"local://{tmp_path}/new"))
    assert isinstance(store, Fsspec)
    real, calls = store.fs.makedirs, list[str]()

    def raced(path: str, exist_ok: bool) -> None:
        calls.append(path)
        if len(calls) == 1:
            (tmp_path / "new" / "a").mkdir(parents=True)
            raise OSError("Failure")
        real(path, exist_ok=exist_ok)

    monkeypatch.setattr(store.fs, "makedirs", raced)
    store.mkdir("a/b/c")
    assert (tmp_path / "new" / "a" / "b" / "c").is_dir() and len(calls) == 2

    def refused(path: str, exist_ok: bool) -> None:
        raise OSError("Failure")

    monkeypatch.setattr(store.fs, "makedirs", refused)
    with pytest.raises(OSError, match="Failure"):
        store.mkdir("a/d")
    (tmp_path / "new" / "f").write_text("x")
    with pytest.raises(NotADirectoryError):
        store.mkdir("f/g")


def test_fsspec_does_not_take_an_error_for_a_free_name(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """fs.exists says no when the connection drops, and --overwrite never wrote over the file."""
    store, _ = sftp

    def dropped(path: str, **kw: Any) -> None:
        raise ConnectionResetError

    monkeypatch.setattr(store.fs, "info", dropped)
    with pytest.raises(ConnectionResetError):
        store.place(str(tmp_path / "incoming"), str(tmp_path / "f"), 3, True)
    assert (tmp_path / "f").read_text() == "old"


def test_fsspec_stores_look_before_and_after_where_renaming_is_one_step(
        sftp: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store, version = sftp
    move = store.fs.mv

    def race(a: str, b: str, **kw: Any) -> None:
        if Path(a).name == "f":
            swap(tmp_path / "f", "newer")
        move(a, b, **kw)

    monkeypatch.setattr(store.fs, "mv", race)
    assert store.delete({"f": version}) == {"f": CHANGED}
    assert (tmp_path / "f").read_text() == "newer" and names(tmp_path) == ["f"]
    monkeypatch.setattr(store.fs, "mv", move)
    meta = store.head("f")
    assert meta is not None and store.delete({"f": meta.version}) == {}
    assert names(tmp_path) == []
