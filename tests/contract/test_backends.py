"""One behavioural contract for every store. POSIX always runs; the others run when configured.

RAYFERRY_TEST_S3       s3://bucket/prefix   (+ RAYFERRY_TEST_S3_ENDPOINT for a local server)
RAYFERRY_TEST_GCS      gs://bucket/prefix   (+ STORAGE_EMULATOR_HOST for fake-gcs-server)
RAYFERRY_TEST_AZURE    az://container/prefix (+ AZURE_STORAGE_CONNECTION_STRING, and
                                              RAYFERRY_TEST_AZURE_URL for Azurite)
RAYFERRY_TEST_SFTP     sftp://user@host:port/path (+ RAYFERRY_TEST_SFTP_PASSWORD)

Each capability test runs on the stores that declare that capability, per the CAPS table;
test_declared_capabilities checks the table against the backends themselves.
"""

from __future__ import annotations

import gzip
import io
import os
import random
import tarfile
import uuid
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import google_crc32c
import pytest

from rayferry import TransferError, pack, transfer, undelete, unpack
from rayferry.backends import open_backend
from rayferry.backends.base import CHANGED, Backend, MiB
from rayferry.meta import FileMeta, Kind, Spec
from rayferry.packer import LIMITS, STREAM_CHUNK
from rayferry.roots import RootLost
from rayferry.state import State
from rayferry.sync import lacking, still_there

ENV = {"s3": "RAYFERRY_TEST_S3", "gcs": "RAYFERRY_TEST_GCS", "azure": "RAYFERRY_TEST_AZURE",
       "sftp": "RAYFERRY_TEST_SFTP"}
CONFIGURED = ["posix", *(name for name, env in ENV.items() if os.environ.get(env))]
CAPS = {
    "posix": {"conditional", "versions", "deletes", "multipart", "copy"},
    "s3": {"conditional", "versions", "deletes", "multipart", "copy", "seekable"},
    "gcs": {"conditional", "versions", "deletes", "multipart", "copy", "seekable"},
    "azure": {"conditional", "versions", "deletes", "multipart", "copy"},
    "sftp": {"versions", "deletes"},
}
EMULATED: dict[str, set[str]] = {}  # what a store can do, and the local server for it cannot
if os.environ.get("STORAGE_EMULATOR_HOST"):  # fake-gcs-server has no XML multipart API and
    # ignores generation preconditions on reads and deletes
    EMULATED["gcs"] = {"multipart", "versions", "deletes"}
    CAPS["gcs"] -= EMULATED["gcs"]


def spec_for(name: str, tmp_path: Path, suffix: str) -> Spec:
    if name == "posix":
        return Spec(str(tmp_path / suffix))
    opts: list[tuple[str, str]] = []
    if name == "s3" and os.environ.get("RAYFERRY_TEST_S3_ENDPOINT"):
        opts += [("endpoint_url", os.environ["RAYFERRY_TEST_S3_ENDPOINT"]),
                 ("region", "us-east-1"), ("addressing_style", "path")]
    if name == "azure":
        opts += [("connection_string_env", "AZURE_STORAGE_CONNECTION_STRING")]
        if os.environ.get("RAYFERRY_TEST_AZURE_URL"):
            opts += [("account_url", os.environ["RAYFERRY_TEST_AZURE_URL"])]
    if name == "sftp":
        opts += [("password_env", "RAYFERRY_TEST_SFTP_PASSWORD")]
    return Spec(f"{os.environ[ENV[name]]}/{suffix}", tuple(opts))


def wipe(backend: Backend) -> None:
    files, dirs = backend.list_dir("")
    for d in dirs:
        files += backend.list_dir(d)[0]
    backend.delete({f.rel: None for f in files})


@pytest.mark.skipif("//localhost" not in os.environ.get("RAYFERRY_TEST_S3_ENDPOINT", ""),
                    reason="needs a local S3 server, where it may make a versioned bucket")
def test_undelete_brings_back_what_a_delete_marker_hides(tmp_path: Path) -> None:
    import boto3

    s3 = boto3.client("s3", endpoint_url=os.environ["RAYFERRY_TEST_S3_ENDPOINT"],
                      region_name="us-east-1")
    bucket = f"versions-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    for key, body in (("p/a", b"alpha"), ("p/b", b"beta"), ("p/live", b"live")):
        s3.put_object(Bucket=bucket, Key=key, Body=body)
    for key in ("p/a", "p/b"):
        s3.delete_object(Bucket=bucket, Key=key)
    s3.put_object(Bucket=bucket, Key="p/gone", Body=b"x")
    s3.delete_objects(Bucket=bucket, Delete={"Objects": [  # its only version too: nothing to bring
        {"Key": "p/gone", "VersionId": v["VersionId"]} for v in s3.list_object_versions(
            Bucket=bucket, Prefix="p/gone")["Versions"]]})
    s3.delete_object(Bucket=bucket, Key="p/gone")
    options = dict(spec_for("s3", tmp_path, "x").options)
    uri = f"s3://{bucket}/p"
    assert undelete(uri, src_options=options, dry_run=True)["undeleted"] == 2
    done = undelete(uri, src_options=options, exclude=["b"], state_dir=str(tmp_path / "st"))
    assert (done["undeleted"], done["failed"]) == (1, 0)
    assert s3.get_object(Bucket=bucket, Key="p/a")["Body"].read() == b"alpha"
    with pytest.raises(s3.exceptions.NoSuchKey):
        s3.get_object(Bucket=bucket, Key="p/b")


@pytest.mark.skipif("//localhost" not in os.environ.get("RAYFERRY_TEST_S3_ENDPOINT", ""),
                    reason="needs an S3 server with two host names")
def test_a_sync_does_not_delete_its_source_through_another_name(tmp_path: Path) -> None:
    """The source's own files, seen at the destination, looked like ones the source lacks."""
    root = spec_for("s3", tmp_path, f"names-{uuid.uuid4().hex[:8]}")
    here = dict(root.options)
    there = here | {"endpoint_url": here["endpoint_url"].replace("localhost", "127.0.0.1")}
    src = open_backend(Spec(f"{root.uri}/a", root.options))
    src.write("f", b"only copy", {}, FileMeta("f", 9), False, None)
    run = {"mirror": True, "src_options": here, "state_dir": str(tmp_path / "state")}
    with pytest.raises(TransferError, match="overlap under two names"):
        transfer(f"{root.uri}/a", root.uri, dst_options=there, **run)
    assert [f.rel for f in src.list_dir("")[0]] == ["f"]
    whole = open_backend(root)
    assert whole.list_dir("") == ([], ["a"])  # nor is anything of ours left there
    transfer(f"{root.uri}/a", f"{root.uri}/b", dst_options=there, **run)  # apart: no harm
    assert whole.read("b/f", 0, None, None)[0] == b"only copy"
    wipe(whole)


@pytest.fixture
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Backend]:
    backend = open_backend(spec_for(request.param, tmp_path, uuid.uuid4().hex[:12]))
    backend.mkdir("")
    yield backend
    wipe(backend)


def replaced(b: Backend, below: str) -> Backend:
    return open_backend(replace(b.spec, uri=f"{b.spec.uri}/{below}"))


def every(capability: str = "") -> pytest.MarkDecorator:
    """Run on every store with that capability. The rest are skipped by name, so a report shows
    what was not tested, and whether only a local server stands in the way."""
    def why_not(name: str) -> str:
        if name not in CONFIGURED:
            return f"{name}: not configured"
        if capability in EMULATED.get(name, ()):
            return f"{name}: its local server has no {capability}, test it on the real store"
        return f"{name}: has no {capability}" if capability and capability not in CAPS[name] else ""

    return pytest.mark.parametrize("store", [
        pytest.param(name, marks=pytest.mark.skip(reason=why)) if (why := why_not(name)) else name
        for name in CAPS], indirect=True)


def headers(b: Backend, rel: str) -> dict[str, str]:
    """What the store keeps with an object, as a look at it says: a read from GCS says none."""
    meta = b.head(rel)
    assert meta is not None, rel
    return dict(meta.attrs)


def put(b: Backend, rel: str, data: bytes, **attrs: str) -> FileMeta:
    parent = rel.rpartition("/")[0]
    if parent:
        b.mkdir(parent)
    b.write(rel, data, dict(attrs), FileMeta(rel, len(data)), False, google_crc32c.value(data))
    b.flush()
    meta = b.head(rel)
    assert meta is not None
    return meta


@pytest.mark.parametrize("name", CONFIGURED)
def test_declared_capabilities(name: str, tmp_path: Path) -> None:
    b = open_backend(spec_for(name, tmp_path, uuid.uuid4().hex[:12]))
    other = open_backend(spec_for(name, tmp_path, uuid.uuid4().hex[:12]))
    declared = {cap for cap, has in (("conditional", b.caps.conditional),
                                     ("multipart", b.caps.multipart),
                                     ("seekable", b.caps.seekable),
                                     ("copy", other.can_copy_from(b))) if has}
    expected = CAPS[name] - {"versions", "deletes"}
    if name == "gcs" and os.environ.get("STORAGE_EMULATOR_HOST"):
        declared -= {"multipart"}
    assert declared == expected


@every()
def test_write_head_read_list(store: Backend) -> None:
    data = os.urandom(70_000)
    meta = put(store, "dir/a.txt", data, content_type="text/plain")
    assert meta.size == len(data)
    assert store.read("dir/a.txt", 0, None, meta.version)[0] == data
    assert store.read("dir/a.txt", 100, 2000, meta.version)[0] == data[100:2000]
    files, _ = store.list_dir("dir")
    assert [(f.rel, f.size) for f in files] == [("dir/a.txt", len(data))]
    assert "dir" in store.list_dir("")[1]
    assert store.head("dir/missing") is None


@every("multipart")  # a run's preflight tries a multipart upload
def test_unpack_streams_an_archive_larger_than_a_window_and_leaves_it_after(
        store: Backend, tmp_path: Path) -> None:
    """An archive is read a window at a time, by ranged reads of the version listed, and its
    files written as they come. Run again, one look finds the last of them: it is left."""
    rng = random.Random(3)
    members = {f"m{i:02d}": rng.randbytes(25 * MiB if i % 10 == 0 else 1000) for i in range(30)}
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w:gz", compresslevel=1) as t:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            t.addfile(info, io.BytesIO(data))
    assert raw.tell() > STREAM_CHUNK
    put(store, "in/s.tar.gz", raw.getvalue())
    there = dict(store.spec.options)
    run = {"src_options": there, "dst_options": there, "state_dir": str(tmp_path / "state")}
    s = unpack(f"{store.spec.uri}/in", f"{store.spec.uri}/out", **run)
    assert (s["mapped"], s["outputs"], s["failed"]) == (1, 30, 0), s["first_problems"]
    for name, data in members.items():
        assert store.read(f"out/{name}", 0, None, None)[0] == data
    again = unpack(f"{store.spec.uri}/in", f"{store.spec.uri}/out", **run)
    assert (again["mapped"], again["same"], again["outputs"]) == (0, 1, 0)


@every("multipart")  # a copy's preflight tries a multipart upload
def test_a_file_from_a_disk_is_stored_as_the_type_its_name_says(store: Backend,
                                                                 tmp_path: Path) -> None:
    """Uploads from a disk carried no type, so S3 served every one as binary/octet-stream, and so
    were the files that pack, unpack, convert and map write. Whole, empty and in parts alike."""
    site, big = tmp_path / "site", tmp_path / "big"
    site.mkdir()
    big.mkdir()
    (site / "index.html").write_text("<p>hello</p>")
    (site / "empty.html").write_bytes(b"")
    (site / "rows.csv.gz").write_bytes(gzip.compress(b"a,b\n1,2\n"))  # gzip's bytes, not a table
    with open(big / "big.html", "wb") as f:  # copied in parts
        f.truncate(LIMITS[-1])
    there = dict(store.spec.options)
    for folder in (site, big):
        transfer(str(folder), store.spec.uri, dst_options=there,
                 state_dir=str(tmp_path / f"state-{folder.name}"))

    def kind(rel: str) -> str | None:
        return headers(store, rel).get("content_type")

    kept = not store.caps.dirs  # a filesystem keeps no type: there the files come back bare
    html, tar = ("text/html", "application/x-tar") if kept else (None, None)
    assert [kind("index.html"), kind("empty.html"), kind("big.html")] == [html] * 3
    assert kind("rows.csv.gz") != "text/csv"
    pack(str(site), f"{store.spec.uri}/packed", name="site", dst_options=there,
         state_dir=str(tmp_path / "packing"))
    assert kind("packed/site-000000.tar") == tar
    unpack(f"{store.spec.uri}/packed", f"{store.spec.uri}/unpacked", src_options=there,
           dst_options=there, state_dir=str(tmp_path / "unpacking"))
    assert kind("unpacked/index.html") == html


@every("multipart")  # a copy's preflight tries a multipart upload
def test_headers_set_with_dst_opt_are_on_every_object(store: Backend, tmp_path: Path) -> None:
    """aws --cache-control and --metadata, gcloud and azcopy have them: headers for every object
    written, as a site's deploy sets. A copy inside the store keeps the source's own, so it
    streams instead, or is refused if told always to copy inside."""
    site = tmp_path / "site"
    site.mkdir()
    (site / "index.html").write_text("<p>hello</p>")
    plain = dict(store.spec.options)
    there = {**plain, "cache_control": "max-age=60", "meta.owner": "team"}
    if store.caps.dirs:  # a filesystem keeps no headers, and says so
        with pytest.raises(ValueError, match="has no option"):
            transfer(str(site), store.spec.uri, dst_options=there, state_dir=str(tmp_path / "s0"))
        return
    transfer(str(site), f"{store.spec.uri}/a", dst_options=there, state_dir=str(tmp_path / "s1"))
    got = headers(store, "a/index.html")
    assert (got.get("cache_control"), got.get("meta:owner"), got.get("content_type")) == (
        "max-age=60", "team", "text/html")
    transfer(f"{store.spec.uri}/a", f"{store.spec.uri}/b", src_options=plain,
             dst_options={**there, "cache_control": "no-cache"}, state_dir=str(tmp_path / "s2"))
    assert headers(store, "b/index.html").get("cache_control") == "no-cache"
    with pytest.raises(ValueError, match="server-side auto or never"):
        transfer(f"{store.spec.uri}/a", f"{store.spec.uri}/c", src_options=plain,
                 dst_options=there, server_side="always", state_dir=str(tmp_path / "s3"))


@every("multipart")  # a copy's preflight tries a multipart upload
def test_keep_mtime_carries_a_files_time_through_a_store(store: Backend, tmp_path: Path) -> None:
    """Uploaded, a file's time was the upload's; downloaded, the object's. rclone keeps it in the
    object's mtime metadata and gives it back on the way down, and so does keep_mtime: a sync
    back down then compares by the kept time and copies nothing."""
    src, down = tmp_path / "src", tmp_path / "down"
    src.mkdir()
    (src / "a.txt").write_text("hello")
    ns = 1_600_000_000_123_456_789
    os.utime(src / "a.txt", ns=(ns, ns))
    plain = dict(store.spec.options)
    transfer(str(src), store.spec.uri, dst_options={**plain, "keep_mtime": "true"},
             state_dir=str(tmp_path / "s1"))
    if not store.caps.dirs:  # a filesystem keeps the time as it is
        got = store.read("a.txt", 0, None, None)[1]
        assert got.get("meta:mtime") == ("2020-09-13T12:26:40.123456789Z" if getattr(
            store, "mtime_rfc3339", False) else "1600000000.123456789")  # each as rclone does
    for attempt in ("s2", "s3"):
        s = transfer(store.spec.uri, str(down), src_options=plain,
                     dst_options={"keep_mtime": "true"}, state_dir=str(tmp_path / attempt))
        assert os.stat(down / "a.txt").st_mtime_ns == ns
        assert (s["files"], s["same"]) == ((1, 0) if attempt == "s2" else (0, 1))


@every()
def test_empty_file(store: Backend) -> None:
    meta = put(store, "empty", b"")
    assert meta.size == 0
    assert store.read("empty", 0, None, None)[0] == b""


@every("conditional")
def test_no_clobber_refuses_to_overwrite(store: Backend) -> None:
    put(store, "x", b"one")
    with pytest.raises(Exception) as err:
        store.write("x", b"two", {}, FileMeta("x", 3), True, None)
    assert store.classify(err.value).kind is Kind.EXISTS
    assert store.read("x", 0, None, None)[0] == b"one"


@every("versions")
def test_reads_are_pinned_to_a_version(store: Backend) -> None:
    old = put(store, "v", b"first version")
    assert old.version is not None
    put(store, "v", b"second, longer version")
    with pytest.raises(Exception) as err:
        store.read("v", 0, None, old.version)
    assert store.classify(err.value).kind in (Kind.PRECONDITION, Kind.NOT_FOUND)


@every("multipart")
def test_multipart_any_order_with_checksums(store: Backend) -> None:
    data = os.urandom(12 * MiB + 123)
    ranges = [(1, 0, 5 * MiB), (2, 5 * MiB, 10 * MiB), (3, 10 * MiB, len(data))]
    meta = FileMeta("mp/big", len(data))
    store.mkdir("mp")
    upload = store.mpu_start("mp/big", {"content_type": "application/x-test"}, meta, True)
    parts = []
    for number, start, end in reversed(ranges):
        crc = google_crc32c.value(data[start:end])
        etag = store.mpu_part("mp/big", upload, number, start, data[start:end], crc)
        parts.append((number, etag, end - start, crc))
    store.mpu_complete("mp/big", upload, tuple(sorted(parts)), {}, meta,
                       google_crc32c.value(data), False)
    assert store.read("mp/big", 0, None, None)[0] == data


@every("multipart")
def test_completing_twice_is_completing_once(store: Backend) -> None:
    """The reply to a completion can be lost. Trying again found no upload, or with
    no-clobber our own file in the way, and the whole file was sent again or left out."""
    if not store.network:
        pytest.skip("only a reply over a network is lost")
    data = os.urandom(5 * MiB) + b"end"
    for no_clobber in (False, True):
        for crc in (google_crc32c.value(data), None):
            if name_of(store) == "gcs" and no_clobber and crc is None:
                continue  # only with checksums=false: then nothing tells our file from another
            meta = FileMeta("twice", len(data), version="v")
            upload = store.mpu_start("twice", {}, meta, crc is not None)
            parts = []
            for n, start, end in ((1, 0, 5 * MiB), (2, 5 * MiB, len(data))):
                part_crc = None if crc is None else google_crc32c.value(data[start:end])
                etag = store.mpu_part("twice", upload, n, start, data[start:end], part_crc)
                parts.append((n, etag, end - start, part_crc))
            for _ in range(2):
                store.mpu_complete("twice", upload, parts, {}, meta, crc, no_clobber)
            assert store.read("twice", 0, None, None)[0] == data
            put(store, "twice", b"another's")
            with pytest.raises(Exception) as err:
                store.mpu_complete("twice", upload, parts, {}, meta, crc, no_clobber)
            # moto fails here with a 500; tests/unit/test_completing.py has S3's own replies
            assert store.classify(err.value).kind in (Kind.EXISTS, Kind.NOT_FOUND) or (
                name_of(store) == "s3" and os.environ.get("RAYFERRY_TEST_S3_ENDPOINT"))
            assert store.read("twice", 0, None, None)[0] == b"another's"
            store.delete({"twice": None})


@every("multipart")
def test_abort_leaves_nothing(store: Backend) -> None:
    meta = FileMeta("ab", 6 * MiB)
    upload = store.mpu_start("ab", {}, meta, False)
    store.mpu_part("ab", upload, 1, 0, os.urandom(6 * MiB), None)
    store.mpu_abort("ab", upload)
    assert store.head("ab") is None


@every("copy")
def test_server_side_copy(store: Backend) -> None:
    other = open_backend(Spec(store.spec.uri + "-copy", store.spec.options))
    other.mkdir("")
    data = os.urandom(11 * MiB)
    meta = put(store, "c", data)
    try:
        other.copy(store, "c", meta, False)
        assert other.read("c", 0, None, None)[0] == data
        if other.caps.copy_part and "multipart" in CAPS[name_of(store)]:
            other.delete({"c": None})
            upload = other.mpu_start("c", {}, meta, False)
            first = other.copy_part(store, "c", upload, 1, 0, 6 * MiB, meta.version)
            second = other.copy_part(store, "c", upload, 2, 6 * MiB, len(data), meta.version)
            other.mpu_complete("c", upload, ((1, first, 6 * MiB, None),
                                             (2, second, len(data) - 6 * MiB, None)),
                               {}, meta, None, False)
            assert other.read("c", 0, None, None)[0] == data
    finally:
        wipe(other)


def name_of(store: Backend) -> str:
    scheme = store.endpoint.split("://", 1)[0]
    return {"file": "posix", "s3": "s3", "gs": "gcs", "az": "azure"}.get(scheme, "sftp")


@every("copy")
def test_a_part_is_copied_from_the_version_asked_for(store: Backend, tmp_path: Path) -> None:
    if not store.caps.copy_part or "multipart" not in CAPS[name_of(store)]:
        pytest.skip("copies whole files only")
    other = open_backend(spec_for(name_of(store), tmp_path, uuid.uuid4().hex[:12]))
    other.mkdir("")
    old = put(store, "c", os.urandom(6 * MiB))
    put(store, "c", os.urandom(6 * MiB))
    upload = other.mpu_start("c", {}, old, False)
    with pytest.raises(Exception) as err:
        other.copy_part(store, "c", upload, 1, 0, 6 * MiB, old.version)
    assert store.classify(err.value).kind is Kind.PRECONDITION
    other.mpu_abort("c", upload)


@every("seekable")
def test_ranged_listing(store: Backend) -> None:
    for i in range(10):
        put(store, f"k{i}", b"x")
    keys = [f.rel for f in store.list_range("", None, 100)[0]]
    assert keys == [f"k{i}" for i in range(10)]
    assert [f.rel for f in store.list_range("k3", "k6", 100)[0]] == ["k4", "k5", "k6"]
    page, more = store.list_range("", None, 4)
    assert len(page) == 4 and more


@every("seekable")
def test_the_folders_past_a_key_are_named(store: Backend) -> None:
    """Where a listing splits the rest of a range: the folders whose names sort after a key.
    Not the folder that holds the key, though a/0/y in it sorts after a/0/x: S3 and both local
    servers leave it out, and GCS, whose start_offset takes it in, has it dropped."""
    for key in ("a/0/x", "a/0/y", "a/1/x", "a/2/x", "b/0/x", "c"):
        put(store, key, b"x")
    folders = cast(Any, store).folders_after  # only stores listed by range have it
    assert folders("a", "a/0/x") == ["a/1/", "a/2/"]
    assert folders("a", "a/1/x") == ["a/2/"]
    assert folders("", "a/1/x") == ["b/"]
    assert folders("b", "b/0/x") == []


@every()
def test_a_folder_can_be_listed_in_parts(store: Backend) -> None:
    if name_of(store) == "gcs":
        pytest.skip("is never walked")
    names = [f"dir/{i}" for i in range(7)]
    for rel in names:
        put(store, rel, b"x")
    put(store, "dir/sub/f", b"x")
    todo, seen = [()], list[str]()
    for _ in range(10):
        if todo:
            files, dirs, more = store.list_some("dir", todo.pop(), 2)
            seen += [f.rel for f in files] + dirs
            todo += more
    assert not todo and sorted(seen) == [*names, "dir/sub"]


@every()
def test_a_walk_takes_in_names_with_empty_parts(store: Backend) -> None:
    """On Azure and S3 Express, "a//b/2" made the folder "a" its own subfolder, and the walk
    never ended."""
    if store.caps.dirs or name_of(store) == "gcs":
        pytest.skip("cannot hold such names, or is never walked")
    names = ["/c", "a/1", "a//b/2"]
    for rel in names:
        put(store, rel, b"x")
    todo, seen = [""], list[str]()
    for _ in range(10):
        if todo:
            files, dirs = store.list_dir(todo.pop())
            seen += [f.rel for f in files]
            todo += dirs
    assert not todo and sorted(seen) == sorted(names)


@every()
def test_delete_in_batches(store: Backend) -> None:
    for i in range(5):
        put(store, f"d{i}", b"x")
    kept = store.delete(dict.fromkeys([f"d{i}" for i in range(5)] + ["never-existed"]))
    assert kept == {}
    assert all(store.head(f"d{i}") is None for i in range(5))


@every("deletes")
def test_delete_keeps_what_has_changed_since(store: Backend) -> None:
    """A move deletes the source it copied, not a newer file written under that name."""
    old = {rel: put(store, rel, b"old").version for rel in ("same", "new", "gone")}
    assert all(old.values())
    put(store, "new", b"newer")
    store.delete({"gone": None})
    kept = store.delete(old)
    assert list(kept) == ["new"] and CHANGED in kept["new"]
    assert store.head("same") is None and store.read("new", 0, None, None)[0] == b"newer"
    assert [f.rel for f in store.list_dir("")[0]] == ["new"]  # and no temporary names


@every("versions")
def test_listings_and_heads_agree_on_the_version(store: Backend) -> None:
    put(store, "v", b"x")
    [listed], head = store.list_dir("")[0], store.head("v")
    assert head is not None and listed.version == head.version


@every()
def test_a_sync_knows_what_any_store_lacks(store: Backend) -> None:
    """Asked name by name, whatever a listing shows: a folder is no file, a missing one no error."""
    for rel in ("a", "b/c", "b/e/f", "z"):
        put(store, rel, b"x")
    asked = ["a", "a.", "b", "b/c", "b/d", "b/e", "b/e/f", "b/e/g/h", "no/such", "z", "zz"]
    for fold in (False, True):
        gone, unsure = lacking(store, asked, fold)
        assert sorted(gone) == ["a.", "b", "b/d", "b/e", "b/e/g/h", "no/such", "zz"]
        assert not unsure
    still_there(store, store)
    for rel in ("a", "b/c", "b/e/f", "z"):
        store.delete({rel: None})
    with pytest.raises(RootLost):
        still_there(replaced(store, "nothing/here"), store)


@every()
def test_the_look_before_a_run_finds_files(store: Backend) -> None:
    """Preflight reads one of these on every node."""
    assert store.peek() == []
    put(store, "a", b"x")
    if store.network:  # on a disk, that it can be listed is all anyone needs to know
        assert "a" in [f.rel for f in store.peek()]


@every()
def test_run_state_in_any_store(store: Backend) -> None:
    """A state directory works in every store: an interrupted run's open uploads are found
    again, and a rerun without failures removes the earlier run's list."""
    where = replace(store.spec, uri=f"{store.spec.uri}/state")
    first = State(where, "src", "dst", {})
    assert first.read_json("profile.json") is None
    first.upload_opened("big", "u1", 10, None, ())
    first.flush(100.0)
    first.write_table("failures.parquet", [{"rel": "x", "outcome": "failed"}])
    again = State(where, "src", "dst", {})
    assert again.resumed and again.uploads["big"]["upload_id"] == "u1"
    assert store.head("state/failures.parquet") is not None
    again.write_table("failures.parquet", [])
    assert store.head("state/failures.parquet") is None
    again.finish({"files": 1}, complete=True)
    assert again.read_json("summary.json") == {"files": 1}
    assert not State(where, "src", "dst", {}).resumed
