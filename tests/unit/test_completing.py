"""Completing a multipart upload when the reply was lost, or when someone else got there first."""

import hashlib
from types import SimpleNamespace
from typing import Any, cast

import pytest
from azure.core.exceptions import HttpResponseError
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from rayferry.backends.azure import Azure
from rayferry.backends.base import ChecksumMismatch, b64crc
from rayferry.backends.gcs import GCS, GCSHTTPError
from rayferry.backends.s3 import S3
from rayferry.meta import FileMeta, Kind, Spec

SIZE, CRC, BAD = 9, 1234, 999
META = FileMeta("f", SIZE)
PARTS = [(1, '"e1"', SIZE, CRC)]


class Bucket(GCS):
    """GCS with one object, at `now`, and a reply to each completion."""

    def __init__(self, now: FileMeta | None, *, reply: int | None = CRC, gone: bool = False,
                 header: bool = True) -> None:
        super().__init__(Spec("gs://b/p", (("anonymous", "true"), ("endpoint", "http://gcs"))))
        self.now, self.reply, self.gone, self.header = now, reply, gone, header
        self.sent: list[tuple[str, dict[str, str]]] = []
        self.removed: list[dict[str, str | None]] = []

    def head(self, rel: str) -> FileMeta | None:
        return self.now

    def _request(self, method: str, url: str, **kw: Any) -> Any:
        self.sent.append((method, kw.get("headers") or {}))
        if method == "POST":
            if self.gone:
                raise GCSHTTPError(404, "NoSuchUpload", {})
            self.now = FileMeta("f", SIZE, version="7", crc32c=self.reply)
        hashes = f"crc32c={b64crc(self.reply or 0)},md5=AAAA=="
        return SimpleNamespace(headers={"x-goog-hash": hashes} if self.header else {})

    def delete(self, old: Any) -> dict[str, str]:
        self.removed.append(dict(old))
        return {}

    def complete(self, crc: int | None = CRC, no_clobber: bool = False) -> None:
        self.mpu_complete("f", "u", PARTS, {}, META, crc, no_clobber)


OURS = FileMeta("f", SIZE, version="7", crc32c=CRC)
OTHER = FileMeta("f", SIZE, version="8", crc32c=BAD)


def test_no_precondition_is_sent_because_gcs_refuses_it() -> None:
    """Every file of 256 MiB or more failed with --overwrite never, after all its bytes."""
    store = Bucket(None)
    store.complete(no_clobber=True)
    assert store.sent == [("POST", {})]


def test_an_object_already_there_is_kept() -> None:
    for crc in (CRC, None):  # without a checksum nothing shows that it is ours
        store = Bucket(OTHER)
        with pytest.raises(FileExistsError):
            store.complete(crc, no_clobber=True)
        assert store.sent == [] and store.removed == []


def test_our_own_object_is_not_in_the_way() -> None:
    store = Bucket(OURS)
    store.complete(no_clobber=True)
    assert [method for method, _ in store.sent] == ["DELETE"]  # the upload, if it is there


def test_a_missing_upload_is_done_if_its_object_is_there() -> None:
    Bucket(OURS, gone=True).complete()
    for store, crc in ((Bucket(OTHER, gone=True), CRC), (Bucket(None, gone=True), CRC),
                       (Bucket(OURS, gone=True), None)):
        with pytest.raises(GCSHTTPError):
            store.complete(crc)


def test_a_damaged_object_is_deleted_only_if_it_is_ours() -> None:
    """It looked the object up by name, and deleted whatever was there with another checksum."""
    store = Bucket(None, reply=BAD)
    with pytest.raises(ChecksumMismatch):
        store.complete()
    assert store.removed == [{"f": "7"}]

    class Overwritten(Bucket):
        def _request(self, method: str, url: str, **kw: Any) -> Any:
            resp = super()._request(method, url, **kw)
            self.now = FileMeta("f", 3, version="9", crc32c=5)
            return resp

    store = Overwritten(None, reply=BAD)
    with pytest.raises(ChecksumMismatch):
        store.complete()
    assert store.removed == []
    store = Overwritten(None)  # ours was right: that another replaced it is not our failure
    store.complete()
    assert store.removed == []


def test_a_server_that_sends_no_hash_is_asked_for_the_object() -> None:
    Bucket(None, header=False).complete()
    store = Bucket(None, reply=BAD, header=False)
    with pytest.raises(ChecksumMismatch):
        store.complete()
    assert store.removed == []


def test_a_damaged_object_that_stays_is_a_failure_not_a_skip() -> None:
    """With --overwrite never, a retry takes whatever is there for someone else's."""
    class Forbidden(Bucket):
        def delete(self, old: Any) -> dict[str, str]:
            return {"f": "Forbidden: no"}

    class Dropped(Bucket):
        def delete(self, old: Any) -> dict[str, str]:
            raise ConnectionError

    for store in (Bucket(None, reply=BAD, header=False), Forbidden(None, reply=BAD),
                  Dropped(None, reply=BAD)):
        with pytest.raises(RuntimeError) as err:
            store.complete(no_clobber=True)
        assert store.classify(err.value).kind is Kind.PERMANENT


MD5S = [hashlib.md5(part).digest() for part in (b"one", b"two")]
ETAG = f'"{hashlib.md5(b"".join(MD5S)).hexdigest()}-2"'


@pytest.mark.parametrize(("there", "crc", "ours"), [
    ({"ETag": ETAG}, None, True),
    ({"ETag": '"kms"', "ChecksumCRC32C": b64crc(CRC)}, CRC, True),  # its ETags are not MD5s
    ({"ETag": '"kms"', "ChecksumCRC32C": b64crc(BAD)}, CRC, False),
    ({"ETag": ETAG, "ContentLength": SIZE + 1}, None, False),
    ({"ETag": '"someone-else"'}, CRC, False),
    (None, CRC, False)])
@pytest.mark.parametrize(("code", "no_clobber"), [
    ("NoSuchUpload", False), ("PreconditionFailed", True)])
def test_s3_knows_its_own_object(monkeypatch: pytest.MonkeyPatch, there: dict[str, Any] | None,
                                 crc: int | None, ours: bool, code: str,
                                 no_clobber: bool) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    store = S3(Spec("s3://b/p", (("region", "us-east-1"),)))
    parts = [(2, f'"{MD5S[1].hex()}"', 4, 2), (1, f'"{MD5S[0].hex()}"', 5, 1)]
    with Stubber(store.client) as stub:
        stub.add_client_error("complete_multipart_upload", code)
        if there is None:
            stub.add_client_error("head_object", "404")
        else:
            stub.add_response("head_object", {"ContentLength": SIZE, **there})
        if ours:
            stub.add_client_error("abort_multipart_upload", "NoSuchUpload")
            store.mpu_complete("f", "u", parts, {}, META, crc, no_clobber)
        else:
            store.head = lambda rel: META if there else None  # type: ignore[method-assign]
            with pytest.raises(Exception) as err:
                store.mpu_complete("f", "u", parts, {}, META, crc, no_clobber)
            assert isinstance(err.value, FileExistsError) is (no_clobber and there is not None)
            assert isinstance(err.value, ClientError) is (not no_clobber)
        stub.assert_no_pending_responses()


def test_azure_blocks_that_have_expired_are_sent_again() -> None:
    """Resuming after a week failed the file for good."""
    exc = HttpResponseError("The specified block list is invalid.")
    exc.status_code, exc.error_code = 400, "InvalidBlockList"  # type: ignore[attr-defined]
    assert object.__new__(Azure).classify(exc).kind is Kind.NOT_FOUND


def test_gcs_names_only_the_folders_past_a_key() -> None:
    """GCS's start_offset includes the folder that holds the key, a/0/ for a/0/x, where S3's
    StartAfter leaves it out. fake-gcs-server leaves it out too, so only real GCS showed it."""
    store = GCS(Spec("gs://b/p", (("anonymous", "true"), ("endpoint", "http://gcs"))))
    page = SimpleNamespace(prefixes={"p/a/0/", "p/a/1/", "p/a/2/"})
    store.client = cast(Any, SimpleNamespace(list_blobs=lambda *a, **k: SimpleNamespace(
        pages=iter([page]))))
    assert store.folders_after("a", "a/0/x") == ["a/1/", "a/2/"]
