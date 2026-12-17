"""What is sent to each store: who pays, who owns, which identity, and which checksums."""

import base64
import hashlib
import io
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import requests
from botocore.awsrequest import AWSResponse
from botocore.response import StreamingBody
from botocore.stub import Stubber
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage
from requests.adapters import HTTPAdapter

from rayferry.backends import gcs, s3
from rayferry.backends.base import Backend
from rayferry.backends.gcs import GCS
from rayferry.backends.posixfs import Posix
from rayferry.backends.s3 import S3
from rayferry.meta import FileMeta, Spec

REGION = ("region", "us-east-1")
F = FileMeta("f", 5, version='"1"', attrs=(("content_type", "text/csv"), ("meta:k", "v")))


def bucket(name: str, *options: tuple[str, str]) -> S3:
    return S3(Spec(f"s3://{name}", (REGION, *options)))


def test_a_copy_names_the_payer_and_both_owners() -> None:
    """A copy from a requester-pays bucket was refused unless the destination was one too."""
    src = bucket("s", ("requester_pays", "true"), ("bucket_owner", "222"))
    dst = bucket("d", ("bucket_owner", "111"), ("bucket_key", "true"))
    both = {"Bucket": "d", "Key": "f", "CopySource": {"Bucket": "s", "Key": "f"},
            "CopySourceIfMatch": '"1"', "RequestPayer": "requester",
            "ExpectedBucketOwner": "111", "ExpectedSourceBucketOwner": "222"}
    with Stubber(dst.client) as stub:
        stub.add_response("copy_object", {}, {
            **both, "MetadataDirective": "COPY", "BucketKeyEnabled": True})
        dst.copy(src, "f", F, False)
        stub.add_response("upload_part_copy", {"CopyPartResult": {"ETag": '"p"'}}, {
            **both, "UploadId": "u", "PartNumber": 1, "CopySourceRange": "bytes=0-4"})
        assert dst.copy_part(src, "f", "u", 1, 0, 5, '"1"') == '"p"'


def test_tags_are_read_with_a_file_and_written_with_it() -> None:
    """Tags went along in copies inside S3, and were lost when the bytes passed through a node."""
    src, dst = bucket("s", ("tags", "true")), bucket("d")
    with Stubber(src.client) as stub:
        stub.add_response("get_object", {
            "Body": StreamingBody(io.BytesIO(b"12345"), 5)})  # no TagCount: we may not see it
        stub.add_response("get_object_tagging", {"TagSet": [{"Key": "a b", "Value": "c&d"}]})
        data, attrs = src.read("f", 0, None, None)
        stub.add_response("get_object", {  # a part of a file: its tags come once, with head()
            "Body": StreamingBody(io.BytesIO(b"123"), 3), "TagCount": 1})
        src.read("f", 0, 3, None)
    assert attrs == {"tags": "a+b=c%26d"}
    with Stubber(dst.client) as stub:
        stub.add_response("put_object", {}, {
            "Bucket": "d", "Key": "f", "Body": data, "Tagging": "a+b=c%26d"})
        dst.write("f", data, attrs, F, False, None)


@pytest.mark.parametrize("aws", [True, False])
def test_a_delete_of_many_has_the_checksum_its_store_knows(
        aws: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """Stores made before S3 took CRCs refuse a list without Content-MD5, so no move or sync to
    one could start. AWS gets what botocore sends."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    store = bucket("b") if aws else bucket("b", ("endpoint_url", "http://store.test"))
    sent = []

    def answer(request: Any, **_: Any) -> AWSResponse:
        sent.append(request)
        raw = SimpleNamespace(stream=lambda *a, **k: iter([b"<DeleteResult/>"]))
        return AWSResponse(request.url, 200, {}, raw)

    store.client.meta.events.register("before-send.s3.DeleteObjects", answer)
    assert store.delete({"a": None, "b": None}) == {}
    md5 = base64.b64encode(hashlib.md5(sent[0].body).digest())
    found = sent[0].headers.get("Content-MD5")
    assert found is None if aws else (found.encode() if isinstance(found, str) else found) == md5


def test_another_role_is_taken_with_our_own_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[Any] = []

    class Fetcher:
        def __init__(self, create_client: Any, own: Any, role: str, args: dict[str, str]) -> None:
            asked.append((own.access_key, role, args))

        def fetch_credentials(self) -> dict[str, str]:
            return {"access_key": "THEIRS", "secret_key": "s", "token": "t",
                    "expiry_time": (datetime.now(UTC) + timedelta(hours=1)).isoformat()}

    monkeypatch.setattr(s3, "AssumeRoleCredentialFetcher", Fetcher)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "OURS")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    role = "arn:aws:iam::222:role/reader"
    store = bucket("b", ("role_arn", role), ("external_id", "x"))
    used = store.client._request_signer._credentials.get_frozen_credentials()
    assert used.access_key == "THEIRS"
    assert asked == [("OURS", role, {"RoleSessionName": "rayferry", "ExternalId": "x"})]
    assert not bucket("c").can_copy_from(store)  # our own identity may not read there


def test_checksums_go_with_every_write_where_the_store_is_known_to_take_them(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A bucket with Object Lock refuses a write without one, whatever --verify says."""
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    other = ("endpoint_url", "http://store.test")
    assert bucket("b").caps.always_crc and not bucket("b", ("checksums", "false")).caps.always_crc
    assert not bucket("b", other).caps.always_crc
    assert bucket("b", other, ("checksums", "true")).caps.always_crc


@pytest.fixture
def google(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Google's default credentials, and the scopes they were asked for."""
    scopes: list[Any] = []

    class Ours(AnonymousCredentials):
        pass

    def default(scopes_: Any = None, **kw: Any) -> Any:
        scopes.append(kw.get("scopes", scopes_))
        return Ours(), "our-project"

    monkeypatch.setattr(gcs.google.auth, "default", default)
    for name in ("STORAGE_EMULATOR_HOST", "API_ENDPOINT_OVERRIDE"):
        monkeypatch.delenv(name, raising=False)
    return scopes


def test_a_private_gcs_endpoint_gets_our_credentials(google: list[Any]) -> None:
    """With any endpoint set, requests went out unsigned: a private address never worked."""
    store = GCS(Spec("gs://b", (("endpoint", "https://storage-mine.p.googleapis.com"),)))
    assert type(store.session.credentials).__name__ == "Ours" and len(google) == 1


def test_a_library_setting_does_not_get_past_that(google: list[Any],
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_ENDPOINT_OVERRIDE", "http://store.test")
    with pytest.raises(ValueError, match="not https"):
        GCS(Spec("gs://b"))
    assert google == []


def test_gcs_servers_are_checked_against_the_bundle_that_was_named(
        google: list[Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """requests prefers REQUESTS_CA_BUNDLE to a session's own bundle."""
    used: list[Any] = []

    def send(self: Any, request: Any, stream: Any, timeout: Any, verify: Any, *_: Any) -> Any:
        used.append(verify)
        answer = requests.Response()
        answer.status_code, answer.request, answer.url = 200, request, request.url
        return answer

    monkeypatch.setattr(HTTPAdapter, "send", send)
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/env.pem")
    for options in ((("ca_bundle", "/mine.pem"),), ()):
        GCS(Spec("gs://b", options)).session.get("https://store.test/")
    assert used == ["/mine.pem", "/env.pem"]


def test_credentials_never_cross_the_network_in_the_clear(
        google: list[Any], monkeypatch: pytest.MonkeyPatch) -> None:
    plain = ("endpoint", "http://localhost:4443")
    with pytest.raises(ValueError, match="not https"):
        GCS(Spec("gs://b", (plain,)))
    assert google == []
    store = GCS(Spec("gs://b", (("anonymous", "true"), plain)))
    assert type(store.session.credentials) is AnonymousCredentials
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", "http://localhost:4443")  # says the same
    assert type(GCS(Spec("gs://b")).session.credentials) is AnonymousCredentials
    assert google == []


def test_gcs_can_act_as_another_account(google: list[Any]) -> None:
    store = GCS(Spec("gs://b", (("impersonate", "x@y.iam"),)))
    assert store.session.credentials.service_account_email == "x@y.iam"
    assert google == [["https://www.googleapis.com/auth/cloud-platform"]]
    assert not GCS(Spec("gs://b")).can_copy_from(store)


@pytest.mark.parametrize("option", ["storage_class", "kms_key_name"])
def test_a_rewrite_that_changes_the_class_or_key_keeps_the_rest(
        option: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """GCS keeps the source's headers only if told nothing about the new object, so these
    copies lost their content type and metadata."""
    made: list[Any] = []

    def rewrite(self: storage.Blob, source: storage.Blob, **kw: Any) -> tuple[None, int, int]:
        made.append((self.content_type, self.metadata))
        return None, 5, 5

    monkeypatch.setattr(storage.Blob, "rewrite", rewrite)
    meta = FileMeta("f", 5, version="1", attrs=F.attrs)
    plain = GCS(Spec("gs://b", (("anonymous", "true"),)))
    GCS(Spec("gs://b", (("anonymous", "true"), (option, "X")))).copy(plain, "f", meta, False)
    plain.copy(plain, "f", meta, False)
    assert made == [("text/csv", {"k": "v"}), (None, None)]


def test_a_copied_program_does_not_run_as_us(tmp_path: Path) -> None:
    """A setuid file of someone else's became a setuid file of whoever ran the copy."""
    disk: Backend = Posix(Spec(str(tmp_path)))
    disk.write("tool", b"x", {}, FileMeta("tool", 1, mode=0o6755), False, None)
    assert (tmp_path / "tool").stat().st_mode & 0o7777 == 0o755
