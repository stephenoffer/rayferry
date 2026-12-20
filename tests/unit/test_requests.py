"""What is sent to each store: who pays, who owns, which identity, and which checksums."""

import base64
import hashlib
import io
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import google_crc32c
import pytest
import requests
from azure.storage.blob import BlobClient, StandardBlobTier
from botocore.awsrequest import AWSResponse
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import Stubber
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage
from requests.adapters import HTTPAdapter

from rayferry.backends import gcs, s3
from rayferry.backends.azure import Azure
from rayferry.backends.base import Backend, b64crc
from rayferry.backends.gcs import GCS
from rayferry.backends.posixfs import Posix
from rayferry.backends.s3 import S3
from rayferry.meta import FileMeta, Kind, Spec
from rayferry.pipe import Pipe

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


def test_a_folder_marker_for_the_root_is_not_a_file() -> None:
    """The console makes an object named "p/" for a folder p. It was listed as a file with no
    name: a copy to a disk reported it and exited 1, and one to a bucket wrote to a wrong key."""
    store = S3(Spec("s3://b/p", (REGION,)))
    asked = {"Bucket": "b", "Prefix": "p/", "OptionalObjectAttributes": ["RestoreStatus"]}
    with Stubber(store.client) as stub:
        stub.add_response("list_objects_v2", {"IsTruncated": False}, {**asked, "StartAfter": "p/"})
        stub.add_response("list_objects_v2", {"IsTruncated": False}, {**asked, "StartAfter": "p/a"})
        assert store.list_range("", None, 10) == ([], False)
        assert store.list_range("a", None, 10) == ([], False)


def test_an_archived_object_is_copied_while_it_is_restored() -> None:
    store, soon = bucket("b"), datetime.now(UTC) + timedelta(days=1)
    told = {"none": None, "under way": {"IsRestoreInProgress": True},
            "ready": {"IsRestoreInProgress": False, "RestoreExpiryDate": soon}}
    objects = [{"Key": k, "Size": 1, "ETag": '"e"', "LastModified": soon, "StorageClass": "GLACIER",
                **({"RestoreStatus": v} if v else {})} for k, v in told.items()]
    with Stubber(store.client) as stub:
        stub.add_response("list_objects_v2", {"IsTruncated": False, "Contents": objects})
        assert {f.rel: f.special for f in store.list_range("", None, 10)[0]} == {
            "none": "archived", "under way": "archived", "ready": ""}
        for header, special in ((None, "archived"), ('ongoing-request="true"', "archived"),
                                ('ongoing-request="false", expiry-date="..."', "")):
            stub.add_response("head_object", {
                "ContentLength": 1, "ETag": '"e"', "LastModified": soon, "StorageClass": "GLACIER",
                **({"Restore": header} if header else {})})
            found = store.head("f")
            assert found is not None and found.special == special


def test_other_stores_are_not_asked_about_restores() -> None:
    for store in (bucket("b", ("endpoint_url", "http://ceph")), bucket("b--use1-az4--x-s3")):
        assert "OptionalObjectAttributes" not in store.list_kw


def test_a_store_without_conditional_writes_is_looked_at_first() -> None:
    """With conditional=false, --overwrite never replaced whatever had turned up since the
    listing, and did not say so."""
    src, dst = bucket("s"), bucket("d", ("conditional", "false"))
    writes = {"put_object": lambda: dst.write("f", b"12345", {}, F, True, None),
              "copy_object": lambda: dst.copy(src, "f", F, True),
              "complete_multipart_upload": lambda: dst.mpu_complete(
                  "f", "u", [(1, '"01"', 5, None)], {}, F, None, True)}
    for method, write in writes.items():
        with Stubber(dst.client) as stub:
            stub.add_client_error("head_object", "404")
            stub.add_response(method, {})
            write()
            sent = {"ContentLength": 5, "ETag": '"2"', "LastModified": datetime.now(UTC)}
            stub.add_response("head_object", sent)  # there now, and not what we made
            if method.startswith("complete"):
                stub.add_response("head_object", sent)
            with pytest.raises(FileExistsError):
                write()
            stub.assert_no_pending_responses()


@pytest.fixture
def azure_copies(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    copies: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(BlobClient, "upload_blob_from_url",
                        lambda self, url, **kw: copies.append((url, kw)))
    monkeypatch.setenv("SAS", "?sv=1&sig=abc")
    return copies


def test_a_sas_token_is_in_an_address_once(azure_copies: list[Any]) -> None:
    """The SDK puts it there, and we did so again: Azure then refuses the signature."""
    store = Azure(Spec("az://c/p", (("account", "acct"), ("sas_token_env", "SAS"))))
    store.copy(store, "a?b", F, False)
    [(url, _)] = azure_copies
    assert url == "https://acct.blob.core.windows.net/c/p/a%3Fb?sv=1&sig=abc"


def test_a_tier_is_set_as_the_sdk_takes_it(azure_copies: list[Any]) -> None:
    """It takes an enum's member and no string: with any tier, every write failed. And copies
    inside an account went to the account's own."""
    options = (("account", "acct"), ("sas_token_env", "SAS"))
    store = Azure(Spec("az://c/p", (*options, ("tier", "cool"))))
    store.copy(store, "f", F, False)
    assert azure_copies[0][1]["standard_blob_tier"] is StandardBlobTier.COOL
    assert store.tier == {"standard_blob_tier": StandardBlobTier.COOL}
    with pytest.raises(ValueError, match="tier must be one of"):
        Azure(Spec("az://c/p", (*options, ("tier", "lukewarm"))))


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
    one could start. AWS gets what botocore sends, in the batch only undelete sends it: a
    delete there is a request a key."""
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
    asked = store.undelete({"a": "1", "b": "2"}) if aws else store.delete({"a": None, "b": None})
    assert asked == {}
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


def piped_put(monkeypatch: pytest.MonkeyPatch, data: bytes, crc: int | None,
              keep: bool) -> tuple[dict[str, str], bytes]:
    """Send data through a pipe to a bucket, as a worker does: the headers S3 got, and the
    body. Credentials are set first: a client takes them when it is made."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    store, sent = bucket("b"), list[tuple[Any, bytes]]()

    def answer(request: Any, **_: Any) -> AWSResponse:
        sent.append((request, request.body.read()))
        raw = SimpleNamespace(stream=lambda *a, **k: iter([b""]))
        return AWSResponse(request.url, 200, {"ETag": '"e"'}, raw)

    store.client.meta.events.register("before-send.s3.PutObject", answer)
    pipe = Pipe(len(data), crc=keep)
    pipe.put(data)
    pipe.end()
    store.write_from("f", pipe, {}, F, False, crc)
    request, body = sent[0]  # awscrt's signer gives names in lower case, and values as bytes
    return {k.lower(): v.decode() if isinstance(v, bytes) else v
            for k, v in request.headers.items()}, body


def test_a_piped_upload_goes_to_the_buckets_region_whole(monkeypatch: pytest.MonkeyPatch,
                                                         ) -> None:
    """A new client's first write to a bucket in another region is sent again, there: the
    store says so before it takes the body, which may then start over. 8 of 4,209 files of a
    copy within us-west-2 failed, each the first a worker wrote, as their bodies could not."""
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    store, data, sent = bucket("b"), b"piped" * 1000, list[tuple[str, bytes]]()

    def answer(request: Any, **_: Any) -> AWSResponse:
        if not sent:  # as after Expect: 100-continue, before the body
            sent.append((request.url, b""))
            error = (b"<Error><Code>PermanentRedirect</Code><Message>m</Message>"
                     b"<Endpoint>b.s3.us-west-2.amazonaws.com</Endpoint></Error>")
            return AWSResponse(request.url, 301, {"x-amz-bucket-region": "us-west-2"},
                               SimpleNamespace(stream=lambda *a, **k: iter([error])))
        sent.append((request.url, request.body.read()))
        return AWSResponse(request.url, 200, {"ETag": '"e"'},
                           SimpleNamespace(stream=lambda *a, **k: iter([b""])))

    store.client.meta.events.register("before-send.s3.PutObject", answer)
    pipe = Pipe(len(data), crc=True)
    pipe.put(data)
    pipe.end()
    store.write_from("f", pipe, {}, F, False, google_crc32c.value(data))
    assert [("us-west-2" in url, body) for url, body in sent] == [(False, b""), (True, data)]


def test_a_piped_upload_is_sent_as_it_is_read_unsigned_and_checked(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A body that arrives as it is sent cannot be read twice, once to sign it; over TLS S3
    takes it unsigned, and checks the CRC32C sent with it."""
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    data = b"piped" * 1000
    headers, body = piped_put(monkeypatch, data, google_crc32c.value(data), True)
    assert body == data and headers["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"
    assert headers["x-amz-checksum-crc32c"] == b64crc(google_crc32c.value(data))


def slowed(monkeypatch: pytest.MonkeyPatch) -> tuple[S3, list[Any]]:
    """A bucket whose every upload S3 asks to slow down, once it has the body; and the
    requests it got."""
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    store, got = bucket("b"), list[Any]()

    def answer(request: Any, **_: Any) -> AWSResponse:
        got.append(request)
        if hasattr(request.body, "read"):
            request.body.read()
        error = b"<Error><Code>SlowDown</Code><Message>Reduce your request rate.</Message></Error>"
        return AWSResponse(request.url, 503, {},
                           SimpleNamespace(stream=lambda *a, **k: iter([error])))

    store.client.meta.events.register("before-send.s3.PutObject", answer)
    return store, got


def test_a_throttle_comes_back_from_the_one_request_sent(monkeypatch: pytest.MonkeyPatch,
                                                         ) -> None:
    """Rayferry owns retries, and slows the whole cluster for a throttle. botocore's
    max_attempts counts retries: set to 1, it sent each request again after its own wait, and
    a throttle that the second one met as well was all Rayferry heard."""
    store, got = slowed(monkeypatch)
    with pytest.raises(ClientError) as err:
        store.write("f", b"data", {}, F, False, None)
    assert len(got) == 1 and store.classify(err.value).kind is Kind.THROTTLED


def test_a_throttled_piped_upload_says_it_was_throttled(monkeypatch: pytest.MonkeyPatch,
                                                        ) -> None:
    """botocore's second try of a piped upload could not rewind its body. On eight nodes
    hundreds of uploads that S3 had asked to slow down failed as UnseekableStreamError, which
    counts against the node: breakers paused nodes, and each file was read and sent again."""
    store, got = slowed(monkeypatch)
    data = b"piped" * 1000
    pipe = Pipe(len(data), crc=True)
    pipe.put(data)
    pipe.end()
    with pytest.raises(ClientError) as err:
        store.write_from("f", pipe, {}, F, False, google_crc32c.value(data))
    assert len(got) == 1 and store.classify(err.value).kind is Kind.THROTTLED


def test_a_piped_upload_works_out_its_checksum_as_it_goes(monkeypatch: pytest.MonkeyPatch,
                                                          ) -> None:
    """Where the CRC32C is known only once the read is over, it comes after the bytes."""
    pytest.importorskip("awscrt")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    data = b"piped" * 1000
    headers, body = piped_put(monkeypatch, data, None, True)
    assert headers["x-amz-trailer"] == "x-amz-checksum-crc32c"
    assert data in body and f"x-amz-checksum-crc32c:{b64crc(google_crc32c.value(data))}" in (
        body.decode("latin-1"))


def test_only_a_store_that_can_take_a_body_as_it_is_read_is_piped_to(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Over plain HTTP the payload is signed, and botocore works out a CRC32C as it sends only
    with awscrt: without it, a store that checks one gets the file whole, as before."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.setattr(s3, "HAS_CRT", False)
    assert not bucket("b").caps.pipe_to
    assert bucket("b", ("checksums", "false")).caps.pipe_to
    plain = bucket("b", ("checksums", "false"), ("endpoint_url", "http://store.test"))
    assert plain.caps.pipe_from and not plain.caps.pipe_to
    monkeypatch.setattr(s3, "HAS_CRT", True)
    assert bucket("b").caps.pipe_to
