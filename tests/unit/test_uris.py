"""Which bucket, prefix and credentials a store URI means."""

import base64
from typing import Any

import pytest
from azure.core.exceptions import ServiceRequestError
from botocore import UNSIGNED
from botocore.stub import Stubber

from rayferry import _with_region
from rayferry.backends import open_backend
from rayferry.backends.azure import Azure
from rayferry.backends.s3 import S3
from rayferry.meta import Spec
from rayferry.plan import make_route


def test_anonymous_s3_uri_reads_a_public_bucket_unsigned() -> None:
    public = S3(Spec("s3://anonymous@ray-example-data/imagenet"))
    assert (public.bucket, public.prefix) == ("ray-example-data", "imagenet")
    assert public.endpoint == "s3://ray-example-data"
    assert public.client.meta.config.signature_version is UNSIGNED
    by_option = S3(Spec("s3://ray-example-data/imagenet", (("anonymous", "true"),)))
    assert by_option.client.meta.config.signature_version is UNSIGNED

    mine = S3(Spec("s3://my-bucket/data"))
    assert mine.bucket == "my-bucket" and not mine.anonymous
    assert mine.client.meta.config.signature_version is not UNSIGNED
    # Our identity's access to a public bucket is unchecked, so copies from it are streamed.
    assert not mine.can_copy_from(public) and mine.can_copy_from(S3(Spec("s3://other/x")))


def placed(name: str, region: str | None, refused: bool = False) -> S3:
    """A bucket whose HEAD says where it is, or says nothing."""
    store = S3(Spec(f"s3://{name}/x"))
    meta = {"HTTPHeaders": {"x-amz-bucket-region": region} if region else {}}
    stub = Stubber(store.client)
    if refused:  # a HEAD it may not make still says where
        stub.add_client_error("head_bucket", "403", http_status_code=403, response_meta=meta)
    else:
        stub.add_response("head_bucket", {"ResponseMetadata": meta}, {"Bucket": name})
    stub.activate()
    return store


def test_buckets_in_two_regions_are_streamed_between_unless_told_otherwise() -> None:
    """S3 made a copy of 50 GB from us-west-2 to us-east-1 in 138 s, where one node streamed it
    in 79. A small node, or a cluster that pays per GB to leave its region, may still want S3's."""
    west, east = placed("w", "us-west-2"), placed("e", "us-east-1", refused=True)
    near, unknown = placed("n", "us-west-2"), placed("u", None)
    assert not make_route(west, east, False, "auto").copy
    assert make_route(west, east, False, "always").copy
    assert not make_route(west, near, False, "never").copy
    assert make_route(west, near, False, "auto").copy
    assert make_route(east, unknown, False, "auto").copy  # where nothing says, S3 copies


def test_workers_are_told_where_a_bucket_is() -> None:
    """Their clients are made from the options, and the driver's AWS_REGION is not in their
    environment. A client that did not know the region sent its first request to us-east-1,
    and botocore sent it again to the bucket's: a piped upload cannot be, and on eight nodes
    783 uploads a run failed so. The driver asks once; a region given, or a store not on AWS,
    is not asked about."""
    assert _with_region(placed("w", "us-west-2"), (("a", "b"),)) == (
        ("a", "b"), ("region", "us-west-2"))
    assert _with_region(placed("e", "us-east-1", refused=True), ()) == (("region", "us-east-1"),)
    assert _with_region(placed("u", None), (("a", "b"),)) == (("a", "b"),)  # nothing says
    given = S3(Spec("s3://g/x", (("region", "eu-west-1"),)))
    other = S3(Spec("s3://m/x", (("endpoint_url", "http://minio.test:9000"),)))
    point = S3(Spec("s3://arn:aws:s3:us-west-2:123456789012:accesspoint/mine/a"))
    for store in (given, other, point):
        assert store.region_to_tell() is None and "bucket_region" not in vars(store)
    assert _with_region(given, given.spec.options) == given.spec.options


@pytest.mark.parametrize(("uri", "bucket", "prefix"), [
    ("s3://arn:aws:s3:us-west-2:123456789012:accesspoint/mine/a/b",
     "arn:aws:s3:us-west-2:123456789012:accesspoint/mine", "a/b"),
    ("s3://arn:aws:s3:us-west-2:123456789012:accesspoint:mine",
     "arn:aws:s3:us-west-2:123456789012:accesspoint:mine", ""),
    ("s3://arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-1/accesspoint/mine/a",
     "arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-1/accesspoint/mine", "a"),
])
def test_an_access_point_is_named_by_its_arn(uri: str, bucket: str, prefix: str) -> None:
    """The name after the slash was taken for a folder in a bucket called "...:accesspoint"."""
    store = S3(Spec(uri, (("region", "us-west-2"),)))
    assert (store.bucket, store.prefix) == (bucket, prefix)


def test_another_kind_of_arn_is_refused() -> None:
    with pytest.raises(ValueError, match="access point"):
        S3(Spec("s3://arn:aws:s3:::my-bucket/data", (("region", "us-west-2"),)))


@pytest.fixture
def key(monkeypatch: pytest.MonkeyPatch) -> tuple[str, str]:
    monkeypatch.setenv("AZ_KEY", base64.b64encode(b"key").decode())
    return "account_key_env", "AZ_KEY"


@pytest.mark.parametrize(("uri", "host", "endpoint"), [
    ("abfss://c@acct.dfs.core.windows.net/a/b", "acct.blob.core.windows.net", "az://acct/c"),
    ("abfss://c@acct.dfs.core.usgovcloudapi.net/a/b", "acct.blob.core.usgovcloudapi.net",
     "az://acct.blob.core.usgovcloudapi.net/c"),
    ("https://acct.blob.core.chinacloudapi.cn/c/a/b", "acct.blob.core.chinacloudapi.cn",
     "az://acct.blob.core.chinacloudapi.cn/c"),
    ("https://acct.z01.blob.storage.azure.net/c/a/b", "acct.z01.blob.storage.azure.net",
     "az://acct.z01.blob.storage.azure.net/c"),
])
def test_azure_keeps_the_cloud_that_was_named(key: tuple[str, str], uri: str, host: str,
                                              endpoint: str) -> None:
    """Every abfss:// address went to the public cloud, whatever host it gave."""
    store = open_backend(Spec(uri, (key,)))
    assert isinstance(store, Azure)
    assert (store.host, store.endpoint, store.prefix) == (host, endpoint, "a/b")
    assert store.account == "acct"


def test_an_azure_key_works_wherever_the_account_is(
        key: tuple[str, str], monkeypatch: pytest.MonkeyPatch) -> None:
    """The SDK looks for the account's name in the address, and finds it only in the usual ones."""
    private = Azure(Spec("az://c", (key, ("account", "acct"), ("account_url", "https://in.house"))))
    assert (private.account, private.host) == ("acct", "in.house")
    emulator = Azure(Spec("az://c", (key, ("account_url", "http://127.0.0.1:10000/devacct"))))
    assert emulator.account == "devacct"
    monkeypatch.setenv("AZ_CONN", "AccountName=acct;AccountKey=a2V5;"
                                  "BlobEndpoint=https://acct.z01.blob.storage.azure.net")
    assert Azure(Spec("az://c", (("connection_string_env", "AZ_CONN"),))).account == "acct"


@pytest.mark.parametrize("cloud", ["windows.net", "usgovcloudapi.net"])
def test_an_azure_accounts_other_hosts_are_the_same_place(key: tuple[str, str], cloud: str) -> None:
    """The second address reads a replica of the same files: a sync from there to the account
    itself took it for another place, and its source's files for ones to delete."""
    hosts = [Azure(Spec(f"https://{name}.blob.core.{cloud}/c/a", (key,)))
             for name in ("acct", "acct-secondary", "acct-ipv6", "acct-secondary-dualstack")]
    assert len({store.endpoint for store in hosts}) == 1
    other = Azure(Spec(f"https://other.blob.core.{cloud}/c/a", (key,)))
    assert other.endpoint != hosts[0].endpoint


def test_one_account_name_in_two_clouds_is_two_accounts(key: tuple[str, str]) -> None:
    public, gov = (Azure(Spec(f"abfss://c@acct.dfs.core.{cloud}/p", (key,)))
                   for cloud in ("windows.net", "usgovcloudapi.net"))
    assert public.can_copy_from(public) and not gov.can_copy_from(public)


def test_a_host_that_is_not_azures_is_refused(key: tuple[str, str]) -> None:
    with pytest.raises(ValueError, match="not an Azure storage host"):
        Azure(Spec("abfss://c@acct.example.com/p", (key,)))


@pytest.mark.parametrize(("cloud", "login"), [
    ("windows.net", None), ("usgovcloudapi.net", "login.microsoftonline.us"),
    ("chinacloudapi.cn", "login.chinacloudapi.cn")])
def test_each_azure_cloud_signs_in_at_its_own_host(cloud: str, login: str | None,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    given: list[dict[str, Any]] = []

    class Credential:
        def __init__(self, **kw: Any) -> None:
            given.append(kw)

        def get_token(self, *scopes: str, **kw: Any) -> None:
            raise AssertionError("no request is made here")

    monkeypatch.setattr("azure.identity.DefaultAzureCredential", Credential)
    monkeypatch.delenv("AZURE_AUTHORITY_HOST", raising=False)
    url = ("account_url", f"https://acct.blob.core.{cloud}/")
    Azure(Spec(f"abfss://c@acct.dfs.core.{cloud}/p"))
    Azure(Spec("az://c/p", (url,)))
    assert given == [{"authority": login} if login else {}] * 2
    monkeypatch.setenv("AZURE_AUTHORITY_HOST", "login.example")
    Azure(Spec("az://c/p", (url,)))
    assert given[2] == {}


@pytest.mark.parametrize("uri", [
    "https://acct.blob.core.windows.net/c/p?sv=1&sig=TOPSECRET",
    "https://acct.blob.core.windows.net?sv=1&sig=TOPSECRET",
    "abfss://c@acct.dfs.core.windows.net/p?sv=1&sig=TOPSECRET",
    "abfss://c@acct.dfs.core.windows.net?sv=1&sig=TOPSECRET",
    "az://c/p?sig=TOPSECRET&sv=1",
])
def test_a_sas_token_in_the_address_is_refused_and_not_repeated(uri: str) -> None:
    """It became part of every blob's name, and so of the logs and the state directory."""
    with pytest.raises(ValueError, match="sas_token_env") as err:
        open_backend(Spec(uri))
    assert "TOPSECRET" not in str(err.value)


def test_a_question_mark_alone_is_an_ordinary_name(key: tuple[str, str]) -> None:
    assert Azure(Spec("az://c/what?", (key, ("account", "a")))).prefix == "what?"


def test_a_connection_error_does_not_quote_the_sas_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SAS", "sv=2024-01-01&se=2030-01-01&sig=TOPSECRET%3D")
    store = Azure(Spec("az://c/p", (("account_url", "http://127.0.0.1:1/acct"),
                                    ("sas_token_env", "SAS"))))
    with pytest.raises(ServiceRequestError, match="sig=") as err:
        store.head("f")
    assert "TOPSECRET" not in str(err.value) and store.classify(err.value).retryable
