"""Each backend's errors map to the reaction they need: retry, slow down, skip, or stop."""

import errno
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any, cast

import dateutil.parser
import pytest
from azure.core import exceptions as az
from botocore.exceptions import (
    ClientError,
    EndpointConnectionError,
    NoCredentialsError,
    PartialCredentialsError,
)
from botocore.utils import parse_timestamp
from google.api_core import exceptions as gexc
from google.auth import exceptions as auth_exc

from rayferry.backends.azure import Azure
from rayferry.backends.base import (
    CHANGED,
    SourceChanged,
    classify_os,
    delete_each,
    http_class,
    retry_after,
)
from rayferry.backends.fsspec_ import Fsspec
from rayferry.backends.gcs import GCS
from rayferry.backends.posixfs import Posix
from rayferry.backends.s3 import S3, _patient_session, _timestamp
from rayferry.meta import Kind, Scope

T, TH, NF, PRE, EX, P = (Kind.TRANSIENT, Kind.THROTTLED, Kind.NOT_FOUND, Kind.PRECONDITION,
                         Kind.EXISTS, Kind.PERMANENT)


def s3_error(code: str, status: int, headers: dict[str, str] | None = None) -> ClientError:
    return ClientError({"Error": {"Code": code}, "ResponseMetadata": {
        "HTTPStatusCode": status, "HTTPHeaders": headers or {}}}, "PutObject")


@pytest.mark.parametrize(("exc", "kind", "scope"), [
    (s3_error("SlowDown", 503, {"retry-after": "2"}), TH, Scope.ENDPOINT),
    (s3_error("NoSuchKey", 404), NF, Scope.OP),
    (s3_error("NoSuchUpload", 404), NF, Scope.OP),
    (s3_error("PreconditionFailed", 412), PRE, Scope.OP),
    (s3_error("AccessDenied", 403), P, Scope.OP),
    (s3_error("InvalidObjectState", 403), P, Scope.OP),
    (s3_error("ExpiredToken", 400), T, Scope.NODE),
    (s3_error("NoSuchBucket", 404), P, Scope.RUN),
    (s3_error("InternalError", 500), T, Scope.OP),
    (s3_error("Weird", 502), T, Scope.OP),
    # Full: 200 files went through 6,400 uploads to find that out.
    (s3_error("XMinioStorageFull", 507), P, Scope.RUN),
    (s3_error("Weird", 507), P, Scope.RUN),
    (s3_error("400", 400), T, Scope.OP),  # a HEAD: 1 file of 640 was once given up for it
    (s3_error("InvalidArgument", 400), P, Scope.OP),
    (EndpointConnectionError(endpoint_url="https://x"), T, Scope.OP),
    # Preflight proved the credentials: losing them later is a lookup that timed out.
    (NoCredentialsError(), T, Scope.NODE),
    (PartialCredentialsError(provider="env", cred_var="x"), P, Scope.RUN),
])
def test_s3(exc: BaseException, kind: Kind, scope: Scope) -> None:
    c = object.__new__(S3).classify(exc)
    assert (c.kind, c.scope) == (kind, scope)


def test_retry_after_may_be_a_date() -> None:
    """Both forms are standard. A date was ignored, so the store was asked again at once."""
    soon = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)
    assert retry_after({"retry-after": soon}) == pytest.approx(30, abs=2)
    past = format_datetime(datetime.now(UTC) - timedelta(seconds=30), usegmt=True)
    assert retry_after({"Retry-After": past}) == 0
    assert retry_after({"Retry-After": "7"}) == 7
    assert retry_after({"Retry-After": "later"}) is None and retry_after({}) is None


def test_s3_retry_after() -> None:
    assert object.__new__(S3).classify(s3_error("SlowDown", 503, {"retry-after": "3"})
                                        ).retry_after == 3.0


@pytest.mark.parametrize(("exc", "kind", "scope"), [
    (gexc.TooManyRequests("x"), TH, Scope.ENDPOINT),
    (gexc.ServiceUnavailable("x"), TH, Scope.ENDPOINT),
    (gexc.NotFound("x"), NF, Scope.OP),
    (gexc.PreconditionFailed("x"), PRE, Scope.OP),
    (gexc.Forbidden("x"), P, Scope.OP),
    (gexc.InternalServerError("x"), T, Scope.OP),
    # One object that is not public stopped a whole run without credentials.
    (auth_exc.InvalidOperation("Anonymous credentials cannot be refreshed."), P, Scope.OP),
    (auth_exc.DefaultCredentialsError("none"), P, Scope.RUN),
])
def test_gcs(exc: BaseException, kind: Kind, scope: Scope) -> None:
    c = object.__new__(GCS).classify(exc)
    assert (c.kind, c.scope) == (kind, scope)


def az_status(status: int, code: str = "", kind: type[az.HttpResponseError] = (
        az.HttpResponseError)) -> az.HttpResponseError:
    exc = kind(message="x")
    exc.status_code = status
    cast(Any, exc).error_code = code
    return exc


@pytest.mark.parametrize(("exc", "kind", "scope"), [
    (az.ResourceExistsError(message="x"), EX, Scope.OP),
    (az.ResourceNotFoundError(message="x"), NF, Scope.OP),
    (az_status(404, "BlobNotFound", az.ResourceNotFoundError), NF, Scope.OP),
    (az_status(403, "CannotVerifyCopySource", az.ResourceNotFoundError), P, Scope.OP),
    (az_status(500, "CannotVerifyCopySource", az.ResourceNotFoundError), T, Scope.OP),
    (az.ResourceModifiedError(message="x"), PRE, Scope.OP),
    (az_status(503), TH, Scope.ENDPOINT),
    (az_status(500), T, Scope.OP),
    (az_status(403), P, Scope.OP),
    (az_status(403, "AuthorizationPermissionMismatch"), P, Scope.OP),
    (az_status(403, "AuthenticationFailed"), T, Scope.NODE),  # a SAS that has expired
    (az.ClientAuthenticationError(message="no token"), T, Scope.NODE),
    (az.ServiceRequestError("x"), T, Scope.OP),
])
def test_azure(exc: BaseException, kind: Kind, scope: Scope) -> None:
    c = object.__new__(Azure).classify(exc)
    assert (c.kind, c.scope) == (kind, scope)


@pytest.mark.parametrize(("exc", "kind", "scope"), [
    (SourceChanged("x"), PRE, Scope.OP),
    (FileExistsError(), EX, Scope.OP),
    (FileNotFoundError(), NF, Scope.OP),
    (PermissionError(), P, Scope.OP),
    (TimeoutError(), T, Scope.OP),
    (OSError(errno.ENOSPC, "full"), P, Scope.RUN),
    (OSError(errno.EDQUOT, "quota"), P, Scope.RUN),
    (OSError(errno.EIO, "io"), T, Scope.OP),
    (OSError(errno.ESTALE, "stale"), T, Scope.OP),
    (ValueError("bug"), P, Scope.OP),
])
def test_os(exc: BaseException, kind: Kind, scope: Scope) -> None:
    c = classify_os(exc)
    assert (c.kind, c.scope) == (kind, scope)


def test_fsspec_network_errors_are_transient() -> None:
    timeout = type("ConnectTimeout", (Exception,), {})()
    assert object.__new__(Fsspec).classify(timeout).kind is T


@pytest.mark.parametrize(("status", "kind"), [
    (429, TH), (503, TH), (404, NF), (412, PRE), (401, T), (408, T), (500, T), (400, P),
    (403, P),
])
def test_http(status: int, kind: Kind) -> None:
    assert http_class(status).kind is kind


def test_deletes_raise_what_is_worth_retrying() -> None:
    """A throttled delete must reach the worker's backoff, not vanish into a failed list."""
    gcs = object.__new__(GCS)
    errors = {"gone": gexc.NotFound("x"), "denied": gexc.Forbidden("x"),
              "busy": gexc.TooManyRequests("x")}

    def one(rel: str, version: str | None) -> None:
        if rel in errors:
            raise errors[rel]

    assert list(delete_each(gcs, dict.fromkeys(["a", "gone", "denied", "b"]), one)) == ["denied"]
    with pytest.raises(gexc.TooManyRequests):
        delete_each(gcs, dict.fromkeys(["a", "busy"]), one)


def test_a_delete_that_cannot_succeed_fails_only_its_path() -> None:
    """Held, leased or on a read-only mount: report the path, finish the rest of the move."""
    posix = object.__new__(Posix)
    errors: dict[str, Exception] = {
        "gone": FileNotFoundError(), "denied": PermissionError(), "held": FileExistsError(),
        "leased": SourceChanged("x"), "read-only": OSError(errno.EROFS, "ro"),
        "slow": TimeoutError(),
    }

    def one(rel: str, version: str | None) -> None:
        if rel in errors:
            raise errors[rel]

    kept = delete_each(posix, dict.fromkeys(
        ["a", "gone", "denied", "held", "leased", "read-only", "b"]), one)
    assert list(kept) == ["denied", "held", "leased", "read-only"]
    assert kept["leased"].startswith(CHANGED) and "PermissionError" in kept["denied"]
    with pytest.raises(TimeoutError):
        delete_each(posix, dict.fromkeys(["a", "slow"]), one)


def test_s3_looks_credentials_up_patiently(monkeypatch: pytest.MonkeyPatch) -> None:
    """160 worker processes starting on one node asked EC2's metadata service once, for 1 s,
    and 161 files were left uncopied. The user's own settings still win."""
    monkeypatch.delenv("AWS_METADATA_SERVICE_NUM_ATTEMPTS", raising=False)
    monkeypatch.setenv("AWS_METADATA_SERVICE_TIMEOUT", "2")
    session = _patient_session()
    assert session.get_config_variable("metadata_service_num_attempts") == 5
    assert session.get_config_variable("metadata_service_timeout") == 2


LISTED = (b'<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/'
          b'doc/2006-03-01/"><Name>b</Name><Prefix></Prefix><KeyCount>1</KeyCount><MaxKeys>1000'
          b'</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>a</Key><LastModified>'
          b'2026-12-17T05:59:43.000Z</LastModified><ETag>&quot;x&quot;</ETag><Size>3</Size>'
          b'<StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>')


def test_s3_reads_the_times_a_listing_gives_without_dateutil(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """dateutil read each listed key's time: half of the CPU a listing took. Every form of time
    still reads as botocore reads it."""
    for value in ("2026-12-17T05:59:43.000Z", "2026-12-17T05:59:43Z", "2026-12-17T05:59:43",
                  "2026-12-17T05:59:43.123456+02:00", "2026-12-17T05:59:43.1234567Z",
                  "Wed, 17 Dec 2026 05:59:43 GMT", 1797400000, "1797400000.5"):
        assert _timestamp(value).timestamp() == parse_timestamp(value).timestamp(), value
    session = _patient_session()
    shape = session.get_service_model("s3").operation_model("ListObjectsV2").output_shape
    parser = session.get_component("response_parser_factory").create_parser("rest-xml")

    def slow(*_: Any, **__: Any) -> None:
        raise AssertionError("dateutil read a listed time")

    monkeypatch.setattr(dateutil.parser, "parse", slow)
    got = parser.parse({"status_code": 200, "headers": {}, "body": LISTED}, shape)
    assert got["Contents"][0]["LastModified"] == datetime(2026, 12, 17, 5, 59, 43, tzinfo=UTC)
