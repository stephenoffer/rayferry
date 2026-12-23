"""Amazon S3 and S3-compatible stores (MinIO, Ceph RGW, NetApp StorageGRID, ...)."""

from __future__ import annotations

import base64
import functools
import hashlib
import os
import random
import re
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime
from typing import Any
from urllib.parse import urlencode, urlparse

import boto3
import botocore.session
from botocore import UNSIGNED
from botocore.compat import HAS_CRT
from botocore.config import Config
from botocore.credentials import (
    AssumeRoleCredentialFetcher,
    CredentialProvider,
    CredentialResolver,
    DeferredRefreshableCredentials,
)
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    CredentialRetrievalError,
    HTTPClientError,
    NoCredentialsError,
    PartialCredentialsError,
    UnseekableStreamError,
)
from botocore.exceptions import ConnectionError as BotoConnectionError
from botocore.utils import parse_timestamp

from rayferry.backends.base import (
    CHANGED,
    PIECE,
    POOL,
    Attrs,
    Body,
    Caps,
    GiB,
    MiB,
    SourceChanged,
    TiB,
    Writer,
    b64crc,
    check_options,
    classify_os,
    confirm_version,
    flag,
    http_class,
    join,
    option,
    partly,
    retry_after,
    secret,
    split_uri,
)
from rayferry.backends.net import share_botocore
from rayferry.meta import (
    RESTORING,
    Classified,
    FileMeta,
    Kind,
    Scope,
    Spec,
    is_archived,
    type_key,
)

SINGLE_DELETES = 64  # keys of a batch deleted at once on AWS, each a request of its own
# ...and in a whole process, whatever its threads: one deleted no faster with 128 at once than
# with 64, and a unit's threads at 64 each would overflow the client's connections.
_DELETING = threading.BoundedSemaphore(SINGLE_DELETES)
_THROTTLE = {
    "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded", "TooManyRequests",
    "TooManyRequestsException", "RequestThrottled", "ServiceUnavailable", "503",
}
_NODE = {"ExpiredToken", "ExpiredTokenException", "RequestTimeTooSkewed", "TokenRefreshRequired"}
_RUN = {"NoSuchBucket", "InvalidAccessKeyId", "AccountProblem", "AllAccessDisabled",
        "InvalidBucketName", "QuotaExceeded", "InsufficientStorage", "XMinioStorageFull",
        "XMinioAdminBucketQuotaExceeded"}
_NOT_FOUND = {"NoSuchKey", "NoSuchUpload", "NotFound", "404"}
_PRECONDITION = {"PreconditionFailed", "InvalidPart", "InvalidPartOrder", "412"}
# "400" is a HEAD's: its answer has no body to say why, and S3 gives it to a request it timed
# out as it does to one it will never accept.
_TRANSIENT = {"InternalError", "RequestTimeout", "ConditionalRequestConflict", "OperationAborted",
              "400"}

_HEADERS = {  # our attr name -> boto3 parameter / response field
    "content_type": "ContentType",
    "content_encoding": "ContentEncoding",
    "cache_control": "CacheControl",
    "content_disposition": "ContentDisposition",
    "content_language": "ContentLanguage",
    "tags": "Tagging",
}
_ACCESS_POINT = re.compile(  # "/" is part of it: arn:aws:s3:REGION:ACCOUNT:accesspoint/NAME
    r"(arn:[^/]+:(?:accesspoint|outpost/[^/]+/accesspoint)[/:][^/]+)(?:/(.*))?")


def _restored(obj: dict[str, Any]) -> bool:
    """Whether an archived object has a copy that can be read for now. A listing says so in one
    way, and a HEAD in another."""
    status = obj.get("RestoreStatus", {})
    return 'ongoing-request="false"' in obj.get("Restore", "") or (
        "RestoreExpiryDate" in status and not status.get("IsRestoreInProgress"))


def _pieces(body: Any) -> Iterator[bytes]:
    try:
        yield from body.iter_chunks(PIECE)
    finally:
        body.close()  # one given up: its connection is not put back with bytes still to come


def _attrs_from(resp: dict[str, Any]) -> dict[str, str]:
    out = {k: resp[v] for k, v in _HEADERS.items() if resp.get(v)}
    out.update({f"meta:{k}": v for k, v in (resp.get("Metadata") or {}).items()})
    return out


def _headers(attrs: Attrs) -> dict[str, Any]:
    out: dict[str, Any] = {v: attrs[k] for k, v in _HEADERS.items() if attrs.get(k)}
    meta = {k[5:]: v for k, v in attrs.items() if k.startswith("meta:")}
    if meta:
        out["Metadata"] = meta
    return out


def _timestamp(value: Any) -> datetime:
    """A time in a response, as botocore reads it. A listing gives each key's in ISO 8601, which
    botocore reads with dateutil: 0.16 ms a key, half of the CPU a listing took. Other forms,
    such as a header's date, are botocore's to read."""
    if isinstance(value, str) and value[4:5] == "-" and value[:4].isdigit():
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return parse_timestamp(value)


def _patient_session() -> botocore.session.Session:
    """A botocore session that asks EC2's metadata service for credentials five times, 5 s
    each, not once for 1 s: many worker processes starting together make it slow. The AWS_*
    environment variables for these settings still win. Its clients read times faster."""
    session = botocore.session.Session()
    for name, env in (("metadata_service_num_attempts", "AWS_METADATA_SERVICE_NUM_ATTEMPTS"),
                      ("metadata_service_timeout", "AWS_METADATA_SERVICE_TIMEOUT")):
        if env not in os.environ:
            session.set_config_variable(name, 5)
    session.get_component("response_parser_factory").set_parser_defaults(
        timestamp_parser=_timestamp)
    return session


class _Role(CredentialProvider):
    """Credentials of another role, taken with the ones this session finds and renewed as they
    expire. For a bucket in another account; a role in a named profile works without this."""

    METHOD = CANONICAL_NAME = "rayferry-role"

    def __init__(self, session: botocore.session.Session, role: str, external_id: str | None):
        super().__init__(session)
        self.create_client = session.create_client
        self.own = session.get_component("credential_provider")
        self.role, self.args = role, {"RoleSessionName": "rayferry"}
        if external_id:
            self.args["ExternalId"] = external_id

    def load(self) -> Any:
        return DeferredRefreshableCredentials(self._fetch, self.METHOD)

    def _fetch(self) -> dict[str, str]:
        own = self.own.load_credentials()
        if own is None:
            raise NoCredentialsError
        return AssumeRoleCredentialFetcher(self.create_client, own, self.role,
                                           self.args).fetch_credentials()


def _content_md5(request: Any, **_: Any) -> None:
    """Deletes of many objects must say how the list was checksummed. AWS takes the CRC32 that
    botocore adds; older stores with S3's API know only the MD5 it used to add."""
    md5 = hashlib.md5(request.body, usedforsecurity=False).digest()
    request.headers["Content-MD5"] = base64.b64encode(md5).decode()


OPTIONS = frozenset({
    "acl", "addressing_style", "anonymous", "bucket_key", "bucket_owner", "ca_bundle", "checksums",
    "conditional", "dualstack", "endpoint_url", "external_id", "fips", "kms_key_id", "max_object",
    "max_pool", "profile", "read_timeout", "region", "requester_pays", "role_arn", "sse",
    "keep_mtime", "sse_c_key_env", "storage_class", "tags",
})


class S3:
    def __init__(self, spec: Spec) -> None:
        check_options(spec, OPTIONS, headers=True)
        self.keep_mtime = flag(spec, "keep_mtime")  # files' times kept in meta:mtime
        _, netloc, self.prefix = split_uri(spec.uri)
        user, _, self.bucket = netloc.rpartition("@")  # s3://anonymous@bucket, as in pyarrow
        if self.bucket.startswith("arn:"):
            arn = _ACCESS_POINT.fullmatch(join(self.bucket, self.prefix))
            if arn is None:
                raise ValueError(f"not the ARN of an access point: {self.bucket}")
            self.bucket, self.prefix = arn[1], arn[2] or ""
        self.spec = spec
        self.endpoint_url = option(spec, "endpoint_url")
        self.identity = option(spec, "profile"), option(spec, "role_arn")
        self.tags = flag(spec, "tags")
        self.anonymous = user == "anonymous" or flag(spec, "anonymous")
        core, (profile, role) = _patient_session(), self.identity
        session = boto3.Session(botocore_session=core, profile_name=profile,
                                region_name=option(spec, "region"))
        if role:
            core.register_component("credential_provider", CredentialResolver(
                [_Role(core, role, option(spec, "external_id"))]))
        pool = int(option(spec, "max_pool") or POOL)
        config = Config(
            max_pool_connections=pool,
            # Rayferry owns retries. botocore's max_attempts counts retries, so 1 gave a second
            # try that hid throttles, and that failed on a piped body, which cannot be rewound.
            retries={"total_max_attempts": 1, "mode": "standard"},
            connect_timeout=10,
            read_timeout=float(option(spec, "read_timeout", "120") or 120),
            tcp_keepalive=True,
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            s3={"addressing_style": option(spec, "addressing_style", "auto")},
            use_fips_endpoint=flag(spec, "fips"),
            use_dualstack_endpoint=flag(spec, "dualstack"),
            user_agent_extra="rayferry",
            signature_version=UNSIGNED if self.anonymous else None,  # public buckets
        )
        self.client = session.client("s3", endpoint_url=self.endpoint_url, config=config,
                                     verify=option(spec, "ca_bundle") or None)
        share_botocore(self.client)
        # As resolved: an option and AWS_ENDPOINT_URL name one store, and AWS has one namespace.
        host = urlparse(self.client.meta.endpoint_url).netloc
        self.aws = ".amazonaws.com" in host
        # A signed payload is read twice, once to sign it: a body that arrives as it is sent
        # cannot be. Over TLS botocore leaves streamed bodies unsigned, when it sees a checksum
        # sent with them; it does not see ours, so it is told. Over plain HTTP, bodies are sent
        # whole and signed.
        self.streams = urlparse(self.client.meta.endpoint_url).scheme == "https"
        if self.streams:
            self.client.meta.config.s3["payload_signing_enabled"] = False
        host = "" if self.aws else host
        self.endpoint = f"s3://{host + '/' if host else ''}{self.bucket}"
        self.network = True
        self.read_kw: dict[str, Any] = {}
        if flag(spec, "requester_pays"):
            self.read_kw["RequestPayer"] = "requester"
        if owner := option(spec, "bucket_owner"):  # refuse a bucket of that name elsewhere
            self.read_kw["ExpectedBucketOwner"] = owner
        sse_c = secret(spec, "sse_c_key")
        self.sse_c: dict[str, Any] = (
            {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": sse_c} if sse_c else {})
        self.write_kw: dict[str, Any] = {**self.read_kw, **self.sse_c}
        for opt, param in (("storage_class", "StorageClass"), ("sse", "ServerSideEncryption"),
                           ("kms_key_id", "SSEKMSKeyId"), ("acl", "ACL")):
            if value := option(spec, opt):
                self.write_kw[param] = value
        if flag(spec, "bucket_key"):
            self.write_kw["BucketKeyEnabled"] = True
        if not self.aws:
            self.client.meta.events.register("before-sign.s3.DeleteObjects", _content_md5)
        express = self.bucket.endswith(("--x-s3", "--xa-s3"))  # they list unsorted
        self.list_kw: dict[str, Any] = {**self.read_kw, **(
            {"OptionalObjectAttributes": ["RestoreStatus"]} if self.aws and not express else {})}
        # AWS allows 50 TB objects (10,000 parts of up to 5 GiB); compatible stores vary.
        default_max = 50 * 10**12 if not self.endpoint_url else 5 * TiB
        self.caps = Caps(
            multipart=True, min_part=5 * MiB, max_part=5 * GiB, max_parts=10_000,
            max_object=int(option(spec, "max_object", str(default_max)) or default_max),
            seekable=not express, conditional=flag(spec, "conditional", True),
            native_crc=flag(spec, "checksums", True), key_limit=1024, delete_batch=1000,
            copy_part=True, pool=pool,
            # Stores that only resemble S3 may not know the header: there, when asked to.
            always_crc=flag(spec, "checksums", self.aws and not express),
            checks=flag(spec, "checksums", True),
            pipe_from=True,
            pipe_to=self.streams and (HAS_CRT or not flag(spec, "checksums", True)),
            restores=self.aws and not express, undeletes=not express,
        )

    def key(self, rel: str) -> str:
        return join(self.prefix, rel)

    def _base(self, rel_dir: str = "") -> str:
        base = join(self.prefix, rel_dir)
        return f"{base}/" if base else ""

    def _meta(self, rel: str, obj: dict[str, Any]) -> FileMeta:
        storage_class = obj.get("StorageClass", "") or ""
        # A key ending in "/" (a directory marker) is an ordinary empty object between object
        # stores; the scan turns it into a directory for POSIX destinations.
        special = "archived" if is_archived(storage_class) and not _restored(obj) else ""
        modified = obj["LastModified"].timestamp()
        return FileMeta(
            rel=rel, size=obj.get("Size", obj.get("ContentLength", 0)), mtime=modified,
            changed=modified, version=obj.get("ETag"),
            type_key=type_key(rel, obj.get("ContentType"), storage_class,
                              obj.get("ServerSideEncryption", "") or ""),
            special=special,
        )

    def stat_root(self) -> str:
        if not self.prefix:
            return "dir"
        children = self.client.list_objects_v2(Bucket=self.bucket, Prefix=self._base(),
                                                MaxKeys=1, **self.read_kw)
        if children.get("KeyCount", 0):
            return "dir"
        return "file" if self.head("") is not None else "missing"

    def peek(self) -> list[FileMeta]:
        return self.list_range("", None, 1000)[0]

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        return self.list_some(rel_dir, (), 1 << 62)[:2]

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        root, base = self._base(), self._base(rel_dir)
        files: list[FileMeta] = []
        dirs: list[str] = []
        pages = self.client.get_paginator("list_objects_v2").paginate
        kw: dict[str, Any] = {"ContinuationToken": rest[0]} if rest else {}
        token, listed = None, 0
        for page in pages(Bucket=self.bucket, Prefix=base, Delimiter="/",
                          MaxKeys=min(limit, 1000), **kw, **self.list_kw):
            files += [self._meta(o["Key"][len(root):], o) for o in page.get("Contents", [])
                      if o["Key"] != base]
            for prefix in (p["Prefix"] for p in page.get("CommonPrefixes", [])):
                if prefix != f"{base}/":
                    dirs.append(prefix[len(root):].rstrip("/"))
                    continue
                # Names such as "a//b": no folder has an empty name, so take all of them now.
                for below in pages(Bucket=self.bucket, Prefix=prefix, **self.list_kw):
                    files += [self._meta(o["Key"][len(root):], o)
                              for o in below.get("Contents", [])]
            token = page.get("NextContinuationToken")
            listed += page.get("KeyCount", 0)
            if listed >= limit:
                break
        return files, dirs, [(token,)] if token else []

    def folders_after(self, rel_dir: str, after: str) -> list[str]:
        root = self._base()
        page = self.client.list_objects_v2(Bucket=self.bucket, Prefix=self._base(rel_dir),
                                           Delimiter="/", StartAfter=root + after, MaxKeys=1000,
                                           **self.list_kw)
        return [p["Prefix"][len(root):] for p in page.get("CommonPrefixes", [])]

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        root = self._base()
        kw: dict[str, Any] = {"Bucket": self.bucket, "Prefix": root, **self.list_kw}
        if root or lo:  # past the root's own folder marker, too, which has no name under it
            kw["StartAfter"] = root + lo
        out: list[FileMeta] = []
        for page in self.client.get_paginator("list_objects_v2").paginate(**kw):
            for obj in page.get("Contents", []):
                rel = obj["Key"][len(root):]
                if hi is not None and rel > hi:
                    return out, False
                out.append(self._meta(rel, obj))
                if len(out) >= limit:
                    return out, True
        return out, False

    def head(self, rel: str) -> FileMeta | None:
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=self.key(rel),
                                           **self.read_kw, **self.sse_c)
        except ClientError as exc:
            if self.classify(exc).kind is Kind.NOT_FOUND:
                return None
            raise
        attrs = _attrs_from(resp) | (self._tags(rel) if self.tags else {})
        return replace(self._meta(rel, resp), attrs=tuple(sorted(attrs.items())))

    def _tags(self, rel: str) -> dict[str, str]:
        found = self.client.get_object_tagging(Bucket=self.bucket, Key=self.key(rel),
                                               **self.read_kw)["TagSet"]
        return {"tags": urlencode([(t["Key"], t["Value"]) for t in found])} if found else {}

    def _get(self, rel: str, start: int, end: int | None, version: str | None,
             ) -> tuple[Any, dict[str, str]]:
        kw: dict[str, Any] = {"Bucket": self.bucket, "Key": self.key(rel), **self.read_kw,
                              **self.sse_c}
        if version:
            kw["IfMatch"] = version
        if start or end is not None:
            kw["Range"] = f"bytes={start}-{'' if end is None else end - 1}"
        resp = self.client.get_object(**kw)
        # Not only if it says that there are tags: without the permission it says nothing. The
        # attributes of a file read in parts come from head().
        tags = self._tags(rel) if self.tags and end is None else {}
        return resp["Body"], _attrs_from(resp) | tags

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        body, attrs = self._get(rel, start, end, version)
        data = body.read()
        if end is not None and len(data) != end - start:
            raise SourceChanged(f"{rel}: expected {end - start} bytes, got {len(data)}")
        return data, attrs

    def read_chunks(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[Iterator[bytes], dict[str, str]]:
        body, attrs = self._get(rel, start, end, version)
        return _pieces(body), attrs

    def _piped(self, body: Body, crc: int | None) -> dict[str, str] | None:
        """What to send with a body as it is read, for the store to check: the CRC32C if it is
        known, or where one is kept, to have botocore work it out as it sends and send it after
        the bytes. None where the body must be sent whole: over plain HTTP, and where that
        CRC32C is wanted but botocore can work one out only with awscrt (botocore[crt])."""
        if not self.streams:
            return None
        if crc is not None or body.crc is None or not self.caps.native_crc:
            return {"ChecksumCRC32C": b64crc(crc)} if (
                crc is not None and self.caps.native_crc) else {}
        return {"ChecksumAlgorithm": "CRC32C"} if HAS_CRT else None

    def _exists_error(self, exc: ClientError, rel: str, no_clobber: bool) -> BaseException:
        """A 412 on a no-clobber write means the destination exists, not that the source moved."""
        if no_clobber and self.classify(exc).kind is Kind.PRECONDITION:
            if self.head(rel) is not None:
                return FileExistsError(rel)
            return SourceChanged(rel)
        return exc

    def _absent(self, rel: str, no_clobber: bool) -> dict[str, str]:
        """What to send so that a write replaces nothing. A store that cannot see to it gets a
        look just before."""
        if not no_clobber:
            return {}
        if not self.caps.conditional and self.head(rel) is not None:
            raise FileExistsError(rel)
        return {"IfNoneMatch": "*"} if self.caps.conditional else {}

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "Body": data, **_headers(attrs),
              **self.write_kw, **self._absent(rel, no_clobber)}
        if crc is not None and self.caps.native_crc:
            kw["ChecksumCRC32C"] = b64crc(crc)
        try:
            self.client.put_object(**kw)
        except ClientError as exc:
            raise self._exists_error(exc, rel, no_clobber) from exc

    def write_from(
        self, rel: str, body: Body, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        sums = self._piped(body, crc)
        if sums is None:
            data = body.read()
            self.write(rel, data, attrs, meta, no_clobber, body.crc if crc is None else crc)
            return
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "Body": body,
              "ContentLength": len(body), **_headers(attrs), **self.write_kw,
              **self._absent(rel, no_clobber), **sums}
        try:
            self.client.put_object(**kw)
        except ClientError as exc:
            raise self._exists_error(exc, rel, no_clobber) from exc

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> Writer:
        raise NotImplementedError("S3 uses multipart uploads for large files")

    def mkdir(self, rel_dir: str) -> None:
        return None

    def flush(self) -> None:
        return None

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str:
        kw = {"Bucket": self.bucket, "Key": self.key(rel), **_headers(attrs), **self.write_kw}
        if crc and self.caps.native_crc:
            kw.update(ChecksumAlgorithm="CRC32C", ChecksumType="FULL_OBJECT")
        return self.client.create_multipart_upload(**kw)["UploadId"]

    def part_from(
        self, rel: str, upload_id: str, number: int, offset: int, body: Body, crc: int | None,
    ) -> str:
        sums = self._piped(body, crc)
        if sums is None:
            data = body.read()
            return self.mpu_part(rel, upload_id, number, offset, data,
                                 body.crc if crc is None else crc)
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "UploadId": upload_id,
              "PartNumber": number, "Body": body, "ContentLength": len(body), **self.read_kw,
              **self.sse_c, **sums}
        return self.client.upload_part(**kw)["ETag"]

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str:
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "UploadId": upload_id,
              "PartNumber": number, "Body": data, **self.read_kw, **self.sse_c}
        if crc is not None and self.caps.native_crc:
            kw["ChecksumCRC32C"] = b64crc(crc)
        return self.client.upload_part(**kw)["ETag"]

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None:
        checked = crc is not None and self.caps.native_crc
        plist = [
            {"PartNumber": n, "ETag": etag,
             **({"ChecksumCRC32C": b64crc(pcrc)} if checked and pcrc is not None else {})}
            for n, etag, _, pcrc in sorted(parts)
        ]
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "UploadId": upload_id,
              "MultipartUpload": {"Parts": plist}, **self.read_kw, **self.sse_c}
        if checked and crc is not None:
            kw.update(ChecksumCRC32C=b64crc(crc), ChecksumType="FULL_OBJECT")
        try:
            self.client.complete_multipart_upload(**kw, **self._absent(rel, no_clobber))
        except (ClientError, FileExistsError) as exc:
            if self.classify(exc).kind in (Kind.NOT_FOUND, Kind.PRECONDITION, Kind.EXISTS) and (
                    self._made(rel, parts, meta.size, crc)):
                self.mpu_abort(rel, upload_id)  # if it is still there, it is not needed
                return
            if isinstance(exc, FileExistsError):
                raise
            raise self._exists_error(exc, rel, no_clobber) from exc

    def _made(self, rel: str, parts: Sequence[tuple[int, str, int, int | None]], size: int,
              crc: int | None) -> bool:
        """Whether the object there is what these parts make: a completion that went through
        although its reply was lost looks like a missing upload, or a file in the way."""
        try:
            now = self.client.head_object(Bucket=self.bucket, Key=self.key(rel),
                                          ChecksumMode="ENABLED", **self.read_kw, **self.sse_c)
        except ClientError as exc:
            if self.classify(exc).kind is Kind.NOT_FOUND:
                return False
            raise
        if now["ContentLength"] != size:
            return False
        if crc is not None and now.get("ChecksumCRC32C") == b64crc(crc):
            return True
        try:
            md5s = b"".join(bytes.fromhex(etag.strip('"')) for _, etag, _, _ in sorted(parts))
        except ValueError:  # a compatible store with ETags of its own
            return False
        etag = hashlib.md5(md5s, usedforsecurity=False).hexdigest()
        return now["ETag"].strip('"') == f"{etag}-{len(parts)}"

    def mpu_abort(self, rel: str, upload_id: str) -> None:
        try:
            self.client.abort_multipart_upload(Bucket=self.bucket, Key=self.key(rel),
                                               UploadId=upload_id, **self.read_kw)
        except ClientError as exc:
            if self.classify(exc).kind is not Kind.NOT_FOUND:
                raise

    def can_copy_from(self, src: object) -> bool:
        # Only an anonymous read of a public source is known to work, not our identity's.
        return (isinstance(src, S3) and src.endpoint_url == self.endpoint_url
                and src.identity == self.identity and src.sse_c == self.sse_c
                and not src.anonymous)

    def streams_faster_from(self, src: object) -> bool:
        """Whether one node streams faster than S3 copies: between regions, where 50 GB from
        us-west-2 to us-east-1 took S3 138 s and a node 79. Not where a region is unknown."""
        return (isinstance(src, S3) and bool(src.bucket_region and self.bucket_region)
                and src.bucket_region != self.bucket_region)

    def region_to_tell(self) -> str | None:
        """The bucket's region, for clients elsewhere to be made with, where none was given and
        the bucket is on AWS. A client that does not know it sends its first request to the
        default region, and S3 answers with the bucket's; botocore sends the request there
        again, which a piped upload cannot be. On eight nodes 783 uploads a run failed so: each
        was read again, and the failures paused nodes."""
        if option(self.spec, "region") or not self.aws or self.bucket.startswith("arn:"):
            return None  # an access point's ARN names its region
        return self.bucket_region

    @functools.cached_property
    def bucket_region(self) -> str | None:
        """Where the bucket is, as S3 says in its answer to a HEAD of it, a refusal included.
        None where nothing says, as other stores with S3's API may not."""
        try:
            answer = self.client.head_bucket(Bucket=self.bucket)
        except ClientError as exc:
            answer = dict(exc.response)
        except BotoCoreError:  # no credentials or no network: decide nothing on it
            return None
        return answer.get("ResponseMetadata", {}).get("HTTPHeaders", {}).get(
            "x-amz-bucket-region")

    def _source(self, src: S3, rel: str, version: str | None) -> dict[str, Any]:
        kw: dict[str, Any] = {"CopySource": {"Bucket": src.bucket, "Key": src.key(rel)}}
        if payer := src.read_kw.get("RequestPayer"):
            kw["RequestPayer"] = payer
        if owner := src.read_kw.get("ExpectedBucketOwner"):
            kw["ExpectedSourceBucketOwner"] = owner
        if version:
            kw["CopySourceIfMatch"] = version
        if src.sse_c:
            kw.update(CopySourceSSECustomerAlgorithm="AES256",
                      CopySourceSSECustomerKey=src.sse_c["SSECustomerKey"])
        return kw

    def copy(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        assert isinstance(src, S3)
        kw = {"Bucket": self.bucket, "Key": self.key(rel), "MetadataDirective": "COPY",
              **self._source(src, rel, meta.version), **self.write_kw,
              **self._absent(rel, no_clobber)}
        try:
            self.client.copy_object(**kw)
        except ClientError as exc:
            raise self._exists_error(exc, rel, no_clobber) from exc

    def copy_part(
        self, src: object, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str:
        assert isinstance(src, S3)
        kw = {**self._source(src, rel, version), **self.read_kw, **self.sse_c}
        resp = self.client.upload_part_copy(
            Bucket=self.bucket, Key=self.key(rel), UploadId=upload_id, PartNumber=number,
            CopySourceRange=f"bytes={start}-{end - 1}", **kw)
        if not self.aws:
            confirm_version(src, rel, version)  # compatible stores may ignore the condition
        return resp["CopyPartResult"]["ETag"]

    def rename_from(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        raise NotImplementedError("S3 has no rename")

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        if self.aws and self.caps.conditional:
            return self._delete_each(old)
        # Compatible stores may take an ETag here and ignore it, so look first as well.
        kept: dict[str, str] = {}
        asked = [rel for rel, version in old.items() if version]
        with ThreadPoolExecutor(16) as pool:
            for rel, now in zip(asked, pool.map(self.head, asked), strict=True):
                if now is not None and now.version != old[rel]:
                    kept[rel] = CHANGED
        rels = [rel for rel in old if rel not in kept]
        return self._delete_objects(rels, old, kept, lambda rel: (
            {"ETag": old[rel]} if old[rel] and self.caps.conditional else {}))

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        """Objects whose latest version is a delete marker, with a version before it to bring
        back: the marker's VersionId as their version, and the size of that version. A key's
        versions may go on into the next page: keys before NextKeyMarker are complete."""
        root, marker, size = self._base(), dict[str, tuple[str, float]](), dict[str, int]()
        for page in self.client.get_paginator("list_object_versions").paginate(
                Bucket=self.bucket, Prefix=self._base(rel_dir), **self.read_kw):
            for m in page.get("DeleteMarkers", []):
                if m.get("IsLatest"):
                    marker[m["Key"]] = (m["VersionId"], m["LastModified"].timestamp())
            for v in page.get("Versions", []):
                size.setdefault(v["Key"], v.get("Size", 0))  # a key's newest comes first
            done = page.get("NextKeyMarker") if page.get("IsTruncated") else None
            ready = sorted(k for k in size.keys() | marker.keys() if done is None or k < done)
            found = [(k, marker.pop(k, None), size.pop(k, None)) for k in ready]
            yield [FileMeta(k[len(root):], s, mtime=m[1], changed=m[1], version=m[0])
                   for k, m, s in found if m is not None and s is not None]

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        """Delete each delete marker: the version before it is the object again. One written
        since has a newer version, which stays the object."""
        return self._delete_objects(list(old), old, {}, lambda rel: {"VersionId": old[rel]})

    def _delete_each(self, old: Mapping[str, str | None]) -> dict[str, str]:
        """Each key with a request of its own, SINGLE_DELETES at once, and only as the version
        listed (If-Match). On 20 December S3 throttled DeleteObjects of 1,000 keys, with each
        key's ETag or without, from about 2,000 keys a second, and answered 20,000 single
        deletes from one process at 950 a second without a throttle, with If-Match or without.
        A key throttled is sent once more, after up to a second: S3 did nothing with it, and sent
        back to the run it goes into a smaller unit. 100,000 deletes on 22 December: 44.7 s,
        and 47.6 s without (median of five). Every key refused (AccessDenied, say) is the
        request refused, as DeleteObjects's would be: it is raised."""
        kept: dict[str, str] = {}
        again: dict[str, str | None] = {}
        first: BaseException | None = None
        refused: list[BaseException] = []

        def one(rel: str) -> BaseException | None:
            for again in (False, True):
                try:
                    with _DELETING:
                        self.client.delete_object(Bucket=self.bucket, Key=self.key(rel),
                                                  **self.read_kw,
                                                  **({"IfMatch": v} if (v := old[rel]) else {}))
                    return None
                except Exception as exc:
                    if again or self.classify(exc).kind is not Kind.THROTTLED:
                        return exc
                time.sleep(random.random())  # SlowDown: S3 did nothing, so once more, later
            raise AssertionError("unreachable")

        with ThreadPoolExecutor(max(1, min(SINGLE_DELETES, len(old)))) as pool:
            for rel, exc in zip(old, pool.map(one, old), strict=True):
                if exc is None:
                    continue
                c = self.classify(exc)
                if c.scope is Scope.RUN:
                    raise exc
                if c.retryable:
                    again[rel], first = old[rel], first or exc
                elif c.kind is Kind.PRECONDITION:
                    kept[rel] = CHANGED
                elif c.kind is not Kind.NOT_FOUND:
                    kept[rel] = f"{type(exc).__name__}: {exc}"[:300]
                    refused.append(exc)
        if first is not None:
            raise partly(first, again, kept)
        if refused and len(refused) == len(old):
            raise refused[0]
        return kept

    def _delete_objects(self, rels: list[str], old: Mapping[str, str | None],
                        kept: dict[str, str], extra: Callable[[str], dict[str, Any]],
                        ) -> dict[str, str]:
        again: dict[str, str | None] = {}  # what the store answered SlowDown for, key by key
        first: ClientError | None = None
        root = self._base()
        for i in range(0, len(rels), 1000):
            objects = [{"Key": self.key(rel), **extra(rel)} for rel in rels[i:i + 1000]]
            try:
                resp = self.client.delete_objects(
                    Bucket=self.bucket, Delete={"Objects": objects, "Quiet": True},
                    **self.read_kw)
            except Exception as exc:
                if not self.classify(exc).retryable:
                    raise
                raise partly(exc, {**again, **{r: old[r] for r in rels[i:]}}, kept) from None
            for e in resp.get("Errors", []):
                rel = e["Key"][len(root):]
                err = ClientError({"Error": {"Code": e.get("Code", ""),  # e.g. SlowDown
                                             "Message": e.get("Message", "")}}, "DeleteObjects")
                c = self.classify(err)
                if c.retryable:
                    again[rel], first = old[rel], first or err
                elif c.kind is not Kind.NOT_FOUND:
                    kept[rel] = CHANGED if c.kind is Kind.PRECONDITION else (
                        f"{e.get('Code')}: {e.get('Message')}"[:300])
        if first is not None:
            raise partly(first, again, kept)
        return kept

    def restore(self, rel: str, days: int, tier: str) -> str:
        """A temporary copy, for days, of an object in Glacier Flexible Retrieval or Deep
        Archive. Asked twice, S3 answers that it is on its way."""
        try:
            self.client.restore_object(
                Bucket=self.bucket, Key=self.key(rel), **self.read_kw, RestoreRequest={
                    "Days": days, "GlacierJobParameters": {"Tier": tier.title()}})
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "RestoreAlreadyInProgress":
                return RESTORING
            raise
        return ""

    def classify(self, exc: BaseException) -> Classified:
        if isinstance(exc, ClientError):
            code = str(exc.response.get("Error", {}).get("Code", ""))
            meta = exc.response.get("ResponseMetadata", {})
            status = int(meta.get("HTTPStatusCode", 0) or 0)
            wait = retry_after(meta.get("HTTPHeaders"))
            if code in _THROTTLE:
                return Classified(Kind.THROTTLED, Scope.ENDPOINT, wait)
            if code in _NODE:
                return Classified(Kind.TRANSIENT, Scope.NODE)
            if code in _RUN:
                return Classified(Kind.PERMANENT, Scope.RUN)
            if code in _NOT_FOUND:
                return Classified(Kind.NOT_FOUND)
            if code in _PRECONDITION:
                return Classified(Kind.PRECONDITION)
            if code in _TRANSIENT:
                return Classified(Kind.TRANSIENT)
            return http_class(status, wait) if status else Classified(Kind.PERMANENT)
        if isinstance(exc, PartialCredentialsError):
            return Classified(Kind.PERMANENT, Scope.RUN)
        # Every node passed preflight with working credentials, so failing to find them later
        # is a lookup that timed out (EC2's metadata service throttles), not missing ones.
        if isinstance(exc, (NoCredentialsError, CredentialRetrievalError)):
            return Classified(Kind.TRANSIENT, Scope.NODE)
        if isinstance(exc, (BotoConnectionError, HTTPClientError)):
            return Classified(Kind.TRANSIENT)
        if isinstance(exc, UnseekableStreamError):  # sent again once part of a piped body had
            return Classified(Kind.TRANSIENT)  # gone: read again, it goes whole
        return classify_os(exc)
