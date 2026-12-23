"""Azure Blob Storage (block blobs), including ADLS Gen2 accounts through the blob endpoint."""

from __future__ import annotations

import base64
import contextlib
import os
import re
import uuid
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import requests
from azure.core import MatchConditions
from azure.core.exceptions import (
    AzureError,
    ClientAuthenticationError,
    HttpResponseError,
    ResourceExistsError,
    ResourceModifiedError,
    ResourceNotFoundError,
    ServiceRequestError,
    ServiceResponseError,
)
from azure.core.pipeline.transport import RequestsTransport
from azure.storage.blob import (
    BlobBlock,
    BlobPrefix,
    BlobSasPermissions,
    BlobServiceClient,
    ContentSettings,
    StandardBlobTier,
    generate_blob_sas,
)

from rayferry.backends.base import (
    AZURE_HOST,
    Attrs,
    Caps,
    MiB,
    SourceChanged,
    TiB,
    Writer,
    check_options,
    classify_os,
    confirm_version,
    delete_each,
    flag,
    http_class,
    join,
    option,
    redact,
    retry_after,
    secret,
    split_uri,
)
from rayferry.backends.requests_ import Adapter
from rayferry.meta import RESTORING, Classified, FileMeta, Kind, Scope, Spec, type_key

_CRC_KEY = "rayferry_crc32c"
_PUBLIC = ".blob.core.windows.net"
_LOGIN = {".usgovcloudapi.net": "login.microsoftonline.us",  # clouds with an Entra ID of their own
          ".chinacloudapi.cn": "login.chinacloudapi.cn"}
_FIELDS = ("content_type", "content_encoding", "cache_control", "content_disposition",
           "content_language")


def _settings(attrs: Attrs) -> ContentSettings:
    return ContentSettings(
        content_type=attrs.get("content_type"), content_encoding=attrs.get("content_encoding"),
        cache_control=attrs.get("cache_control"),
        content_disposition=attrs.get("content_disposition"),
        content_language=attrs.get("content_language"),
    )


def _tier(name: str | None) -> dict[str, StandardBlobTier]:
    """What to write a blob with to put it in this tier. The SDK takes no plain string."""
    if not name:
        return {}
    for tier in StandardBlobTier:
        if tier.value.lower() == name.lower():
            return {"standard_blob_tier": tier}
    raise ValueError(f"tier must be one of {', '.join(t.value for t in StandardBlobTier)}, "
                     f"not {name!r}")


def _metadata(attrs: Attrs, crc: int | None) -> dict[str, str]:
    meta = {k[5:]: v for k, v in attrs.items() if k.startswith("meta:")}
    if crc is not None:
        meta[_CRC_KEY] = str(crc)
    return meta


def _attrs(settings: Any, metadata: dict[str, str] | None) -> dict[str, str]:
    out = {f: getattr(settings, f) for f in _FIELDS if settings and getattr(settings, f, None)}
    out.update({f"meta:{k}": v for k, v in (metadata or {}).items() if k != _CRC_KEY})
    return out


def _block_id(upload_id: str, number: int) -> str:
    return base64.b64encode(f"{upload_id}{number:08d}".encode()).decode()


class _Transport(RequestsTransport):
    """A connection error quotes the whole address, and in it the signature of a SAS token, which
    would end up in logs and in the state directory. These leave it out."""

    def send(self, request: Any, **kwargs: Any) -> Any:
        try:
            return super().send(request, **kwargs)
        except AzureError as exc:
            if "sig=" not in str(exc):
                raise
            raise type(exc)(re.sub(r"\bsig=[^&\s)]+", "sig=...", str(exc))) from None


OPTIONS = frozenset({
    "account", "account_key_env", "account_url", "ca_bundle", "connection_string_env",
    "keep_mtime", "sas_token_env", "tier",
})


class Azure:
    def __init__(self, spec: Spec) -> None:
        check_options(spec, OPTIONS, headers=True)
        self.keep_mtime = flag(spec, "keep_mtime")  # files' times kept in meta:mtime
        self.mtime_rfc3339 = True  # rclone's form for it here
        scheme, netloc, path = split_uri(spec.uri)
        self.spec = spec
        if redact(spec.uri) != spec.uri:  # it would be in every name, in logs and in the state
            raise ValueError(f"{redact(spec.uri)} came with a query. Put a SAS token in an "
                             "environment variable, and name that with sas_token_env")
        if scheme in ("abfs", "abfss"):  # container@account.dfs.core.windows.net/prefix
            container, _, host = netloc.partition("@")
            if not AZURE_HOST.fullmatch(host.lower()):
                raise ValueError(f"not an Azure storage host: {host!r} in {spec.uri}")
            prefix = path
        elif scheme == "az":  # az://container/prefix with the account from options or env
            container, prefix = netloc, path
            host = option(spec, "account") or os.environ.get("AZURE_STORAGE_ACCOUNT", "")
            host += _PUBLIC
        else:  # https://account.blob.core.windows.net/container/prefix
            container, _, prefix = path.partition("/")
            host = netloc
        account, _, rest = host.partition(".")
        account_url = option(spec, "account_url") or (  # blob storage's side of a Data Lake
            f"https://{account}.{rest.replace('dfs.', 'blob.', 1)}")
        account_url = account_url.rstrip("/")
        self.session = requests.Session()
        adapter = Adapter(option(spec, "ca_bundle"))
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        transport = _Transport(session=self.session, session_owner=False,
                               connection_verify=option(spec, "ca_bundle") or True,
                               connection_timeout=10, read_timeout=120)
        # Whole parts in one request: by default the SDK reads 4 MiB at a time, one after another.
        common: dict[str, Any] = {
            "transport": transport, "retry_total": 0, "max_single_put_size": 256 * MiB,
            "max_single_get_size": 256 * MiB, "max_chunk_get_size": 256 * MiB}
        self.account_key = secret(spec, "account_key")
        self.sas = secret(spec, "sas_token")
        self.token_credential: Any = None
        if conn := secret(spec, "connection_string"):
            service = BlobServiceClient.from_connection_string(conn, **common)
            self.account_key = self.account_key or (service.credential and getattr(
                service.credential, "account_key", None))
        elif self.account_key or self.sas:
            creds: Any = self.account_key or self.sas
            if self.account_key and account and not re.search(r"\.blob\.core\.|//.+/", account_url):
                # The SDK finds the name for a key only in hosts like these, or an emulator's path.
                creds = {"account_name": account, "account_key": self.account_key}
            service = BlobServiceClient(account_url, credential=creds, **common)
        else:
            from azure.identity import DefaultAzureCredential

            login = next((v for k, v in _LOGIN.items() if account_url.endswith(k)), None)
            self.token_credential = DefaultAzureCredential(
                **({"authority": login} if login and "AZURE_AUTHORITY_HOST" not in os.environ
                   else {}))
            service = BlobServiceClient(account_url, credential=self.token_credential, **common)
        self.account = service.account_name or account or getattr(
            service.credential, "account_name", "")  # as a connection string gives it
        self.container_name, self.prefix = container, prefix
        self.container = service.get_container_client(container)
        self.tier = _tier(option(spec, "tier"))
        # An account's name is its own only within one cloud.
        self.host = service.primary_hostname
        place = re.sub(r"^([^.-]+)(-secondary|-ipv6|-dualstack)+\.", r"\1.", self.host)
        place = place.partition(".")[0] if place.endswith(_PUBLIC) else place
        self.endpoint = f"az://{place}/{container}"
        self.network = True
        self.caps = Caps(
            multipart=True, min_part=1, max_part=4000 * MiB, max_parts=50_000,
            max_object=190 * TiB, seekable=False, conditional=True, native_crc=False,
            key_limit=1024, delete_batch=256, copy_part=True, restores=True,
            undeletes=True,
        )

    def key(self, rel: str) -> str:
        return join(self.prefix, rel)

    def _client(self, rel: str) -> Any:
        return self.container.get_blob_client(self.key(rel))

    def _meta(self, rel: str, props: Any) -> FileMeta:
        tier = str(props.blob_tier or "")
        storage_class = "archive_tier" if tier.lower() == "archive" else tier
        metadata = props.metadata or {}
        crc = metadata.get(_CRC_KEY)
        modified = props.last_modified.timestamp() if props.last_modified else 0.0
        etag = f'"{props.etag.strip(chr(34))}"' if props.etag else None  # listings drop the quotes
        return FileMeta(
            rel=rel, size=props.size or 0, mtime=modified, changed=modified, version=etag,
            type_key=type_key(rel, props.content_settings.content_type, storage_class,
                              "scope" if props.encryption_scope else ""),
            crc32c=int(crc) if crc and crc.isdigit() else None,
            attrs=tuple(sorted(_attrs(props.content_settings, metadata).items())),
            special="archived" if storage_class == "archive_tier" else "",
        )

    def stat_root(self) -> str:
        if not self.prefix:
            return "dir"
        if any(True for _ in self.container.list_blobs(name_starts_with=self.prefix + "/",
                                                        results_per_page=1)):
            return "dir"
        return "file" if self.head("") is not None else "missing"

    def peek(self) -> list[FileMeta]:
        root = f"{self.prefix}/" if self.prefix else ""
        page = next(self.container.list_blobs(name_starts_with=root or None).by_page(), ())
        return [self._meta(b.name[len(root):], b) for b in page]

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        return self.list_some(rel_dir, (), 1 << 62)[:2]

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        root = f"{self.prefix}/" if self.prefix else ""
        base = join(self.prefix, rel_dir)
        base = f"{base}/" if base else ""
        files: list[FileMeta] = []
        dirs: list[str] = []
        found: Any = self.container.walk_blobs(
            name_starts_with=base or None, delimiter="/", include=["metadata"],
            results_per_page=min(limit, 5000)).by_page(*rest)
        for page in found:
            for item in page:
                if isinstance(item, BlobPrefix) and item.name == f"{base}/":
                    # Names such as "a//b": no folder has an empty name, so take all of them now.
                    files += [self._meta(b.name[len(root):], b) for b in self.container.list_blobs(
                        name_starts_with=item.name, include=["metadata"])]
                elif isinstance(item, BlobPrefix):
                    dirs.append(item.name[len(root):].rstrip("/"))
                elif item.name != base:
                    files.append(self._meta(item.name[len(root):], item))
            if len(files) + len(dirs) >= limit:
                break
        token: str | None = found.continuation_token
        return files, dirs, [(token,)] if token else []

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        raise NotImplementedError("Azure listings are walked, not ranged")

    def head(self, rel: str) -> FileMeta | None:
        try:
            return self._meta(rel, self._client(rel).get_blob_properties())
        except ResourceNotFoundError:
            return None

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        kw: dict[str, Any] = {"max_concurrency": 1}
        if version:
            kw.update(etag=version, match_condition=MatchConditions.IfNotModified)
        if start or end is not None:
            kw.update(offset=start, length=None if end is None else end - start)
        stream = self._client(rel).download_blob(**kw)
        data = stream.readall()
        if end is not None and len(data) != end - start:
            raise SourceChanged(f"{rel}: expected {end - start} bytes, got {len(data)}")
        props = stream.properties
        return data, _attrs(props.content_settings, props.metadata)

    def _exists(self, rel: str, no_clobber: bool) -> dict[str, Any]:
        return {"match_condition": MatchConditions.IfMissing} if no_clobber else {}

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        try:
            # Azure has no CRC32C of its own; with --verify checksum it checks an MD5 per request.
            self._client(rel).upload_blob(
                data, length=len(data), overwrite=not no_clobber, max_concurrency=1,
                validate_content=crc is not None, content_settings=_settings(attrs),
                metadata=_metadata(attrs, crc), **self.tier)
        except (ResourceExistsError, ResourceModifiedError) as exc:
            if no_clobber:
                raise FileExistsError(rel) from exc
            raise

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> Writer:
        raise NotImplementedError("Azure uses block uploads for large files")

    def mkdir(self, rel_dir: str) -> None:
        return None

    def flush(self) -> None:
        return None

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str:
        return uuid.uuid4().hex[:16]  # blocks are staged against the blob; nothing to open

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str:
        block = _block_id(upload_id, number)
        self._client(rel).stage_block(block, data, length=len(data),
                                      validate_content=crc is not None)
        return block

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None:
        blob, blocks = self._client(rel), [etag for _, etag, _, _ in sorted(parts)]
        try:
            blob.commit_block_list(
                [BlobBlock(block_id=block) for block in blocks],
                content_settings=_settings(attrs), metadata=_metadata(attrs, crc),
                **self._exists(rel, no_clobber), **self.tier)
        except (ResourceExistsError, ResourceModifiedError) as exc:
            if not no_clobber:
                raise
            with contextlib.suppress(HttpResponseError):  # a blob of another kind has none
                if [b.id for b in blob.get_block_list("committed")[0]] == blocks:
                    return  # an earlier try went through; its reply was lost
            raise FileExistsError(rel) from exc

    def mpu_abort(self, rel: str, upload_id: str) -> None:
        return None  # Azure discards uncommitted blocks after seven days

    def can_copy_from(self, src: object) -> bool:
        return isinstance(src, Azure) and src.host == self.host and (
            bool(src.account_key or src.sas or src.token_credential))

    def _source(self, rel: str) -> tuple[str, dict[str, Any]]:
        """A URL the destination service can read, with whatever auth it needs."""
        url = self._client(rel).url.partition("?")[0]  # it ends in the SAS token, if there is one
        if self.account_key:
            sas = generate_blob_sas(self.account, self.container_name, self.key(rel),
                                    account_key=self.account_key,
                                    permission=BlobSasPermissions(read=True),
                                    expiry=datetime.now(UTC) + timedelta(hours=2))
            return f"{url}?{sas}", {}
        if self.sas:
            return f"{url}?{self.sas.lstrip('?')}", {}
        token = self.token_credential.get_token("https://storage.azure.com/.default").token
        return url, {"source_authorization": f"Bearer {token}"}

    def copy(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        assert isinstance(src, Azure)
        url, auth = src._source(rel)
        kw: dict[str, Any] = {**auth, **self.tier}
        if meta.version:
            kw.update(source_etag=meta.version,
                      source_match_condition=MatchConditions.IfNotModified)
        try:
            self._client(rel).upload_blob_from_url(url, overwrite=not no_clobber, **kw)
        except (ResourceExistsError, ResourceModifiedError) as exc:
            if no_clobber and self.head(rel) is not None:
                raise FileExistsError(rel) from exc
            raise SourceChanged(rel) from exc

    def copy_part(
        self, src: object, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str:
        assert isinstance(src, Azure)
        url, auth = src._source(rel)
        block = _block_id(upload_id, number)
        self._client(rel).stage_block_from_url(block, url, source_offset=start,
                                               source_length=end - start, **auth)
        confirm_version(src, rel, version)  # the SDK takes no condition on the source here
        return block

    def rename_from(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        raise NotImplementedError("block blobs have no rename")

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        return delete_each(self, old, self._remove)

    def _remove(self, rel: str, version: str | None) -> None:
        kw = {"etag": version, "match_condition": MatchConditions.IfNotModified} if version else {}
        try:
            self._client(rel).delete_blob(**kw)
        except ResourceModifiedError:
            if self.head(rel) is not None:  # Azure says this of a missing blob too
                raise

    def restore(self, rel: str, days: int, tier: str) -> str:
        """Rehydration: the blob moves to the hot tier for good (days mean nothing here), at
        high priority for expedited, else standard. Azure refuses a second request while the
        first is under way."""
        try:
            self._client(rel).set_standard_blob_tier(
                "Hot", rehydrate_priority="High" if tier == "expedited" else "Standard")
        except HttpResponseError as exc:
            if getattr(exc, "error_code", None) == "BlobBeingRehydrated":
                return RESTORING
            raise
        return ""

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        """Soft-deleted blobs, but not those with a live blob of the same name: undeleting
        one of those brings back only its snapshots."""
        root = f"{self.prefix}/" if self.prefix else ""
        base = join(self.prefix, rel_dir)
        found = self.container.list_blobs(name_starts_with=f"{base}/" if base else None,
                                          include=["deleted"])
        for page in found.by_page():
            blobs = list(page)
            live = {b.name for b in blobs if not b.deleted}
            yield [self._gone(b.name[len(root):], b) for b in blobs
                   if b.deleted and b.name not in live]

    @staticmethod
    def _gone(rel: str, props: Any) -> FileMeta:
        when = props.deleted_time.timestamp() if props.deleted_time else 0.0
        return FileMeta(rel, props.size or 0, mtime=when, changed=when, version="")

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        return delete_each(self, old, lambda rel, _: self._client(rel).undelete_blob())

    def classify(self, exc: BaseException) -> Classified:
        if isinstance(exc, ResourceExistsError):
            return Classified(Kind.EXISTS)
        if isinstance(exc, ResourceNotFoundError) and (exc.status_code or 404) == 404:
            # The SDK says this of any copy whose source Azure could not check, whatever the cause.
            if getattr(exc, "error_code", None) == "ContainerNotFound":
                return Classified(Kind.PERMANENT, Scope.RUN)
            return Classified(Kind.NOT_FOUND)
        if isinstance(exc, ResourceModifiedError):
            return Classified(Kind.PRECONDITION)
        if isinstance(exc, HttpResponseError):
            status = int(exc.status_code or 0)
            raw = getattr(exc.response, "headers", None)
            headers = dict(raw) if raw is not None else None
            if getattr(exc, "error_code", None) == "InvalidBlockList":
                return Classified(Kind.NOT_FOUND)  # parts not committed for a week are dropped
            if getattr(exc, "error_code", None) == "AuthenticationFailed" or (
                    isinstance(exc, ClientAuthenticationError) and status in (0, 401)):
                # An expired SAS, a clock that is off, or a token this node could not get.
                return Classified(Kind.TRANSIENT, Scope.NODE)
            return http_class(status, retry_after(headers)) if status else Classified(
                Kind.TRANSIENT)
        if isinstance(exc, (ServiceRequestError, ServiceResponseError)):
            return Classified(Kind.TRANSIENT)
        return classify_os(exc)
