"""Google Cloud Storage. Multipart uses the XML API through google-auth's AuthorizedSession."""

from __future__ import annotations

import os
import xml.etree.ElementTree as ET
from collections.abc import Iterator, Mapping, Sequence
from typing import Any
from urllib.parse import quote
from xml.sax.saxutils import escape

import google.auth
import requests
from google.api_core import exceptions as gexc
from google.auth import exceptions as auth_exc
from google.auth import impersonated_credentials
from google.auth.credentials import AnonymousCredentials
from google.auth.transport.requests import AuthorizedSession
from google.cloud import storage

from rayferry.backends.base import (
    Attrs,
    Caps,
    ChecksumMismatch,
    GiB,
    MiB,
    SourceChanged,
    TiB,
    Writer,
    b64crc,
    check_options,
    classify_os,
    crc_from_b64,
    delete_each,
    flag,
    http_class,
    join,
    option,
    retry_after,
    split_uri,
)
from rayferry.backends.requests_ import Adapter
from rayferry.meta import Classified, FileMeta, Kind, Scope, Spec, type_key

_FIELDS = ("content_type", "content_encoding", "cache_control", "content_disposition",
           "content_language")
_XML_HEADERS = {"content_type": "Content-Type", "content_encoding": "Content-Encoding",
                "cache_control": "Cache-Control", "content_disposition": "Content-Disposition",
                "content_language": "Content-Language"}


# google-cloud-storage documents None as "no retries" but annotates these parameters narrowly.
NO_RETRY: Any = None
NO_CHECKSUM: Any = None
TIMEOUT: Any = (10, 120)
SCOPE = "https://www.googleapis.com/auth/"


class GCSHTTPError(Exception):
    def __init__(self, status: int, body: str, headers: dict[str, str]) -> None:
        super().__init__(f"HTTP {status}: {body}")
        self.status, self.headers = status, headers


def _attrs(blob: storage.Blob) -> tuple[tuple[str, str], ...]:
    out = {f: getattr(blob, f) for f in _FIELDS if getattr(blob, f)}
    out.update({f"meta:{k}": v for k, v in (blob.metadata or {}).items()})
    return tuple(sorted(out.items()))


OPTIONS = frozenset({
    "anonymous", "ca_bundle", "checksums", "endpoint", "impersonate", "keep_mtime",
    "kms_key_name", "project",
    "storage_class", "user_project",
})


class GCS:
    def __init__(self, spec: Spec) -> None:
        check_options(spec, OPTIONS, headers=True)
        self.keep_mtime = flag(spec, "keep_mtime")  # files' times kept in meta:mtime
        self.mtime_rfc3339 = True  # rclone's form for it here
        _, self.bucket_name, self.prefix = split_uri(spec.uri)
        self.spec = spec
        emulator, project = os.environ.get("STORAGE_EMULATOR_HOST"), "rayferry"
        # The last is the client library's own, which must not get past the check below.
        api = option(spec, "endpoint") or emulator or os.environ.get("API_ENDPOINT_OVERRIDE")
        self.identity = option(spec, "impersonate")
        if flag(spec, "anonymous", bool(emulator)):
            creds: Any = AnonymousCredentials()
        else:
            if api and not api.startswith("https://"):
                raise ValueError(f"endpoint {api} is not https, so credentials would cross the "
                                 "network in the clear. For an emulator, add anonymous=true")
            # To act as another account takes a wider scope than to use the storage.
            creds, project = google.auth.default(scopes=[SCOPE + (
                "cloud-platform" if self.identity else "devstorage.full_control")])
            if self.identity:
                creds = impersonated_credentials.Credentials(
                    creds, self.identity, [SCOPE + "devstorage.full_control"])
        project = option(spec, "project") or project
        self.session = AuthorizedSession(creds)
        adapter = Adapter(option(spec, "ca_bundle"))
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.client = storage.Client(project=project, credentials=creds, _http=self.session,
                                     client_options={"api_endpoint": api} if api else None)
        self.user_project = option(spec, "user_project")
        self.bucket = self.client.bucket(self.bucket_name, user_project=self.user_project)
        self.xml = (api or "https://storage.googleapis.com").rstrip("/")
        self.kms = option(spec, "kms_key_name")
        self.storage_class = option(spec, "storage_class")
        self.endpoint = f"gs://{self.bucket_name}"
        self.network = True
        self.caps = Caps(
            multipart=True, min_part=5 * MiB, max_part=5 * GiB, max_parts=10_000,
            max_object=5 * TiB, seekable=True, conditional=True, native_crc=True,
            key_limit=1024, delete_batch=100, copy_part=False,
            always_crc=flag(spec, "checksums", True),
        )

    def key(self, rel: str) -> str:
        return join(self.prefix, rel)

    def _base(self, rel_dir: str = "") -> str:
        base = join(self.prefix, rel_dir)
        return f"{base}/" if base else ""

    def _meta(self, rel: str, blob: storage.Blob) -> FileMeta:
        modified = blob.updated.timestamp() if blob.updated else 0.0
        return FileMeta(
            rel=rel, size=blob.size or 0, mtime=modified, changed=modified,
            version=str(blob.generation) if blob.generation else None,
            type_key=type_key(rel, blob.content_type, blob.storage_class or "",
                              "kms" if blob.kms_key_name else ""),
            crc32c=crc_from_b64(blob.crc32c), attrs=_attrs(blob),
        )

    def stat_root(self) -> str:
        if not self.prefix:
            return "dir"
        children = self.client.list_blobs(self.bucket, prefix=self._base(), max_results=1,
                                          retry=NO_RETRY)
        if any(True for _ in children):
            return "dir"
        return "file" if self.head("") is not None else "missing"

    def peek(self) -> list[FileMeta]:
        return self.list_range("", None, 1000)[0]

    def list_dir(self, rel_dir: str) -> tuple[list[FileMeta], list[str]]:
        return self.list_some(rel_dir, (), 1 << 62)[:2]

    def list_some(self, rel_dir: str, rest: tuple[str, ...], limit: int,
                  ) -> tuple[list[FileMeta], list[str], list[tuple[str, ...]]]:
        """All of it: GCS is listed by range, except for a destination that ignores case."""
        root, base = self._base(), self._base(rel_dir)
        found = self.client.list_blobs(self.bucket, prefix=base or None, delimiter="/",
                                       page_size=1000, retry=NO_RETRY)
        files = [self._meta(b.name[len(root):], b) for b in found if b.name != base]
        prefixes: set[str] = set(getattr(found, "prefixes", set()))
        if f"{base}/" in prefixes:
            # Names such as "a//b": no folder has an empty name, so take all of them now.
            prefixes.remove(f"{base}/")
            files += [self._meta(b.name[len(root):], b) for b in self.client.list_blobs(
                self.bucket, prefix=f"{base}/", page_size=1000, retry=NO_RETRY)]
        return files, [p[len(root):].rstrip("/") for p in sorted(prefixes)], []

    def folders_after(self, rel_dir: str, after: str) -> list[str]:
        root = self._base()
        found = self.client.list_blobs(self.bucket, prefix=self._base(rel_dir) or None,
                                       delimiter="/", start_offset=root + after, page_size=1000,
                                       retry=NO_RETRY)
        page = next(found.pages, None)  # one request; the page's prefixes come with it
        # start_offset includes the folder that holds `after`; S3's StartAfter leaves it out.
        return sorted(q for p in (page.prefixes if page else ()) if (q := p[len(root):]) > after)

    def list_range(self, lo: str, hi: str | None, limit: int) -> tuple[list[FileMeta], bool]:
        root = self._base()
        # end_offset is exclusive, so ask for everything below hi's successor and stop past hi.
        end = root + hi[:-1] + chr(ord(hi[-1]) + 1) if hi and ord(hi[-1]) < 0x10FFFF else None
        blobs = self.client.list_blobs(
            self.bucket, prefix=root or None, start_offset=root + lo if lo else None,
            end_offset=end, page_size=1000, retry=NO_RETRY)
        out: list[FileMeta] = []
        for blob in blobs:
            rel = blob.name[len(root):]
            if rel == lo:  # start_offset is inclusive; ranges are start-after
                continue
            if hi is not None and rel > hi:
                return out, False
            out.append(self._meta(rel, blob))
            if len(out) >= limit:
                return out, True
        return out, False

    def head(self, rel: str) -> FileMeta | None:
        blob = self.bucket.get_blob(self.key(rel), retry=NO_RETRY)
        return None if blob is None else self._meta(rel, blob)

    def read(
        self, rel: str, start: int, end: int | None, version: str | None,
    ) -> tuple[bytes, dict[str, str]]:
        kw: dict[str, Any] = {"raw_download": True, "checksum": NO_CHECKSUM, "retry": NO_RETRY}
        if version:
            kw["if_generation_match"] = int(version)
        if start or end is not None:  # GCS ranges are inclusive at the end
            kw.update(start=start, end=None if end is None else end - 1)
        data = self.bucket.blob(self.key(rel)).download_as_bytes(**kw)
        if end is not None and len(data) != end - start:
            raise SourceChanged(f"{rel}: expected {end - start} bytes, got {len(data)}")
        return data, {}

    def _blob(self, rel: str, attrs: Attrs) -> storage.Blob:
        blob = self.bucket.blob(self.key(rel), kms_key_name=self.kms)
        for field in _FIELDS:
            if attrs.get(field):
                setattr(blob, field, attrs[field])
        meta = {k[5:]: v for k, v in attrs.items() if k.startswith("meta:")}
        if meta:
            blob.metadata = meta
        if self.storage_class:
            blob.storage_class = self.storage_class
        return blob

    def write(
        self, rel: str, data: bytes, attrs: Attrs, meta: FileMeta, no_clobber: bool,
        crc: int | None,
    ) -> None:
        blob = self._blob(rel, attrs)
        if crc is not None:
            blob.crc32c = b64crc(crc)  # sent with the upload; the server rejects a mismatch
        try:
            blob.upload_from_string(
                data, content_type=attrs.get("content_type") or "application/octet-stream",
                if_generation_match=0 if no_clobber else None, checksum=NO_CHECKSUM, retry=NO_RETRY)
        except gexc.PreconditionFailed as exc:
            raise FileExistsError(rel) from exc

    def open_write(self, rel: str, attrs: Attrs, meta: FileMeta) -> Writer:
        raise NotImplementedError("GCS uses multipart uploads for large files")

    def mkdir(self, rel_dir: str) -> None:
        return None

    def flush(self) -> None:
        return None

    def _url(self, rel: str) -> str:
        return f"{self.xml}/{self.bucket_name}/{quote(self.key(rel), safe='/~')}"

    def _request(self, method: str, url: str, **kw: Any) -> requests.Response:
        headers = kw.pop("headers", {})
        if self.user_project:
            headers["x-goog-user-project"] = self.user_project
        resp = self.session.request(method, url, headers=headers, timeout=TIMEOUT, **kw)
        if resp.status_code >= 300:
            raise GCSHTTPError(resp.status_code, resp.text[:300], dict(resp.headers))
        return resp

    def mpu_start(self, rel: str, attrs: Attrs, meta: FileMeta, crc: bool) -> str:
        headers = {h: attrs[k] for k, h in _XML_HEADERS.items() if attrs.get(k)}
        headers.update({f"x-goog-meta-{k[5:]}": v for k, v in attrs.items()
                        if k.startswith("meta:")})
        if self.storage_class:
            headers["x-goog-storage-class"] = self.storage_class
        if self.kms:
            headers["x-goog-encryption-kms-key-name"] = self.kms
        resp = self._request("POST", self._url(rel) + "?uploads", headers=headers)
        node = ET.fromstring(resp.content).find(".//{*}UploadId")
        if node is None or not node.text:
            raise GCSHTTPError(500, "no UploadId in response", {})
        return node.text

    def mpu_part(
        self, rel: str, upload_id: str, number: int, offset: int, data: bytes, crc: int | None,
    ) -> str:
        headers = {"x-goog-hash": f"crc32c={b64crc(crc)}"} if crc is not None else {}
        resp = self._request(
            "PUT", f"{self._url(rel)}?partNumber={number}&uploadId={quote(upload_id)}",
            data=data, headers=headers)
        return resp.headers["ETag"]

    def mpu_complete(
        self, rel: str, upload_id: str, parts: Sequence[tuple[int, str, int, int | None]],
        attrs: Attrs, meta: FileMeta, crc: int | None, no_clobber: bool,
    ) -> None:
        body = "".join(f"<Part><PartNumber>{n}</PartNumber><ETag>{escape(etag)}</ETag></Part>"
                       for n, etag, _, _ in sorted(parts))
        # GCS refuses preconditions on this request, so look just before it. What someone else
        # writes in the moment between the two is replaced.
        if no_clobber and (now := self.head(rel)) is not None:
            if crc is None or (now.size, now.crc32c) != (meta.size, crc):
                raise FileExistsError(rel)
            self.mpu_abort(rel, upload_id)  # an earlier try went through; its reply was lost
            return
        try:
            resp = self._request("POST", f"{self._url(rel)}?uploadId={quote(upload_id)}",
                                 data=f"<CompleteMultipartUpload>{body}</CompleteMultipartUpload>")
        except GCSHTTPError as exc:
            now = self.head(rel) if exc.status == 404 and crc is not None else None
            if now is None or (now.size, now.crc32c) != (meta.size, crc):
                raise
            return  # as above
        if crc is None:
            return
        made = crc_from_b64(dict(h.strip().split("=", 1) for h in resp.headers.get(
            "x-goog-hash", "").split(",") if "=" in h).get("crc32c"))
        if made == crc:
            return
        try:
            now = self.head(rel)
            if made is None and now is not None and now.crc32c == crc:
                return  # a server that does not send the hash
            # Ours, and not what it should be, so it goes if the hash shows which it is.
            left = now is not None and (made is None or (
                now.crc32c == made and bool(self.delete({rel: now.version}))))
        except Exception:
            if not no_clobber:
                raise
            left = True
        if left and no_clobber:  # a retry would take it for someone else's, and skip the file
            raise RuntimeError(f"{rel}: the copy made there may be damaged; delete it and rerun")
        raise ChecksumMismatch(rel)

    def mpu_abort(self, rel: str, upload_id: str) -> None:
        try:
            self._request("DELETE", f"{self._url(rel)}?uploadId={quote(upload_id)}")
        except GCSHTTPError as exc:
            if exc.status != 404:
                raise

    def can_copy_from(self, src: object) -> bool:
        return (isinstance(src, GCS) and src.xml == self.xml
                and src.identity == self.identity)

    def copy(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        assert isinstance(src, GCS)
        source = src.bucket.blob(src.key(rel))
        # GCS copies the source's headers and metadata only if told nothing about the new object.
        dest = self._blob(rel, dict(meta.attrs) if self.kms or self.storage_class else {})
        token = None
        try:
            while True:
                token, _, _ = dest.rewrite(
                    source, token=token,
                    if_source_generation_match=int(meta.version) if meta.version else None,
                    if_generation_match=0 if no_clobber else None, retry=NO_RETRY)
                if token is None:
                    return
        except gexc.PreconditionFailed as exc:
            if no_clobber and self.head(rel) is not None:
                raise FileExistsError(rel) from exc
            raise SourceChanged(rel) from exc

    def copy_part(
        self, src: object, rel: str, upload_id: str, number: int, start: int, end: int,
        version: str | None,
    ) -> str:
        raise NotImplementedError("GCS rewrites whole objects server-side")

    def rename_from(self, src: object, rel: str, meta: FileMeta, no_clobber: bool) -> None:
        raise NotImplementedError("GCS has no rename")

    def delete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        return delete_each(self, old, lambda rel, version: self.bucket.delete_blob(
            self.key(rel), if_generation_match=int(version) if version else None,
            retry=NO_RETRY))

    def restore(self, rel: str, days: int, tier: str) -> str:
        raise NotImplementedError("Google Cloud Storage keeps nothing archived out of reach")

    def deleted(self, rel_dir: str) -> Iterator[list[FileMeta]]:
        """Soft-deleted objects, the newest generation of each name. A name's generations may
        go on into the next page: names before a page's last are complete."""
        root, newest = self._base(), dict[str, storage.Blob]()
        found = self.client.list_blobs(self.bucket, prefix=self._base(rel_dir) or None,
                                       soft_deleted=True, page_size=1000, retry=NO_RETRY)
        for page in found.pages:
            for b in page:
                if b.name not in newest or (b.generation or 0) > (newest[b.name].generation or 0):
                    newest[b.name] = b
            yield self._soft(root, newest, max(newest, default=None))
        yield self._soft(root, newest, None)

    @staticmethod
    def _soft(root: str, newest: dict[str, storage.Blob], last: str | None) -> list[FileMeta]:
        out = []
        for name in sorted(n for n in newest if last is None or n < last):
            b = newest.pop(name)
            when = b.soft_delete_time.timestamp() if b.soft_delete_time else 0.0
            out.append(FileMeta(name[len(root):], b.size or 0, mtime=when, changed=when,
                                version=str(b.generation)))
        return out

    def undelete(self, old: Mapping[str, str | None]) -> dict[str, str]:
        """Restore each soft-deleted generation, unless a live object has its name now."""
        return delete_each(self, old, lambda rel, generation: self.bucket.restore_blob(
            self.key(rel), generation=int(generation or 0), if_generation_match=0,
            retry=NO_RETRY))

    def classify(self, exc: BaseException) -> Classified:
        if isinstance(exc, GCSHTTPError):
            return http_class(exc.status, retry_after(exc.headers))
        if isinstance(exc, gexc.GoogleAPICallError):
            resp = exc.response
            headers = dict(resp.headers) if resp is not None and hasattr(resp, "headers") else None
            return http_class(int(exc.code or 500), retry_after(headers))
        if isinstance(exc, auth_exc.InvalidOperation):  # anonymous, and this one is not public
            return Classified(Kind.PERMANENT)
        if isinstance(exc, auth_exc.DefaultCredentialsError):
            return Classified(Kind.PERMANENT, Scope.RUN)
        if isinstance(exc, auth_exc.RefreshError):
            return Classified(Kind.TRANSIENT, Scope.NODE)
        if isinstance(exc, (auth_exc.TransportError, requests.exceptions.RequestException)):
            return Classified(Kind.TRANSIENT)
        return classify_os(exc)
