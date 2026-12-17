"""Backend registry: one client per (root, options) per process."""

from __future__ import annotations

from functools import lru_cache

from rayferry.backends.base import AZURE_HOST, Backend, split_uri
from rayferry.meta import Spec


@lru_cache(maxsize=64)
def open_backend(spec: Spec) -> Backend:
    scheme, netloc, _ = split_uri(spec.uri)
    if scheme in ("", "file"):
        from rayferry.backends.posixfs import Posix

        return Posix(spec)
    if scheme in ("s3", "s3a"):
        from rayferry.backends.s3 import S3

        return S3(spec)
    if scheme in ("gs", "gcs"):
        from rayferry.backends.gcs import GCS

        return GCS(spec)
    if scheme in ("az", "abfs", "abfss") or AZURE_HOST.fullmatch(
            netloc.lower().partition("?")[0]):
        from rayferry.backends.azure import Azure

        return Azure(spec)
    from rayferry.backends.fsspec_ import Fsspec

    return Fsspec(spec)
