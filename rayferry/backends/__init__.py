"""Backend registry: one client per (root, options) per process."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from functools import lru_cache

from rayferry.backends.base import AZURE_HOST, Backend, split_uri
from rayferry.meta import Spec


@contextlib.contextmanager
def _extra(name: str) -> Iterator[None]:
    """Say what to install when a store's packages are missing: they are optional."""
    try:
        yield
    except ModuleNotFoundError as exc:
        raise ModuleNotFoundError(f"{exc.name} is not installed: pip install 'rayferry[{name}]'",
                                  name=exc.name) from exc


@lru_cache(maxsize=64)
def open_backend(spec: Spec) -> Backend:
    scheme, netloc, _ = split_uri(spec.uri)
    if scheme in ("", "file"):
        from rayferry.backends.posixfs import Posix

        return Posix(spec)
    if scheme in ("s3", "s3a"):
        with _extra("s3"):
            from rayferry.backends.s3 import S3

        return S3(spec)
    if scheme in ("gs", "gcs"):
        with _extra("gcs"):
            from rayferry.backends.gcs import GCS

        return GCS(spec)
    if scheme in ("az", "abfs", "abfss") or AZURE_HOST.fullmatch(
            netloc.lower().partition("?")[0]):
        with _extra("azure"):
            from rayferry.backends.azure import Azure

        return Azure(spec)
    from rayferry.backends.fsspec_ import Fsspec

    return Fsspec(spec)
