"""What the stores whose clients use requests share: Google Cloud and Azure."""

from __future__ import annotations

from typing import Any

import requests
from requests.adapters import HTTPAdapter
from requests.utils import DEFAULT_CA_BUNDLE_PATH

from rayferry.backends.base import POOL
from rayferry.backends.net import share


class Adapter(HTTPAdapter):
    """Checks servers against ca_bundle. Set on the session, requests would pass over it wherever
    REQUESTS_CA_BUNDLE is set."""

    def __init__(self, ca: str | None) -> None:
        super().__init__(pool_connections=64, pool_maxsize=POOL, max_retries=0)
        share(self.poolmanager)
        self.ca = ca

    def send(self, request: Any, stream: bool = False, timeout: Any = None, verify: Any = True,
             cert: Any = None, proxies: Any = None) -> requests.Response:
        # Some releases name no file for True, but count on a context of their own that has read
        # it. Ours has not: without a name it would trust nobody, and every request would fail.
        ca = self.ca or (DEFAULT_CA_BUNDLE_PATH if verify is True else verify)
        return super().send(request, stream, timeout, ca, cert, proxies)
