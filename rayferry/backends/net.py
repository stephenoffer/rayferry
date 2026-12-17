"""Opening many connections to a store at once.

urllib3, which the S3, Google Cloud and Azure clients all use, reads the CA certificates and looks
up the host's address again for every connection. 2,048 connections to S3 kept 8 CPUs busy for
4.6 s that way, and take 0.5 s when they share both. A network may also allow few look-ups: EC2
drops what is over 1,024 packets a second from one interface, and whoever waits for a dropped one
waits 5 s or more.
"""

from __future__ import annotations

import contextlib
import logging
import random
import socket
import threading
import time
from functools import lru_cache
from typing import Any, cast

from urllib3 import PoolManager
from urllib3.exceptions import HTTPError, NewConnectionError
from urllib3.util.connection import allowed_gai_family
from urllib3.util.ssl_ import create_urllib3_context

log = logging.getLogger("rayferry")
TRIES = 3  # addresses tried for a connection, before the request counts as failed

FRESH, FAILED = 5.0, 1.0  # seconds that a look-up is good for; S3's own say 5


class _Host:
    """The addresses of one host, looked up by one connection for all that need them."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.known: list[list[str]] = []  # by family, IPv6 or IPv4, the preferred one first
        self.until = 0.0
        self.error: OSError | None = None

    def address(self, name: str, port: int, tried: list[str]) -> str:
        """Any that was not tried, so that connections spread, and of the other family the
        second time. Once there are some, nobody waits for a new look-up."""
        if time.monotonic() >= self.until and self.lock.acquire(blocking=not self.known):
            try:
                if time.monotonic() >= self.until:  # not if the one we waited for has looked
                    self._look(name, port)
            finally:
                self.lock.release()
        if not self.known:
            raise self.error or OSError(f"no address for {name}")
        family = self.known[len(tried) % len(self.known)]
        return random.choice([at for at in family if at not in tried] or family)

    def _look(self, name: str, port: int) -> None:
        try:
            found: dict[int, list[str]] = {}
            for family, *_, at in socket.getaddrinfo(name, port, allowed_gai_family(),
                                                     socket.SOCK_STREAM):
                found.setdefault(family, []).append(str(at[0]))
            self.known, self.until = list(found.values()), time.monotonic() + FRESH
        except OSError as exc:  # those that wait get the same answer, not a look-up each
            self.error, self.until = exc, time.monotonic() + FAILED


_hosts: dict[tuple[str, int], _Host] = {}


class SharedLookups:
    """Goes before a urllib3 connection class: connects to an address we have looked up."""

    _dns_host: str
    port: int

    def _new_conn(self) -> socket.socket:
        name = self._dns_host
        host, tried = _hosts.setdefault((name, self.port), _Host()), list[str]()
        for _ in range(TRIES - 1):
            with contextlib.suppress(HTTPError):
                return self._connect(name, host, tried)
        return self._connect(name, host, tried)

    def _connect(self, name: str, host: _Host, tried: list[str]) -> socket.socket:
        try:
            self._dns_host = host.address(name, self.port, tried)
        except OSError as exc:
            raise NewConnectionError(
                cast(Any, self), f"Failed to resolve {name!r}: {exc}") from exc
        tried.append(self._dns_host)
        try:
            return cast(Any, super())._new_conn()
        finally:  # the name is what the server's certificate is checked against
            self._dns_host = name


def share(manager: PoolManager) -> None:
    """Have all of a manager's connections share look-ups and one set of CA certificates."""
    options: dict[str, Any] = manager.connection_pool_kw
    context = options.get("ssl_context") or create_urllib3_context()
    read, done, lock = context.load_verify_locations, set[tuple[Any, ...]](), threading.Lock()

    def once(*where: Any, **named: Any) -> None:
        what = (*where, *sorted(named.items()))
        with lock:
            if what not in done:
                read(*where, **named)
                done.add(what)

    setattr(context, "load_verify_locations", once)  # noqa: B010
    options["ssl_context"] = context
    manager.pool_classes_by_scheme = {
        scheme: type(pool.__name__, (pool,), {"ConnectionCls": type(
            pool.ConnectionCls.__name__, (SharedLookups, pool.ConnectionCls), {})})
        for scheme, pool in manager.pool_classes_by_scheme.items()}


def share_botocore(client: Any) -> None:
    """The same for a boto3 client, which keeps its manager to itself."""
    try:
        manager = client._endpoint.http_session._manager
    except AttributeError:
        _moved()
        return
    share(manager)


@lru_cache
def _moved() -> None:
    log.warning("this release of botocore keeps its connections where rayferry does not find "
                "them: opening many at once takes longer")
