"""Opening many connections to a store at once.

urllib3, which the S3, Google Cloud and Azure clients all use, reads the CA certificates and looks
up the host's address again for every connection. 2,048 connections to S3 kept 8 CPUs busy for
4.6 s that way, and take 0.5 s when they share both. A network may also allow few look-ups: EC2
drops what is over 1,024 packets a second from one interface, and whoever waits for a dropped one
waits 5 s or more.
"""

from __future__ import annotations

import random
import socket
import threading
import time
from typing import Any

from urllib3 import PoolManager
from urllib3.exceptions import HTTPError, NewConnectionError
from urllib3.util.ssl_ import create_urllib3_context

FRESH, FAILED = 5.0, 1.0  # seconds that a look-up is good for; S3's own say 5


class _Host:
    """The addresses of one host, looked up by one connection for all that need them."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.known: list[str] = []
        self.until = 0.0
        self.error: OSError | None = None

    def address(self, name: str, port: int) -> str:
        """Any of them, so that connections spread. Once there are some, nobody waits for more."""
        if time.monotonic() >= self.until and self.lock.acquire(blocking=not self.known):
            try:
                if time.monotonic() >= self.until:  # not if the one we waited for has looked
                    self._look(name, port)
            finally:
                self.lock.release()
        if not self.known:
            raise self.error or OSError(f"no address for {name}")
        return random.choice(self.known)

    def _look(self, name: str, port: int) -> None:
        try:
            found = socket.getaddrinfo(name, port, type=socket.SOCK_STREAM)
            self.known = [str(at[0]) for family, *_, at in found if family == found[0][0]]
            self.until = time.monotonic() + FRESH
        except OSError as exc:  # those that wait get the same answer, not a look-up each
            self.error, self.until = exc, time.monotonic() + FAILED


_hosts: dict[tuple[str, int], _Host] = {}


class SharedLookups:
    """Goes before a urllib3 connection class: connects to an address we have looked up."""

    _dns_host: str
    port: int

    def _new_conn(self) -> socket.socket:
        name = self._dns_host
        host = _hosts.setdefault((name, self.port), _Host())
        connect = super()._new_conn  # type: ignore[misc]
        try:
            self._dns_host = host.address(name, self.port)
            return connect()
        except OSError as exc:
            raise NewConnectionError(self, f"Failed to resolve {name!r}: {exc}") from exc  # type: ignore[arg-type]
        except HTTPError:
            host.until = 0.0
        finally:
            self._dns_host = name
        return connect()  # as it would have: every address in turn, of both families


def share(manager: PoolManager) -> None:
    """Have all of a manager's connections share look-ups and one set of CA certificates."""
    options: dict[str, Any] = manager.connection_pool_kw
    context = options.get("ssl_context") or create_urllib3_context()
    read, done, lock = context.load_verify_locations, set[tuple[Any, ...]](), threading.Lock()

    def once(*where: Any) -> None:
        with lock:
            if where not in done:
                read(*where)
                done.add(where)

    setattr(context, "load_verify_locations", once)  # noqa: B010
    options["ssl_context"] = context
    manager.pool_classes_by_scheme = {
        scheme: type(pool.__name__, (pool,), {"ConnectionCls": type(
            pool.ConnectionCls.__name__, (SharedLookups, pool.ConnectionCls), {})})
        for scheme, pool in manager.pool_classes_by_scheme.items()}
