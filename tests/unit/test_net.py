"""Many connections opened at once, as copies inside a store do."""

import socket
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from urllib3 import PoolManager
from urllib3.exceptions import NewConnectionError
from urllib3.util.ssl_ import create_urllib3_context

from rayferry.backends.azure import Azure
from rayferry.backends.gcs import GCS
from rayferry.backends.net import SharedLookups, share
from rayferry.backends.s3 import S3
from rayferry.meta import Spec

MANY = 64
V4, V6 = (socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")


@pytest.fixture
def port() -> Iterator[int]:
    """A server whose replies wait for each other, so that none can have another's connection."""
    together = threading.Barrier(MANY)

    class Reply(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/together":
                together.wait(20)
            self.send_response(204)
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            pass

    class Server(ThreadingHTTPServer):
        request_queue_size = MANY

    server = Server(("127.0.0.1", 0), Reply)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server.server_port
    server.shutdown()


@pytest.fixture
def names(monkeypatch: pytest.MonkeyPatch) -> Callable[..., list[str]]:
    """Gives a name these addresses, and returns the list of look-ups made for it."""
    real = socket.getaddrinfo

    def give(name: str, *addresses: tuple[int, str]) -> list[str]:
        asked: list[str] = []

        def look(host: str, port: int, *args: Any, **kw: Any) -> Any:
            if host != name:
                return real(host, port, *args, **kw)
            asked.append(host)
            if not addresses:
                raise socket.gaierror(socket.EAI_AGAIN, "try again")
            return [(family, socket.SOCK_STREAM, 6, "", (at, port)) for family, at in addresses]

        monkeypatch.setattr(socket, "getaddrinfo", look)
        return asked
    return give


def get(manager: PoolManager, url: str) -> int:
    return manager.request("GET", url, retries=False, timeout=30).status


def test_connections_opened_at_once_share_a_look_up(port: int, names: Any) -> None:
    asked = names("store.one", V4)
    manager = PoolManager(maxsize=MANY)
    share(manager)
    with ThreadPoolExecutor(MANY) as pool:
        url = f"http://store.one:{port}/together"
        assert list(pool.map(lambda _: get(manager, url), range(MANY))) == [204] * MANY
    assert asked == ["store.one"]


def test_an_address_that_does_not_answer_is_not_the_only_one_tried(port: int, names: Any) -> None:
    """A host can have IPv6 addresses that this network does not reach."""
    asked = names("store.two", V6, V4)
    manager = PoolManager()
    share(manager)
    assert get(manager, f"http://store.two:{port}/") == 204
    assert len(asked) == 2


def test_a_look_up_that_fails_is_not_repeated_by_all_that_wait(names: Any) -> None:
    asked = names("store.three")
    manager = PoolManager(maxsize=MANY)
    share(manager)

    def fails(_: int) -> bool:
        with pytest.raises(NewConnectionError, match=r"store\.three"):
            get(manager, "http://store.three:1/")
        return True

    with ThreadPoolExecutor(MANY) as pool:
        assert all(pool.map(fails, range(MANY)))
    assert len(asked) <= 3


def test_ca_certificates_are_read_once(monkeypatch: pytest.MonkeyPatch) -> None:
    context, read = create_urllib3_context(), list[tuple[Any, ...]]()
    monkeypatch.setattr(type(context), "load_verify_locations", lambda _, *at: read.append(at))
    share(PoolManager(ssl_context=context))
    with ThreadPoolExecutor(8) as pool:
        for _ in pool.map(lambda _: context.load_verify_locations("ca.pem", None, None), range(8)):
            pass
    context.load_verify_locations("other.pem", None, None)
    assert read == [("ca.pem", None, None), ("other.pem", None, None)]


def test_the_stores_clients_open_connections_so(monkeypatch: pytest.MonkeyPatch) -> None:
    """Parts of these libraries that are not documented: a new release could move them."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("KEY", "a2V5")
    s3: Any = S3(Spec("s3://b/p", (("region", "us-east-1"),)))
    gcs: Any = GCS(Spec("gs://b/p", (("anonymous", "true"),)))
    azure: Any = Azure(Spec("az://c/p", (("account", "acct"), ("account_key_env", "KEY"))))
    adapters = [store.session.get_adapter("https://x") for store in (gcs, azure)]
    for manager in (s3.client._endpoint.http_session._manager, *(a.poolmanager for a in adapters)):
        assert manager.connection_pool_kw["ssl_context"]
        for pool in manager.pool_classes_by_scheme.values():
            assert issubclass(pool.ConnectionCls, SharedLookups)
