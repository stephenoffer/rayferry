"""Many connections opened at once, as copies inside a store do."""

import socket
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
import requests
from botocore.exceptions import EndpointConnectionError
from urllib3 import PoolManager
from urllib3.exceptions import NewConnectionError
from urllib3.util.ssl_ import create_urllib3_context

from rayferry.backends.azure import Azure
from rayferry.backends.gcs import GCS
from rayferry.backends.net import SharedLookups, _Host, share, share_botocore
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
    """A host can have IPv6 addresses that this network does not reach. Nor does each
    connection that meets one look the name up again."""
    asked = names("store.two", V6, V4)
    manager = PoolManager(maxsize=MANY)
    share(manager)
    with ThreadPoolExecutor(MANY) as pool:
        url = f"http://store.two:{port}/together"
        assert list(pool.map(lambda _: get(manager, url), range(MANY))) == [204] * MANY
    assert asked == ["store.two"]


def test_no_address_is_tried_twice_while_there_are_others(names: Any) -> None:
    names("store.four", V4, (socket.AF_INET, "127.0.0.2"), (socket.AF_INET, "127.0.0.3"))
    for _ in range(20):
        host, tried = _Host(), list[str]()
        for _ in range(4):
            tried.append(host.address("store.four", 1, tried))
        assert len(set(tried[:3])) == 3 and tried[3] in tried[:3]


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
    context, read = create_urllib3_context(), list[Any]()
    monkeypatch.setattr(type(context), "load_verify_locations",
                        lambda _, *at, **kw: read.append(at or kw))
    share(PoolManager(ssl_context=context))
    with ThreadPoolExecutor(8) as pool:
        for _ in pool.map(lambda _: context.load_verify_locations("ca.pem", None, None), range(8)):
            pass
    context.load_verify_locations(cafile="other.pem")  # as botocore does for a proxy's
    context.load_verify_locations(cafile="other.pem")
    assert read == [("ca.pem", None, None), {"cafile": "other.pem"}]


@pytest.fixture
def stores(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any, Any]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("KEY", "a2V5")
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    return (S3(Spec("s3://b/p", (("region", "us-east-1"),))),
            GCS(Spec("gs://b/p", (("anonymous", "true"),))),
            Azure(Spec("az://c/p", (("account", "acct"), ("account_key_env", "KEY")))))


def test_every_client_has_certificates_to_trust(stores: tuple[Any, Any, Any],
                                                monkeypatch: pytest.MonkeyPatch) -> None:
    """Some releases of requests leave them to a context of their own. With ours in its place
    every connection to Google Cloud and Azure would have failed."""
    opened: list[Any] = []

    def look(self: Any) -> socket.socket:
        opened.append(self)
        raise NewConnectionError(self, "far enough")

    monkeypatch.setattr(SharedLookups, "_new_conn", look)
    s3, gcs, azure = stores
    with pytest.raises(EndpointConnectionError):
        s3.client.list_buckets()
    for store in (gcs, azure):
        with pytest.raises(requests.ConnectionError, match="far enough"):
            store.session.get("https://store.test")
    assert len(opened) >= 3 and all(c.ca_certs for c in opened)
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", __file__)  # any file: a company's own list
    with pytest.raises(requests.ConnectionError, match="far enough"):
        gcs.session.get("https://store.test")
    assert opened[-1].ca_certs == __file__


def test_the_stores_clients_open_connections_so(stores: tuple[Any, Any, Any]) -> None:
    """Parts of these libraries that are not documented: a new release could move them."""
    s3, gcs, azure = stores
    adapters = [store.session.get_adapter("https://x") for store in (gcs, azure)]
    for manager in (s3.client._endpoint.http_session._manager, *(a.poolmanager for a in adapters)):
        assert manager.connection_pool_kw["ssl_context"]
        for pool in manager.pool_classes_by_scheme.values():
            assert issubclass(pool.ConnectionCls, SharedLookups)


def test_a_botocore_that_keeps_its_connections_elsewhere_still_works(
        caplog: pytest.LogCaptureFixture) -> None:
    for _ in range(2):
        share_botocore(object())
    assert len([r for r in caplog.records if "botocore" in r.message]) == 1
