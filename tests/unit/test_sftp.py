"""Whether an SFTP server is the right one is settled before it sees a password."""

import contextlib
import socket
import threading
from collections.abc import Iterator
from pathlib import Path

import paramiko
import pytest
from paramiko.common import AUTH_SUCCESSFUL, OPEN_SUCCEEDED

from rayferry.backends.fsspec_ import Fsspec
from rayferry.meta import Spec


class Server(paramiko.ServerInterface):
    def __init__(self) -> None:
        self.key = paramiko.ECDSAKey.generate()
        self.passwords: list[str] = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self) -> None:
        with contextlib.suppress(OSError):  # closed at the end of the test
            while True:
                transport = paramiko.Transport(self.listener.accept()[0])
                transport.add_server_key(self.key)
                transport.set_subsystem_handler("sftp", paramiko.SFTPServer)
                with contextlib.suppress(paramiko.SSHException, EOFError):
                    transport.start_server(server=self)

    def get_allowed_auths(self, username: str) -> str:
        return "password"

    def check_auth_password(self, username: str, password: str) -> int:
        self.passwords.append(password)
        return AUTH_SUCCESSFUL

    def check_channel_request(self, kind: str, chanid: int) -> int:
        return OPEN_SUCCEEDED


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Iterator[Server]:
    monkeypatch.setenv("SFTP_PW", "hunter2")
    s = Server()
    yield s
    s.listener.close()


def connect(server: Server, known: Path, *options: tuple[str, str]) -> Fsspec:
    return Fsspec(Spec(f"sftp://me@127.0.0.1:{server.port}/data", (
        ("known_hosts", str(known)), ("password_env", "SFTP_PW"), *options)))


def line(server: Server, key: paramiko.PKey) -> str:
    return f"[127.0.0.1]:{server.port} {key.get_name()} {key.get_base64()}\n"


def test_an_unknown_server_gets_no_password(server: Server, tmp_path: Path) -> None:
    """fsspec takes any key it is shown: whoever answered at that address got the password."""
    known = tmp_path / "known_hosts"
    known.write_text("")
    with pytest.raises(ValueError, match="right server"):
        connect(server, known)
    known.write_text(line(server, paramiko.ECDSAKey.generate()))  # not the key it had
    with pytest.raises(ValueError, match="right server"):
        connect(server, known)
    with pytest.raises(ValueError, match="right server"):  # nor may auto_add replace one
        connect(server, known, ("host_key_policy", "auto_add"))
    assert server.passwords == []


def test_a_known_server_does(server: Server, tmp_path: Path) -> None:
    known = tmp_path / "known_hosts"
    known.write_text(line(server, server.key))
    store = connect(server, known)
    assert server.passwords == ["hunter2"] and store.prefix == "/data"
    assert "hunter2" not in store.endpoint


def test_a_chained_address_is_no_way_around_that(server: Server) -> None:
    """fsspec would open the inner address itself, and trust whoever answers."""
    with pytest.raises(ValueError, match="chained"):
        Fsspec(Spec(f"simplecache::sftp://me@127.0.0.1:{server.port}/data", (
            ("password_env", "SFTP_PW"),)))
    assert server.passwords == []


def test_any_server_will_do_only_if_asked(server: Server, tmp_path: Path) -> None:
    known = tmp_path / "known_hosts"
    known.write_text("")
    connect(server, known, ("host_key_policy", "auto_add"))
    assert server.passwords == ["hunter2"]
    with pytest.raises(ValueError, match="host_key_policy"):
        connect(server, known, ("host_key_policy", "warning"))
