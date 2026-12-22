"""A real Postgres for the tests that need one. Opt-in:

    PG_INTEGRATION=1 pytest            starts and removes its own postgres:17-alpine container (needs docker)
    TEST_DATABASE_URL=postgres://...   uses a server that is already there (a user allowed to create databases)

Every test gets its own empty database, dropped afterwards. FreezableProxy sits between a client and the server to
simulate a database that stops answering without closing anything.
"""

import contextlib
import os
import socket
import subprocess
import threading
import time
import uuid
from urllib.parse import urlsplit, urlunsplit

import pytest

IMAGE = "postgres:17-alpine"


def _docker(*args, timeout=120):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=timeout).stdout.strip()


def _wait_for_server(url: str, seconds: float = 90) -> None:
    import psycopg

    deadline = time.monotonic() + seconds
    while True:
        try:
            with psycopg.connect(url, connect_timeout=3):
                return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)  # waiting for a container to start


@contextlib.contextmanager
def server():
    """The URL of an admin connection to a usable Postgres; skips the test when none was asked for."""
    url = os.environ.get("TEST_DATABASE_URL")
    if url:
        yield url
        return
    if not os.environ.get("PG_INTEGRATION"):
        pytest.skip("needs Postgres: set PG_INTEGRATION=1 (docker) or TEST_DATABASE_URL")
    name = f"email-pg-test-{os.getpid()}"
    password = uuid.uuid4().hex
    _docker(
        "run", "-d", "--name", name, "--memory", "256m", "-e", f"POSTGRES_PASSWORD={password}",
        "-p", "127.0.0.1::5432", IMAGE, timeout=300,
    )  # fmt: skip
    try:
        port = _docker("port", name, "5432/tcp").splitlines()[0].rsplit(":", 1)[1]
        url = f"postgres://postgres:{password}@127.0.0.1:{port}/postgres"
        _wait_for_server(url)
        yield url
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True, timeout=120)


@contextlib.contextmanager
def fresh_database(admin_url: str):
    """The URL of a new, empty database; dropped (with its connections) afterwards."""
    import psycopg

    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(admin_url, autocommit=True, connect_timeout=10) as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
    try:
        yield urlunsplit(urlsplit(admin_url)._replace(path=f"/{name}"))
    finally:
        with psycopg.connect(admin_url, autocommit=True, connect_timeout=10) as admin:
            admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


class FreezableProxy:
    """A TCP forwarder. freeze(): bytes are no longer passed on, nothing is closed (a silent network or server)."""

    def __init__(self, url: str):
        parts = urlsplit(url)
        self._target = (parts.hostname, parts.port or 5432)
        self._flowing = threading.Event()
        self._flowing.set()
        self._sockets = []
        self._listener = socket.create_server(("127.0.0.1", 0))
        userinfo = parts.netloc.rsplit("@", 1)[0]
        self.url = urlunsplit(parts._replace(netloc=f"{userinfo}@127.0.0.1:{self._listener.getsockname()[1]}"))
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            upstream = socket.create_connection(self._target, timeout=10)
            upstream.settimeout(None)
            self._sockets += [client, upstream]
            for a, b in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pump, args=(a, b), daemon=True).start()

    def _pump(self, source, sink):
        try:
            while data := source.recv(65536):
                self._flowing.wait()
                sink.sendall(data)
        except OSError:
            pass
        finally:
            for s in (source, sink):
                with contextlib.suppress(OSError):
                    s.shutdown(socket.SHUT_RDWR)

    def freeze(self):
        self._flowing.clear()

    def thaw(self):
        self._flowing.set()

    def close(self):
        self.thaw()
        self._listener.close()
        for s in self._sockets:
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)
            s.close()
