"""A PostgreSQL server that may be crashed at will."""

import contextlib
import socket
import subprocess
import time
import uuid

import psycopg


class CrashablePostgres:
    """A private PostgreSQL container, so crashing it disturbs nobody else."""

    def __init__(self):
        self.name = f"relayq-test-{uuid.uuid4().hex[:12]}"
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.dsn = f"postgresql://relayq@127.0.0.1:{port}/relayq"
        try:
            _docker(
                "run", "--detach", "--name", self.name,
                "--env", "POSTGRES_USER=relayq", "--env", "POSTGRES_HOST_AUTH_METHOD=trust",
                "--publish", f"127.0.0.1:{port}:5432", "postgres:16",
            )  # fmt: skip
            self._wait_until_ready()
        except BaseException:
            self.close()
            raise

    def crash(self):
        _docker("kill", self.name)  # SIGKILL: no clean shutdown, recovery on start

    def start(self):
        _docker("start", self.name)
        self._wait_until_ready()

    def close(self):
        _docker("rm", "--force", "--volumes", self.name)

    def _wait_until_ready(self):
        give_up = time.monotonic() + 60
        while True:
            with contextlib.suppress(psycopg.OperationalError):
                psycopg.connect(self.dsn, connect_timeout=2).close()
                return
            assert time.monotonic() < give_up, "PostgreSQL did not start"
            time.sleep(0.1)


def _docker(*args):
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=120)
