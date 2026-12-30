"""Helpers for tests that need real processes or a PostgreSQL they may crash."""

import asyncio
import contextlib
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg

WINDOWS = sys.platform == "win32"
PATIENCE = 20  # seconds; only a failing test ever waits this long


async def eventually(check):
    """Wait until `await check()` is truthy and return its value."""
    give_up = time.monotonic() + PATIENCE
    while not (value := await check()):
        assert time.monotonic() < give_up, f"still not true after {PATIENCE} s"
        await asyncio.sleep(0.02)
    return value


class WorkerProcess:
    def __init__(self, dsn, **settings):
        self.lines = []
        self._process = subprocess.Popen(
            [sys.executable, Path(__file__).with_name("worker_process.py")],
            env=os.environ | {"DATABASE_URL": dsn} | {k: str(v) for k, v in settings.items()},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            # Lets Windows deliver Ctrl+Break to this process and not to pytest.
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0,
        )
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()

    def _read(self):
        for line in self._process.stdout:
            self.lines.append(line.strip())

    async def said(self, start):
        """Wait for a line of output, handler event or log message, that begins like this."""

        async def check():
            dead = self.exit_code is not None  # look before reading the last lines
            if any(line.startswith(start) for line in self.lines):
                return True
            assert not dead, f"worker exited with {self.exit_code} before saying {start!r}"

        await eventually(check)

    @property
    def exit_code(self):
        return self._process.poll()

    def terminate(self):
        """Ask politely: SIGTERM, or its closest relative on Windows."""
        self._process.send_signal(signal.CTRL_BREAK_EVENT if WINDOWS else signal.SIGTERM)

    async def exited(self):
        async def check():
            return self.exit_code is not None

        await eventually(check)
        self._reader.join(5)
        return self.exit_code

    def close(self):
        self._process.kill()
        self._process.wait()
        self._reader.join(5)
        self._process.stdout.close()
        print("--- worker output", *self.lines, sep="\n")  # pytest shows it if the test failed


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
