"""Helpers for tests that need real worker processes."""

import asyncio
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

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
