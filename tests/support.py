"""Helpers for tests that need real worker processes."""

import asyncio
import contextlib
import os
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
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


@dataclass
class Request:
    line: str
    headers: dict[str, str]
    body: bytes


def answer(status, *headers, body=b""):
    lines = [f"HTTP/1.1 {status} X", f"content-length: {len(body)}", *headers, "", ""]
    return "\r\n".join(lines).encode() + body


class HttpServer:
    """A customer's server. Gives the listed answers in order and repeats the last one.

    An answer is the raw bytes to send, or None to never answer.
    """

    def __init__(self, *answers, ssl=None):
        self.requests: list[Request] = []
        self.connections = 0
        self._answers = list(answers)
        self._ssl = ssl

    async def __aenter__(self):
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0, ssl=self._ssl)
        self.port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/hook"
        return self

    async def __aexit__(self, *_):
        self._server.close()

    async def _serve(self, reader, writer):
        self.connections += 1
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
                line, *rest = head.split("\r\n")[:-2]
                headers = {k.lower(): v.strip() for k, _, v in (h.partition(":") for h in rest)}
                body = await reader.readexactly(int(headers.get("content-length", 0)))
                self.requests.append(Request(line, headers, body))
                reply = self._answers.pop(0) if len(self._answers) > 1 else self._answers[0]
                if reply is None:
                    await reader.read()  # until the other side gives up
                    break
                writer.write(reply)
                await writer.drain()
        writer.close()


class Process:
    """A Python program that runs until it is told to stop."""

    def __init__(self, *arguments, env):
        self.lines = []
        self._process = subprocess.Popen(
            [sys.executable, *arguments],
            env=os.environ | {k: str(v) for k, v in env.items()},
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
            for line in self.lines:
                if line.startswith(start):
                    return line
            assert not dead, f"worker exited with {self.exit_code} before saying {start!r}"

        return await eventually(check)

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
        print("--- process output", *self.lines, sep="\n")  # pytest shows it if the test failed


def worker_process(dsn, **settings):
    """What to pass to Process for the worker with the test handlers."""
    program = Path(__file__).with_name("worker_process.py")
    return [program], {"DATABASE_URL": dsn} | settings
