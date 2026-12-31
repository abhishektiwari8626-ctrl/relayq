"""A small HTTP server that plays the customer: slow, unreliable, and keeping score."""

import asyncio
import contextlib
import random
from collections import Counter
from collections.abc import Callable
from typing import Self


class Receiver:
    """Use as `async with Receiver(...) as receiver`, then POST to `receiver.url`."""

    def __init__(
        self,
        rng: random.Random,
        *,
        failure_rate: float,
        delay: Callable[[random.Random], float],
    ) -> None:
        self.received: Counter[str] = Counter()  # webhook-id -> times accepted
        self.refused = 0
        self._rng = rng
        self._failure_rate = failure_rate
        self._delay = delay  # seconds one request takes

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0, backlog=1024)
        port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}/"
        return self

    async def __aexit__(self, *_: object) -> None:
        self._server.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # A killed worker drops its connection in the middle of anything.
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
                headers = {}
                for line in head.split("\r\n")[1:-2]:
                    name, _, value = line.partition(":")
                    headers[name.strip().lower()] = value.strip()
                await reader.readexactly(int(headers.get("content-length", 0)))
                status = await self._answer(headers["webhook-id"])
                writer.write(f"HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n".encode())
                await writer.drain()
        writer.close()

    async def _answer(self, webhook_id: str) -> str:
        # Accepting in the middle of the wait leaves time on both sides for a
        # worker to die: before the delivery, and after it but before the answer.
        delay = self._delay(self._rng)
        await asyncio.sleep(delay / 2)
        if self._rng.random() < self._failure_rate:
            self.refused += 1
            return "500 Internal Server Error"
        self.received[webhook_id] += 1
        await asyncio.sleep(delay / 2)
        return "200 OK"
