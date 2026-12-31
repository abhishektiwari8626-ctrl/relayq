"""The worker: claims jobs, runs their handlers and keeps the leases alive.

One process, one asyncio event loop, up to `concurrency` jobs at once.

Handlers must be async and must not block. A blocking call stops the whole loop,
including the heartbeat, and every job in the process loses its lease. They must
also let asyncio.CancelledError through: a handler that ignores it keeps its slot
and holds up the shutdown.

Known trade-off: if one job kills the process, its neighbours lose their leases
too, and each of them uses up one attempt.
"""

import asyncio
import contextlib
import logging
import os
import random
import signal
import socket
import time
import uuid
from collections import Counter as Counts
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Self

from prometheus_client import Counter, Histogram
from psycopg import AsyncConnection, OperationalError

from relayq.queue import queue
from relayq.queue.backoff import backoff
from relayq.queue.queue import Job

log = logging.getLogger(__name__)

Handler = Callable[[Job], Awaitable[None]]

CLAIM_SECONDS = Histogram(
    "claim_duration_seconds",
    "How long the database takes to hand out jobs",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1),
)
REAPED = Counter("reaped_total", "Jobs taken back from workers that stopped renewing their lease")
STALE_WRITES = Counter(
    "stale_writes_rejected_total", "Results refused because the job belonged to somebody else"
)

RECONNECT_PAUSE = 0.5  # seconds between tries while the database is down
QUICK = 2  # seconds a job may take for its lane to count as quick
QUICK_LANES = 2000  # how many quick lanes a worker remembers


class Failure(Exception):
    """Raise this in a handler to say how the failure should be recorded.

    Any other exception works too. It is retried after the normal delay.
    """

    def __init__(self, message: str, *, permanent: bool = False, retry_after: float = 0) -> None:
        super().__init__(message)
        self.permanent = permanent  # do not try again
        self.retry_after = retry_after  # wait at least this many seconds


@dataclass(frozen=True, slots=True)
class Settings:
    lease_seconds: float = 30
    concurrency: int = 20
    shutdown_grace: float = 20
    lane_limit: int | None = None  # jobs of one lane at once; None: a quarter of concurrency

    def __post_init__(self) -> None:
        if self.lease_seconds <= 0:
            raise ValueError("lease_seconds must be more than 0")
        if self.concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if self.shutdown_grace < 0:
            raise ValueError("shutdown_grace cannot be negative")
        if self.lane_limit is None:
            object.__setattr__(self, "lane_limit", max(1, self.concurrency // 4))
        if self.lane_limit < 1:
            raise ValueError("lane_limit must be at least 1")

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        return cls(
            lease_seconds=float(env.get("LEASE_SECONDS", 30)),
            concurrency=int(env.get("CONCURRENCY", 20)),
            shutdown_grace=float(env.get("SHUTDOWN_GRACE", 20)),
            lane_limit=int(env["LANE_LIMIT"]) if "LANE_LIMIT" in env else None,
        )


class _Database:
    """One autocommit connection, reopened on the next use after it breaks."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._conn: AsyncConnection | None = None
        self._connecting = asyncio.Lock()

    async def connection(self) -> AsyncConnection:
        async with self._connecting:
            if self._conn is None or self._conn.closed:
                # The keepalive settings turn a silently dead network into an
                # OperationalError within seconds. The default is over two hours.
                self._conn = await AsyncConnection.connect(
                    self._dsn,
                    autocommit=True,
                    connect_timeout=5,
                    keepalives_idle=5,
                    keepalives_interval=2,
                    keepalives_count=3,
                    tcp_user_timeout=10_000,
                )
            return self._conn

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()


@dataclass(eq=False, slots=True)
class _Held:
    """A job this worker has claimed, and what we know about its lease."""

    job: Job
    handler: asyncio.Task[None]
    # Local time after which the lease must be assumed gone. Always a little
    # earlier than the database's own deadline, see Worker._claim.
    deadline: float
    started: float = field(default_factory=time.monotonic, init=False)
    lost: bool = field(default=False, init=False)
    released: bool = field(default=False, init=False)

    # Both of these leave a finished handler alone. Its result is being written
    # at that point, and the database decides whether the write still counts.

    def lose(self) -> None:
        if not self.handler.done() and not self.lost:
            self.lost = True
            self.handler.cancel()

    def release(self) -> None:
        if not self.handler.done() and not self.lost:
            self.released = True
            self.handler.cancel()


class Worker:
    def __init__(
        self,
        dsn: str,
        handlers: Mapping[str, Handler],
        settings: Settings,
        *,
        retry_delay: Callable[[int], float] = backoff,
    ) -> None:
        self.name = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self._handlers = handlers
        self._settings = settings
        self._retry_delay = retry_delay
        self._db = _Database(dsn)
        # Heartbeats get their own connection, so that they never wait in line
        # behind a slow query.
        self._heartbeat_db = _Database(dsn)
        self._held: dict[asyncio.Task[None], _Held] = {}
        # Lanes whose latest job worked and was quick, the most recent one last.
        self._quick: dict[str, None] = {}
        self._stopping = asyncio.Event()
        self._wake = asyncio.Event()  # a slot became free, or we are stopping

    def stop(self) -> None:
        """Begin a clean shutdown. run() returns once it is finished."""
        self._stopping.set()
        self._wake.set()

    async def run(self) -> None:
        log.info("worker %s started", self.name)
        try:
            # If a loop fails for any reason other than a lost connection, that
            # is a bug: the group stops everything and the error ends the process.
            async with asyncio.TaskGroup() as loops:
                heartbeats = loops.create_task(self._heartbeat_loop())
                loops.create_task(self._reap_loop())
                await self._claim_loop()
                await self._finish_running_jobs()
                heartbeats.cancel()
        finally:
            await self._db.close()
            await self._heartbeat_db.close()
        log.info("worker %s stopped", self.name)

    # --- Claiming ------------------------------------------------------------

    async def _claim_loop(self) -> None:
        # Without this, every lane would be unproven after each deploy.
        with contextlib.suppress(OperationalError):
            lanes = await queue.quick_lanes(
                await self._db.connection(), seconds=QUICK, attempts=5000
            )
            self._quick = dict.fromkeys(lanes[:QUICK_LANES])
        while not self._stopping.is_set():
            self._wake.clear()
            free = self._settings.concurrency - len(self._held)
            if free and await self._claim(free):
                continue  # there may be more
            idle = random.uniform(0.2, 1) if free else None
            await _wait(self._wake, idle)

    async def _claim(self, limit: int) -> int:
        try:
            conn = await self._db.connection()
            # Read the clock before asking. The database starts the lease later
            # than this, so we always give up before it does.
            asked = time.monotonic()
            with CLAIM_SECONDS.time():
                jobs = await queue.claim(
                    conn,
                    worker=self.name,
                    limit=limit,
                    lease_seconds=self._settings.lease_seconds,
                    lane_limit=self._settings.lane_limit,
                    **self._lanes(),
                )
        except OperationalError as e:
            # If the claim was saved and only the answer got lost, nobody runs
            # those jobs. The reaper returns them once their leases expire.
            log.warning("claim failed: %s", e)
            return 0
        for job in jobs:
            handler = asyncio.create_task(self._handle(job))
            held = _Held(job, handler, asked + self._settings.lease_seconds)
            task = asyncio.create_task(self._look_after(held))
            self._held[task] = held
            task.add_done_callback(self._forget)
        return len(jobs)

    def _lanes(self) -> dict[str, Any]:
        """What claim() has to know so that lanes that hang cannot take every slot.

        Half of the slots are kept for lanes that have proved to be quick. A receiver that
        hangs, or that nobody has heard of yet, competes for the other half only.
        """
        now = time.monotonic()
        busy = Counts(held.job.lane for held in self._held.values() if held.job.lane)
        hanging = {h.job.lane for h in self._held.values() if now - h.started > QUICK}
        quick = [lane for lane in self._quick if lane not in hanging]
        taken = sum(number for lane, number in busy.items() if lane not in set(quick))
        half = max(1, self._settings.concurrency // 2)
        return {"busy": busy, "quick": quick, "unproven": max(0, half - taken)}

    def _judge(self, held: _Held) -> None:
        """Remember whether the lane of a finished job is quick."""
        lane = held.job.lane
        self._quick.pop(lane, None)
        worked = not held.handler.cancelled() and held.handler.exception() is None
        if lane and worked and time.monotonic() - held.started <= QUICK:
            self._quick[lane] = None
            if len(self._quick) > QUICK_LANES:
                del self._quick[next(iter(self._quick))]

    def _forget(self, task: asyncio.Task[None]) -> None:
        held = self._held.pop(task)
        self._judge(held)
        self._wake.set()
        if not task.cancelled() and (error := task.exception()):
            # The lease runs out by itself and the reaper takes over.
            log.error("could not record job %s", held.job.id, exc_info=error)

    # --- One job -------------------------------------------------------------

    async def _handle(self, job: Job) -> None:
        handler = self._handlers.get(job.kind)
        if handler is None:
            raise LookupError(f"no handler for kind {job.kind!r}")
        await handler(job)

    async def _look_after(self, held: _Held) -> None:
        # Enforce the deadline here, not in the heartbeat loop: it must work even
        # while a heartbeat query is stuck. Heartbeats move the deadline.
        while not held.handler.done() and not held.lost:
            left = held.deadline - time.monotonic()
            if left <= 0:
                held.lose()
            else:
                await asyncio.wait([held.handler], timeout=left)
        await asyncio.wait([held.handler])
        await self._record(held)

    async def _record(self, held: _Held) -> None:
        job, handler = held.job, held.handler
        error = asyncio.CancelledError() if handler.cancelled() else handler.exception()
        if held.lost:
            log.warning("job %s: lease lost, result dropped", job.id)
        elif error is None:
            await self._write(held, lambda conn: queue.complete(conn, job.id, job.fence))
        elif held.released:
            await self._write(held, lambda conn: queue.release(conn, job.id, job.fence))
        else:
            text, delay, permanent = _describe(error), self._retry_delay(job.attempt), False
            if isinstance(error, Failure):
                delay, permanent = max(delay, error.retry_after), error.permanent
            log.warning("job %s: attempt %s failed: %s", job.id, job.attempt, text)
            await self._write(
                held,
                lambda conn: queue.fail(
                    conn, job.id, job.fence, error=text, delay=delay, permanent=permanent
                ),
            )

    async def _write(
        self, held: _Held, write: Callable[[AsyncConnection], Awaitable[object]]
    ) -> None:
        """Record a result, trying again while the database is away and the lease lasts."""
        while time.monotonic() < held.deadline:
            try:
                # On a second try this may also mean that the first one was saved
                # and only the answer got lost. Either way there is nothing to do.
                if not await write(await self._db.connection()):
                    STALE_WRITES.inc()
                    log.warning("job %s: lease lost, result refused", held.job.id)
                return
            except OperationalError as e:
                log.warning("job %s: could not record the result yet: %s", held.job.id, e)
                await asyncio.sleep(RECONNECT_PAUSE)
        log.warning("job %s: gave up recording the result", held.job.id)

    # --- Leases --------------------------------------------------------------

    async def _heartbeat_loop(self) -> None:
        interval = self._settings.lease_seconds / 4
        while True:
            try:
                await self._heartbeat()
                await asyncio.sleep(interval)
            except OperationalError as e:
                log.warning("heartbeat failed: %s", e)
                await asyncio.sleep(min(interval, RECONNECT_PAUSE))

    async def _heartbeat(self) -> None:
        now = time.monotonic()
        batch = [h for h in self._held.values() if not h.lost and now < h.deadline]
        if not batch:
            return
        conn = await self._heartbeat_db.connection()
        asked = time.monotonic()  # before the query, for the same reason as in _claim
        renewed = await queue.heartbeat(
            conn,
            [(h.job.id, h.job.fence) for h in batch],
            lease_seconds=self._settings.lease_seconds,
        )
        for held in batch:
            if held.job.id in renewed:
                held.deadline = asked + self._settings.lease_seconds
            else:
                held.lose()

    async def _reap_loop(self) -> None:
        while not self._stopping.is_set():
            pause = self._settings.lease_seconds / 2 * random.uniform(0.8, 1.2)
            try:
                reaped = await queue.reap(await self._db.connection())
                REAPED.inc(len(reaped))
                for job_id, state in reaped:
                    log.warning("job %s: lease expired, now %s", job_id, state)
                if reaped:
                    continue  # one call takes at most 100, there may be more
            except OperationalError as e:
                log.warning("reap failed: %s", e)
            await _wait(self._stopping, pause)

    # --- Shutdown ------------------------------------------------------------

    async def _finish_running_jobs(self) -> None:
        log.info("stopping, %s jobs still running", len(self._held))
        if self._held:
            await asyncio.wait(list(self._held), timeout=self._settings.shutdown_grace)
        for held in self._held.values():
            held.release()
        if self._held:
            await asyncio.wait(list(self._held))


async def serve(worker: Worker) -> None:
    """Run the worker until SIGTERM or Ctrl+C, then shut it down cleanly."""
    stop_on_signals(worker)
    await worker.run()


def stop_on_signals(worker: Worker) -> None:
    loop = asyncio.get_running_loop()
    # signal.signal and not loop.add_signal_handler, which Windows lacks.
    for name in ("SIGTERM", "SIGINT", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: loop.call_soon_threadsafe(worker.stop))


def run(
    dsn: str,
    handlers: Mapping[str, Handler],
    settings: Settings,
    *,
    retry_delay: Callable[[int], float] = backoff,
) -> None:
    """serve() for programs that have no event loop of their own.

    `retry_delay` turns the number of the failed attempt into seconds to wait.
    """

    async def main() -> None:
        await serve(Worker(dsn, handlers, settings, retry_delay=retry_delay))

    # psycopg's async mode does not support Windows' default event loop.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(main())


async def _wait(event: asyncio.Event, seconds: float | None) -> None:
    """Sleep, but wake up early if `event` is set."""
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        pass


def _describe(error: BaseException) -> str:
    """The error as text that PostgreSQL can store (no NUL, no broken Unicode)."""
    text = str(error) if isinstance(error, Failure) else f"{type(error).__name__}: {error}"
    return text.replace("\x00", "").encode("utf-8", "replace").decode("utf-8")
