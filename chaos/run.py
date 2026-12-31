"""The chaos test: kill, freeze and crash everything, then check that no job was lost.

    python -m chaos.run --jobs 6000 --seed 1

The seed fixes the plan (which fault happens when). It cannot fix how the operating
system interleaves the processes, so two runs with one seed are similar, not equal.
"""

import argparse
import asyncio
import contextlib
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import psutil
from psycopg import AsyncConnection, OperationalError

from chaos.invariants import Pause, check
from chaos.postgres import CrashablePostgres
from chaos.receiver import Receiver
from relayq.cli import migrate
from relayq.queue import queue
from relayq.webhooks import store

WORKERS = 6
LEASE_SECONDS = 1.5
CONCURRENCY = 40
# Each customer has two receivers, and each of those wants every second event.
CUSTOMERS, TYPES = ("acme", "globex", "initech"), ("chaos.even", "chaos.odd")
SENDERS = 8  # connections that create events
ALWAYS_FAIL, KILL_WORKER = 20, 3
# Kills and lost leases use up attempts as well, so normal jobs get many.
NORMAL_ATTEMPTS, HARMFUL_ATTEMPTS = 25, 5
KILLS_PER_SECOND, FREEZES_PER_SECOND, PAUSES_PER_SECOND = 40 / 14, 10 / 14, 10 / 14
CRASHES = 2
DRAIN_TIMEOUT = 240

ROOT = Path(__file__).parent.parent
WINDOWS = sys.platform == "win32"


@dataclass(frozen=True, slots=True)
class Target:
    """One customer's receiver for one type of event."""

    customer: str
    type: str
    receiver: Receiver
    endpoint_id: int


class WorkerProcess:
    def __init__(self, env: dict[str, str], log: Path) -> None:
        self.log = log
        self.frozen = False
        with log.open("wb") as out:
            self._popen = subprocess.Popen(
                [sys.executable, "-m", "chaos.worker"],
                cwd=ROOT,
                env=env,
                stdout=out,
                stderr=subprocess.STDOUT,
                # Lets Windows deliver Ctrl+Break to this process and not to us.
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0,
            )

    @property
    def exit_code(self) -> int | None:
        return self._popen.poll()

    def _tree(self) -> list[psutil.Process]:
        # On Windows the interpreter of a virtual environment is a small launcher,
        # and the real Python is its child.
        try:
            process = psutil.Process(self._popen.pid)
            return [*process.children(recursive=True), process]
        except psutil.NoSuchProcess:
            return []

    def _each(self, action: str) -> None:
        for process in self._tree():
            with contextlib.suppress(psutil.NoSuchProcess):
                getattr(process, action)()

    def kill(self) -> None:
        self._each("kill")  # SIGKILL
        self._popen.wait()

    def freeze(self) -> None:
        self.frozen = True
        self._each("suspend")  # SIGSTOP

    def thaw(self) -> None:
        self._each("resume")  # SIGCONT

    def wait(self, seconds: float) -> int | None:
        with contextlib.suppress(subprocess.TimeoutExpired):
            return self._popen.wait(seconds)
        return None

    def terminate(self) -> None:
        self._popen.send_signal(signal.CTRL_BREAK_EVENT if WINDOWS else signal.SIGTERM)


class Fleet:
    """Keeps WORKERS processes running, whatever happens to them."""

    def __init__(self, env: dict[str, str], logs: Path) -> None:
        self._env, self._logs = env, logs
        self._started = 0
        self.workers: list[WorkerProcess] = []
        self.killed_by_jobs = 0
        self.unexpected_exits: list[str] = []

    def _start(self) -> WorkerProcess:
        self._started += 1
        return WorkerProcess(self._env, self._logs / f"worker-{self._started:03}.log")

    async def supervise(self) -> None:
        self.workers = [self._start() for _ in range(WORKERS)]
        while True:
            for i, worker in enumerate(self.workers):
                if worker.exit_code is not None:
                    # A job of kind kills_worker exits with 1 and prints nothing.
                    # Anything that left a traceback is a bug in the worker.
                    if "Traceback" in worker.log.read_text(errors="replace"):
                        self.unexpected_exits.append(worker.log.name)
                    else:
                        self.killed_by_jobs += 1
                    self.workers[i] = self._start()
            await asyncio.sleep(0.05)

    def kill_one(self, rng: random.Random) -> None:
        i = rng.choice([i for i, w in enumerate(self.workers) if not w.frozen])
        self.workers[i].kill()
        self.workers[i] = self._start()

    async def freeze_one(self, seconds: float) -> bool:
        """Freeze a worker past its lease. True if it woke up holding lost jobs."""
        while len(awake := [w for w in self.workers if not w.frozen]) <= 2:  # noqa: ASYNC110
            await asyncio.sleep(0.1)  # somebody has to be left to do the work
        # The one that finished a job most recently, because it surely holds others.
        # A worker that has just started has an empty log.
        worker = max(awake, key=lambda w: (w.log.stat().st_size > 0, w.log.stat().st_mtime_ns))
        worker.freeze()
        already_logged = worker.log.stat().st_size
        await asyncio.sleep(seconds)
        worker.thaw()
        await asyncio.sleep(0.5)  # not killed yet: let it act on what it still believes
        worker.frozen = False
        said = worker.log.read_bytes()[already_logged:]
        return b"lease lost" in said or b"gave up recording" in said

    async def stop(self) -> int:
        """SIGTERM everyone. Returns how many did not exit cleanly."""
        for worker in self.workers:
            worker.terminate()
        codes = await asyncio.gather(*(asyncio.to_thread(w.wait, 30) for w in self.workers))
        return sum(code != 0 for code in codes)

    def kill_all(self) -> None:
        for worker in self.workers:
            worker.kill()


def request_time(rng: random.Random) -> float:
    """Mostly quick, but one in ten takes about as long as the lease or longer."""
    return rng.uniform(1, 3) if rng.random() < 0.1 else rng.uniform(0, 0.4)


def plan(rng: random.Random, seconds: float) -> list[tuple[float, str]]:
    """When each fault happens, in order."""
    kills = [(rng.uniform(0, seconds), "kill") for _ in range(round(seconds * KILLS_PER_SECOND))]
    freezes = [
        (rng.uniform(0, seconds), "freeze")
        for _ in range(max(1, round(seconds * FREEZES_PER_SECOND)))
    ]
    # One crash in each half, so that the server is up again before the next one.
    crashes = [(seconds * (n + rng.uniform(0.2, 0.6)) / CRASHES, "crash") for n in range(CRASHES)]
    pauses = [
        (rng.uniform(0, seconds), "pause")
        for _ in range(max(1, round(seconds * PAUSES_PER_SECOND)))
    ]
    return sorted(kills + freezes + pauses + crashes)


async def insist[T](dsn: str, work: Callable[[AsyncConnection], Awaitable[T]]) -> T:
    """Do it on a connection of its own, again and again until the database is there."""
    while True:
        try:
            async with await AsyncConnection.connect(
                dsn, autocommit=True, connect_timeout=2
            ) as conn:
                return await work(conn)
        except OperationalError:
            await asyncio.sleep(0.1)


async def pause_one(dsn: str, target: Target, seconds: float) -> Pause:
    """Pause a receiver for a while. Returns when it was certainly paused."""

    async def switch(status: str) -> None:
        id, customer = target.endpoint_id, target.customer
        await insist(dsn, lambda conn: store.change_endpoint(conn, id, customer, status=status))

    async def now(conn: AsyncConnection) -> datetime:
        [now] = await (await conn.execute("SELECT clock_timestamp()")).fetchone()
        return now

    await switch("paused")
    begin = await insist(dsn, now)
    await asyncio.sleep(seconds)
    end = await insist(dsn, now)  # before, because a crash can hide that resuming worked
    await switch("active")
    return Pause(target.endpoint_id, begin, end)


async def cause_trouble(
    faults: list[tuple[float, str]],
    rng: random.Random,
    fleet: Fleet,
    db: CrashablePostgres,
    targets: list[Target],
) -> tuple[int, list[Pause]]:
    """Carry out the plan. Returns how many workers woke up as zombies, and the pauses."""
    free = list(targets)  # receivers that are not paused

    async def pause() -> Pause:
        while not free:  # noqa: ASYNC110
            await asyncio.sleep(0.1)
        target = free.pop(rng.randrange(len(free)))
        try:
            return await pause_one(db.dsn, target, rng.uniform(0.5, 3))
        finally:
            free.append(target)

    async def crash() -> None:
        down = rng.uniform(0.2, 1.5)
        await asyncio.to_thread(db.crash)
        await asyncio.sleep(down)
        await asyncio.to_thread(db.start)

    begin = time.monotonic()
    freezes, crashes, pauses = [], [], []
    async with asyncio.TaskGroup() as running:
        for at, fault in faults:
            await asyncio.sleep(max(0, begin + at - time.monotonic()))
            if fault == "kill":
                fleet.kill_one(rng)
            elif fault == "freeze":
                length = LEASE_SECONDS * rng.uniform(1.3, 4)
                freezes.append(running.create_task(fleet.freeze_one(length)))
            elif fault == "pause":
                pauses.append(running.create_task(pause()))
            else:
                if crashes:
                    await crashes[-1]
                crashes.append(running.create_task(crash()))
    return sum(f.result() for f in freezes), [p.result() for p in pauses]


async def send(
    conn: AsyncConnection, jobs: list[tuple[str, int]], targets: list[Target]
) -> dict[str, int]:
    """Create all of them in one transaction. Returns who has to get each event."""
    events = {}
    async with conn.transaction():
        for kind, n in jobs:
            if kind == "event":
                # The customers use the same idempotency keys, which must not matter.
                n, number = divmod(n, len(targets))
                target = targets[number]
                event = await store.create_event(
                    conn,
                    type=target.type,
                    payload=b'{"type":"%b","number":%d}' % (target.type.encode(), n),
                    customer=target.customer,
                    idempotency_key=f"{target.type}-{n}",
                    max_attempts=NORMAL_ATTEMPTS,
                )
                events[event.id] = target.endpoint_id
            else:
                key = f"{kind}-{n}"
                await queue.enqueue(conn, kind, max_attempts=HARMFUL_ATTEMPTS, dedupe_key=key)
    return events


async def send_through_crashes(
    dsn: str,
    jobs: list[tuple[str, int]],
    targets: list[Target],
    seconds: float,
    events: dict[str, int],
) -> None:
    """Send in small transactions, spread over the given time, while the database crashes.

    When a connection breaks during a commit, nobody can tell whether it was saved.
    Sending the same batch again is safe because of the idempotency and dedupe keys.
    """
    size = 25
    batches = [jobs[i : i + size] for i in range(0, len(jobs), size)]
    begin = time.monotonic()

    async def sender(first: int) -> None:
        conn = None
        for n in range(first, len(batches), SENDERS):
            await asyncio.sleep(max(0, begin + seconds * n / len(batches) - time.monotonic()))
            while True:
                try:
                    if conn is None or conn.closed:
                        conn = await AsyncConnection.connect(
                            dsn, autocommit=True, connect_timeout=2
                        )
                    events.update(await send(conn, batches[n], targets))
                    break
                except OperationalError:
                    await asyncio.sleep(0.1)
        if conn is not None:
            await conn.close()

    async with asyncio.TaskGroup() as senders:
        for first in range(SENDERS):
            senders.create_task(sender(first))


def accepted_completions(logs: Path) -> set[tuple[int, int]]:
    """The (job id, fence) of every completion any worker, dead or alive, had accepted."""
    accepted = set()
    for log in logs.iterdir():
        for line in log.read_text(errors="replace").splitlines(keepends=True):
            words = line.split()
            # A worker killed while writing leaves half a line, without the line end.
            if line.endswith("\n") and len(words) == 3 and words[0] == "accepted":
                accepted.add((int(words[1]), int(words[2])))
    return accepted


async def wait_until_empty(conn: AsyncConnection) -> bool:
    give_up = time.monotonic() + DRAIN_TIMEOUT
    while time.monotonic() < give_up:
        if await open_jobs(conn) == 0:
            return True
        await asyncio.sleep(0.2)
    return False


async def open_jobs(conn: AsyncConnection) -> int:
    cur = await conn.execute("SELECT count(*) FROM jobs WHERE state IN ('ready', 'running')")
    [number] = await cur.fetchone()
    return number


async def chaos(args: argparse.Namespace, db: CrashablePostgres, logs: Path) -> bool:
    rng = random.Random(args.seed)
    jobs = [("event", n) for n in range(args.jobs)]
    jobs += [("always_fails", n) for n in range(ALWAYS_FAIL)]
    jobs += [("kills_worker", n) for n in range(KILL_WORKER)]
    rng.shuffle(jobs)
    faults = plan(rng, args.seconds)

    async with contextlib.AsyncExitStack() as stack:
        targets = []
        async with await AsyncConnection.connect(db.dsn, autocommit=True) as conn:
            for customer in CUSTOMERS:
                await store.create_customer(conn, customer, customer.title())
                for type in TYPES:
                    receiver = await stack.enter_async_context(
                        Receiver(random.Random(rng.random()), failure_rate=0.05, delay=request_time)
                    )
                    endpoint = await store.create_endpoint(
                        conn, receiver.url, customer=customer, event_types=[type]
                    )
                    targets.append(Target(customer, type, receiver, endpoint.id))
        env = os.environ | {
            "DATABASE_URL": db.dsn,
            "LEASE_SECONDS": str(LEASE_SECONDS),
            "CONCURRENCY": str(CONCURRENCY),
        }
        # Most jobs arrive during the faults. A long queue from the start would hide
        # bugs: retried jobs go to its end, so a zombie would always wake up before
        # anybody else has taken over its job.
        first = len(jobs) // 20
        async with await AsyncConnection.connect(db.dsn, autocommit=True) as conn:
            events = await send(conn, jobs[:first], targets)

        fleet = Fleet(env, logs)
        supervisor = asyncio.create_task(fleet.supervise())
        try:
            begin = time.monotonic()
            async with asyncio.TaskGroup() as group:
                group.create_task(
                    send_through_crashes(db.dsn, jobs[first:], targets, args.seconds * 0.9, events)
                )
                trouble = group.create_task(cause_trouble(faults, rng, fleet, db, targets))
            zombies, pauses = trouble.result()
            async with await AsyncConnection.connect(db.dsn, autocommit=True) as conn:
                left = await open_jobs(conn)
                print(f"faults over after {time.monotonic() - begin:.0f} s, {left} jobs still open")
                emptied = await wait_until_empty(conn)
                print(f"queue empty after {time.monotonic() - begin:.0f} s" if emptied else "STUCK")
                supervisor.cancel()
                unclean = await fleet.stop()
                results = await check(
                    conn,
                    events=events,
                    received={t.endpoint_id: t.receiver.received for t in targets},
                    pauses=pauses,
                    accepted=accepted_completions(logs),
                    harmful_jobs=ALWAYS_FAIL + KILL_WORKER,
                )
                cur = await conn.execute(
                    "SELECT count(*) FROM job_attempts WHERE outcome = 'lease_expired'"
                )
                [expired] = await cur.fetchone()
        finally:
            supervisor.cancel()
            fleet.kill_all()

    count = {name: sum(f == name for _, f in faults) for name in ("kill", "freeze", "crash")}
    repeated = sum(times > 1 for t in targets for times in t.receiver.received.values())
    print(f"""
| What was done | Count |
|---|---|
| Normal jobs | {args.jobs} |
| Workers killed at random | {count["kill"]} |
| Workers killed by their own job | {fleet.killed_by_jobs} |
| Workers frozen longer than their lease | {count["freeze"]} |
| ...that woke up holding lost jobs | {zombies} |
| Database crashes | {count["crash"]} |
| Receivers paused for a while | {len(pauses)} |
| Attempts cut off (lease expired) | {expired} |
| Requests refused by the receiver | {sum(t.receiver.refused for t in targets)} |

| Invariant | Must be | Found | |
|---|---|---|---|""")
    for r in results:
        print(f"| {r.name} | {r.wanted} | {r.found} | {'ok' if r.ok else 'FAILED'} |")
    print(f"| Webhooks received more than once | (reported) | {repeated} | normal |\n")

    problems = [r.name for r in results if not r.ok]
    if len(events) != args.jobs:
        problems.append(f"{len(events)} different events for {args.jobs} idempotency keys")
    if not emptied:
        problems.append(f"the queue was not empty after {DRAIN_TIMEOUT} s")
    if fleet.unexpected_exits:
        problems.append(f"workers crashed by themselves: {fleet.unexpected_exits}")
    if unclean:
        problems.append(f"{unclean} workers did not exit cleanly on SIGTERM")
    # A run in which the faults hit nothing would pass and prove nothing.
    if left == 0:
        problems.append("the queue was empty before the faults ended, use more --jobs")
    if expired == 0:
        problems.append("no job was hit by a fault, so this run proves nothing")
    if zombies == 0:
        problems.append("no frozen worker woke up holding a lost job, so run it again")
    for problem in problems:
        print(f"FAILED: {problem}")
    if not problems:
        print(f"PASSED: every invariant held (seed {args.seed})")
    return not problems


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m chaos.run", description=__doc__)
    parser.add_argument("--jobs", type=int, default=6000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=14, help="how long faults happen")
    args = parser.parse_args()

    print(f"chaos: {args.jobs} jobs, {args.seconds:g} s of faults, seed {args.seed}")
    logs = Path(tempfile.mkdtemp(prefix="relayq-chaos-"))
    db = CrashablePostgres()
    try:
        migrate(db.dsn)
        # psycopg's async mode does not support Windows' default event loop.
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            passed = runner.run(chaos(args, db, logs))
    finally:
        db.close()
    if not passed:
        sys.exit(f"worker logs: {logs}")
    shutil.rmtree(logs)


if __name__ == "__main__":
    main()
