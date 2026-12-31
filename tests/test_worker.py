"""T9 to T12 from SPEC.md section 10, plus the other rules of section 6."""

import asyncio
import contextlib
import time

import psycopg
import pytest
from psycopg.rows import dict_row
from support import eventually

from relayq.queue import queue
from relayq.queue.worker import Failure, Settings, Worker


@contextlib.asynccontextmanager
async def running_worker(dsn, handlers, **settings):
    """A worker inside the test's own event loop, for tests that need no real process."""
    worker = Worker(dsn, handlers, Settings(**{"shutdown_grace": 0, **settings}))
    task = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stop()
        await asyncio.wait_for(task, 20)


async def fetch(conn, query, params=()):
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def job_row(conn, job_id):
    [row] = await fetch(conn, "SELECT * FROM jobs WHERE id = %s", [job_id])
    return row


async def outcomes(conn, job_id):
    rows = await fetch(
        conn, "SELECT outcome FROM job_attempts WHERE job_id = %s ORDER BY fence", [job_id]
    )
    return [row["outcome"] for row in rows]


async def reaches(conn, job_id, state):
    async def check():
        row = await job_row(conn, job_id)
        return row if row["state"] == state else None

    return await eventually(check)


async def sleep_job(conn, seconds, **options):
    return await queue.enqueue(conn, "sleep", {"seconds": seconds}, **options)


# --- T9 --------------------------------------------------------------------


async def test_t9_job_longer_than_the_lease_finishes_once(conn, dsn):
    runs = []

    async def slow(job):
        runs.append(job.fence)
        await asyncio.sleep(4)

    job_id = await queue.enqueue(conn, "slow")
    # The second worker is the temptation: without heartbeats it reaps and reruns the job.
    async with (
        running_worker(dsn, {"slow": slow}, lease_seconds=1.5),
        running_worker(dsn, {"slow": slow}, lease_seconds=1.5),
    ):
        row = await reaches(conn, job_id, "succeeded")

    assert runs == [1]
    assert (row["attempt"], row["fence"]) == (1, 1)
    assert await outcomes(conn, job_id) == ["succeeded"]


# --- T10 -------------------------------------------------------------------


async def test_t10_sigterm_finishes_short_jobs_and_releases_long_ones(conn, dsn, start_worker):
    short = [await sleep_job(conn, 2) for _ in range(2)]
    long = [await sleep_job(conn, 600) for _ in range(2)]
    # The grace period is longer than the lease, so this also needs heartbeats
    # to continue during shutdown.
    worker = start_worker(dsn, LEASE_SECONDS=1.5, CONCURRENCY=4, SHUTDOWN_GRACE=4)
    for job_id in short + long:
        await worker.said(f"started {job_id}")
    waiting = await sleep_job(conn, 0)

    worker.terminate()

    assert await worker.exited() == 0
    for job_id in short:
        row = await job_row(conn, job_id)
        assert (row["state"], row["attempt"]) == ("succeeded", 1)
    for job_id in long:
        row = await job_row(conn, job_id)
        assert (row["state"], row["attempt"]) == ("ready", 0)
        assert await outcomes(conn, job_id) == ["released"]
    # Free slots appeared during the grace period, but claiming had stopped.
    assert (await job_row(conn, waiting))["fence"] == 0


# --- T11 -------------------------------------------------------------------


async def test_t11_job_that_kills_its_worker_ends_dead(conn, dsn, start_worker):
    killer = await queue.enqueue(conn, "kill", max_attempts=3)

    for _ in range(3):
        worker = start_worker(dsn, LEASE_SECONDS=1)
        assert await worker.exited() == 1
    survivor = start_worker(dsn, LEASE_SECONDS=1)

    row = await reaches(conn, killer, "dead")
    assert row["attempt"] == 3
    assert row["last_error"].startswith("lease expired on ")
    assert await outcomes(conn, killer) == ["lease_expired"] * 3
    await reaches(conn, await sleep_job(conn, 0), "succeeded")
    assert survivor.exit_code is None


# --- T12 -------------------------------------------------------------------


async def test_t12_worker_survives_a_postgresql_crash(crashable_postgres, start_worker):
    db = crashable_postgres
    async with await psycopg.AsyncConnection.connect(db.dsn, autocommit=True) as conn:
        in_flight = await sleep_job(conn, 1)
        worker = start_worker(db.dsn, LEASE_SECONDS=60)
        await worker.said(f"started {in_flight}")
        db.crash()
    # The job finishes while there is no database to record it in. Bringing the
    # database back before the first try has failed would not test the retry.
    await worker.said(f"finished {in_flight}")
    await worker.said(f"job {in_flight}: could not record the result yet")
    db.start()

    async with await psycopg.AsyncConnection.connect(db.dsn, autocommit=True) as conn:
        row = await reaches(conn, in_flight, "succeeded")
        assert (row["attempt"], row["fence"]) == (1, 1)
        await reaches(conn, await sleep_job(conn, 0), "succeeded")
    assert worker.lines.count(f"started {in_flight}") == 1
    worker.terminate()
    assert await worker.exited() == 0


async def test_database_down_longer_than_the_lease_cancels_the_job(
    crashable_postgres, start_worker
):
    db = crashable_postgres
    async with await psycopg.AsyncConnection.connect(db.dsn, autocommit=True) as conn:
        job_id = await sleep_job(conn, 600)
        worker = start_worker(db.dsn, LEASE_SECONDS=3, SHUTDOWN_GRACE=0)
        await worker.said(f"started {job_id}")
        db.crash()
    # Nothing can tell the worker that its lease ran out; it has to know by itself.
    await worker.said(f"cancelled {job_id}")
    db.start()

    async def second_run():
        return worker.lines.count(f"started {job_id}") == 2

    await eventually(second_run)
    async with await psycopg.AsyncConnection.connect(db.dsn, autocommit=True) as conn:
        assert await outcomes(conn, job_id) == ["lease_expired", None]
    assert worker.exit_code is None


# --- Losing a lease --------------------------------------------------------


async def test_worker_that_lost_its_lease_stops_the_job_and_writes_nothing(conn, dsn):
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def handler(job):
        started.set()
        try:
            await asyncio.sleep(600)
        except asyncio.CancelledError:
            cancelled.set()
            return  # looks like success, and must still not be recorded

    job_id = await queue.enqueue(conn, "k")
    async with running_worker(dsn, {"k": handler}, lease_seconds=4, concurrency=1):
        await asyncio.wait_for(started.wait(), 10)
        # What the reaper and another worker would do, in one step.
        await conn.execute(
            "UPDATE jobs SET fence = fence + 1, locked_by = 'B',"
            " lease_until = now() + interval '1 hour' WHERE id = %s",
            [job_id],
        )
        before = await job_row(conn, job_id)
        lost_at = time.monotonic()
        await asyncio.wait_for(cancelled.wait(), 10)
        # A heartbeat noticed (every 1 s), not the local deadline (4 s).
        assert time.monotonic() - lost_at < 2.5

    assert await job_row(conn, job_id) == before
    assert before["locked_by"] == "B"


# --- Failing handlers ------------------------------------------------------


async def raises(job):
    raise ValueError("bad \x00 byte \udcff")  # PostgreSQL text can hold neither


async def cancels_itself(job):
    raise asyncio.CancelledError


@pytest.mark.parametrize(
    ("kind", "error"),
    [
        ("raises", "ValueError: bad  byte ?"),
        ("cancels_itself", "CancelledError: "),
        ("unknown", "LookupError: no handler for kind 'unknown'"),
    ],
)
async def test_failed_job_is_retried_later_with_its_error_recorded(conn, dsn, kind, error):
    job_id = await queue.enqueue(conn, kind)
    handlers = {"raises": raises, "cancels_itself": cancels_itself}
    async with running_worker(dsn, handlers):

        async def failed():
            row = await job_row(conn, job_id)
            return row if row["last_error"] is not None else None

        row = await eventually(failed)
        assert (row["state"], row["attempt"], row["last_error"]) == ("ready", 1, error)
        [delay] = await fetch(
            conn,
            "SELECT extract(epoch FROM j.run_at - a.finished_at)::float AS s"
            " FROM jobs j JOIN job_attempts a ON a.job_id = j.id",
        )
        assert 2.4 < delay["s"] < 5.1  # first backoff step

        # The worker itself is fine.
        handlers["ok"] = lambda job: asyncio.sleep(0)
        await reaches(conn, await queue.enqueue(conn, "ok"), "succeeded")


@pytest.mark.parametrize(
    ("failure", "state", "low", "high"),
    [
        (Failure("said so"), "ready", 2.4, 5.1),  # the normal first backoff step
        (Failure("said so", retry_after=1), "ready", 2.4, 5.1),  # never sooner than that
        (Failure("said so", retry_after=600), "ready", 599, 601),
        (Failure("said so", permanent=True), "dead", None, None),
    ],
)
async def test_handler_decides_how_its_failure_is_recorded(conn, dsn, failure, state, low, high):
    async def handler(job):
        raise failure

    job_id = await queue.enqueue(conn, "k")
    async with running_worker(dsn, {"k": handler}):

        async def failed():
            row = await job_row(conn, job_id)
            return row if row["last_error"] is not None else None

        row = await eventually(failed)

    assert (row["state"], row["last_error"]) == (state, "said so")
    if state == "ready":
        [wait] = await fetch(
            conn,
            "SELECT extract(epoch FROM j.run_at - a.finished_at)::float AS s"
            " FROM jobs j JOIN job_attempts a ON a.job_id = j.id",
        )
        assert low < wait["s"] < high


async def test_retry_delay_can_be_replaced(conn, dsn):
    asked = []

    def no_delay(attempt):
        asked.append(attempt)
        return 0

    job_id = await queue.enqueue(conn, "raises", max_attempts=3)
    worker = Worker(dsn, {"raises": raises}, Settings(shutdown_grace=0), retry_delay=no_delay)
    task = asyncio.create_task(worker.run())
    await reaches(conn, job_id, "dead")
    worker.stop()
    await asyncio.wait_for(task, 20)

    assert asked == [1, 2, 3]


async def test_job_that_fails_while_being_shut_down_is_released(conn, dsn):
    started = asyncio.Event()

    async def handler(job):
        started.set()
        try:
            await asyncio.sleep(600)
        except asyncio.CancelledError as e:
            raise ConnectionError("cleanup failed") from e

    job_id = await queue.enqueue(conn, "k")
    async with running_worker(dsn, {"k": handler}):
        await asyncio.wait_for(started.wait(), 10)

    assert (await job_row(conn, job_id))["attempt"] == 0
    assert await outcomes(conn, job_id) == ["released"]


# --- Slots and settings ----------------------------------------------------


async def test_worker_never_claims_more_than_it_can_start(conn, dsn):
    gate = asyncio.Event()
    active, most_active = 0, 0

    async def handler(job):
        nonlocal active, most_active
        active += 1
        most_active = max(most_active, active)
        await gate.wait()
        active -= 1

    for _ in range(7):
        await queue.enqueue(conn, "k")

    async def count(state):
        [row] = await fetch(conn, "SELECT count(*) AS n FROM jobs WHERE state = %s", [state])
        return row["n"]

    async with running_worker(dsn, {"k": handler}, concurrency=3):

        async def full():
            return active == 3

        await eventually(full)
        await asyncio.sleep(1.2)  # longer than any idle poll: time to overclaim
        assert await count("running") == 3
        gate.set()

        async def all_done():
            return await count("succeeded") == 7

        await eventually(all_done)
    assert most_active == 3


async def test_receivers_that_hang_cannot_take_the_slots_of_the_others(conn, dsn):
    hanging, most_hanging, done = 0, 0, []

    async def handler(job):
        nonlocal hanging, most_hanging
        if job.lane == "healthy":
            done.append(job.id)
            return
        hanging += 1
        most_hanging = max(most_hanging, hanging)
        try:
            await asyncio.sleep(60)
        finally:
            hanging -= 1

    async def all_done():
        return len(done) == 21

    # From an earlier worker, everybody knows that this one is quick.
    first = await queue.enqueue(conn, "k", lane="healthy")
    async with running_worker(dsn, {"k": handler}):
        await reaches(conn, first, "succeeded")
    for n in range(100):
        await queue.enqueue(conn, "k", lane=f"hangs-{n % 10}")
    async with running_worker(dsn, {"k": handler}, concurrency=8, lane_limit=2):

        async def half_is_taken():
            return hanging == 4

        await eventually(half_is_taken)
        begin = time.monotonic()
        for _ in range(20):
            await queue.enqueue(conn, "k", lane="healthy")
        await eventually(all_done)
        assert time.monotonic() - begin < 5
        assert most_hanging == 4


async def test_one_lane_gets_a_quarter_of_the_slots(conn, dsn):
    gate = asyncio.Event()

    async def handler(job):
        await gate.wait()

    for _ in range(10):
        await queue.enqueue(conn, "k", lane="a")

    async def count():
        [row] = await fetch(conn, "SELECT count(*) AS n FROM jobs WHERE state = 'running'")
        return row["n"]

    async with running_worker(dsn, {"k": handler}, concurrency=8):
        await eventually(count)
        await asyncio.sleep(1.2)  # longer than any idle poll: time to overclaim
        assert await count() == 2
        gate.set()


async def test_a_lane_counts_as_quick_until_a_job_is_slow_or_fails(conn, dsn, monkeypatch):
    monkeypatch.setattr("relayq.queue.worker.QUICK", 0.3)

    async def handler(job):
        await asyncio.sleep(job.payload["seconds"])
        if job.payload["fails"]:
            raise Failure("no")

    async with running_worker(dsn, {"k": handler}) as worker:
        for seconds, fails, quick in ((0, False, True), (0.5, False, False), (0, True, False)):
            payload = {"seconds": seconds, "fails": fails}
            job = await queue.enqueue(conn, "k", payload, lane="a", max_attempts=1)
            await reaches(conn, job, "dead" if fails else "succeeded")

            async def forgotten():
                return not worker._held

            await eventually(forgotten)
            assert ("a" in worker._lanes()["quick"]) is quick


async def test_a_bug_in_the_worker_is_not_hidden(empty_database):
    # No tables: retrying forever would look like a healthy, idle worker.
    worker = Worker(empty_database, {}, Settings())
    with pytest.raises(ExceptionGroup) as e:
        await asyncio.wait_for(worker.run(), 10)
    assert e.group_contains(psycopg.errors.UndefinedTable)


def test_settings_come_from_the_environment():
    assert Settings.from_env({}) == Settings(lease_seconds=30, concurrency=20, shutdown_grace=20)
    env = {"LEASE_SECONDS": "1.5", "CONCURRENCY": "4", "SHUTDOWN_GRACE": "0"}
    assert Settings.from_env(env) == Settings(lease_seconds=1.5, concurrency=4, shutdown_grace=0)
    assert Settings.from_env({}).lane_limit == 5
    assert Settings.from_env({"CONCURRENCY": "2"}).lane_limit == 1
    assert Settings.from_env({"LANE_LIMIT": "9"}).lane_limit == 9


@pytest.mark.parametrize(
    "bad", [{"lease_seconds": 0}, {"concurrency": 0}, {"shutdown_grace": -1}, {"lane_limit": 0}]
)
def test_settings_that_cannot_work_are_refused(bad):
    with pytest.raises(ValueError, match=next(iter(bad))):
        Settings(**bad)
