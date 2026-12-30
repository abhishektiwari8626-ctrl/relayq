"""T1 to T8 from SPEC.md section 10, plus the remaining behaviour of queue.py."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.rows import dict_row

from relayq.queue import queue

LEASE = 30


async def claim_one(conn, worker="A"):
    [job] = await queue.claim(conn, worker=worker, limit=1, lease_seconds=LEASE)
    return job


async def expire_lease(conn, job_id):
    """Put the lease in the past, as if the worker had been silent for too long.

    Moving the deadline instead of sleeping keeps these tests fast and exact.
    """
    await conn.execute(
        "UPDATE jobs SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
        [job_id],
    )


async def make_dead(conn):
    await queue.enqueue(conn, "k")
    job = await claim_one(conn)
    assert await queue.fail(conn, job.id, job.fence, error="x", delay=0, permanent=True) == "dead"
    return job


async def fetch(conn, query, params=()):
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def job_row(conn, job_id):
    [row] = await fetch(conn, "SELECT * FROM jobs WHERE id = %s", [job_id])
    return row


async def attempt_rows(conn, job_id):
    return await fetch(
        conn, "SELECT * FROM job_attempts WHERE job_id = %s ORDER BY fence", [job_id]
    )


async def everything(conn, job_id):
    return await job_row(conn, job_id), await attempt_rows(conn, job_id)


# What a worker can write about a job it holds. Each returns something falsy
# when the job is no longer that worker's.
async def do_complete(conn, job):
    return await queue.complete(conn, job.id, job.fence)


async def do_fail(conn, job):
    return await queue.fail(conn, job.id, job.fence, error="from worker", delay=0)


async def do_release(conn, job):
    return await queue.release(conn, job.id, job.fence)


worker_writes = pytest.mark.parametrize("write", [do_complete, do_fail, do_release])


# --- T1: concurrent claims -------------------------------------------------


def test_t1_16_threads_claim_3000_jobs_exactly_once_each(dsn):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO jobs (kind) SELECT 'k' FROM generate_series(1, 3000)")

    start_together = threading.Barrier(16, timeout=30)

    async def drain(worker):
        claimed = []
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
            start_together.wait()
            while jobs := await queue.claim(conn, worker=worker, limit=5, lease_seconds=300):
                claimed += [job.id for job in jobs]
        return claimed

    def thread(number):
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            return runner.run(drain(f"w{number}"))

    with ThreadPoolExecutor(16) as pool:
        per_worker = list(pool.map(thread, range(16)))

    # If one thread had done everything, nothing would have been contended.
    assert sum(1 for ids in per_worker if ids) > 1
    all_claims = [job_id for ids in per_worker for job_id in ids]
    assert len(all_claims) == 3000
    assert len(set(all_claims)) == 3000
    with psycopg.connect(dsn) as conn:
        assert conn.execute(
            "SELECT state, attempt, fence, count(*) FROM jobs GROUP BY 1, 2, 3"
        ).fetchall() == [("running", 1, 1, 3000)]
        assert conn.execute("SELECT count(*) FROM job_attempts").fetchone() == (3000,)


# --- T2: heartbeats --------------------------------------------------------


async def test_t2_expired_lease_cannot_be_renewed(conn):
    await queue.enqueue(conn, "k")
    job = await claim_one(conn)
    await expire_lease(conn, job.id)
    before = await everything(conn, job.id)

    assert await queue.heartbeat(conn, [(job.id, job.fence)], lease_seconds=LEASE) == set()
    assert await everything(conn, job.id) == before


async def test_heartbeat_extends_only_the_leases_still_held(conn):
    for _ in range(2):
        await queue.enqueue(conn, "k")
    held, lost = await queue.claim(conn, worker="A", limit=2, lease_seconds=LEASE)
    await expire_lease(conn, lost.id)
    before = (await job_row(conn, held.id))["lease_until"]

    renewed = await queue.heartbeat(
        conn, [(held.id, held.fence), (lost.id, lost.fence)], lease_seconds=LEASE + 60
    )

    assert renewed == {held.id}
    assert (await job_row(conn, held.id))["lease_until"] >= before + timedelta(seconds=60)


async def test_heartbeat_with_an_old_fence_does_not_renew_the_new_owners_lease(conn):
    await queue.enqueue(conn, "k")
    a = await claim_one(conn, "A")
    await expire_lease(conn, a.id)
    await queue.reap(conn)
    await conn.execute("UPDATE jobs SET run_at = now()")
    await claim_one(conn, "B")

    assert await queue.heartbeat(conn, [(a.id, a.fence)], lease_seconds=LEASE) == set()


# --- T3: zombies -----------------------------------------------------------


@worker_writes
async def test_t3_zombie_cannot_touch_a_job_that_was_reclaimed(conn, write):
    await queue.enqueue(conn, "k")
    a = await claim_one(conn, "A")
    await expire_lease(conn, a.id)
    assert await queue.reap(conn) == [(a.id, "ready")]
    await conn.execute("UPDATE jobs SET run_at = now()")  # skip the random retry delay
    b = await claim_one(conn, "B")
    assert b.id == a.id
    before = await everything(conn, a.id)

    assert not await write(conn, a)
    assert await everything(conn, a.id) == before

    assert await queue.complete(conn, b.id, b.fence)
    assert (await job_row(conn, b.id))["state"] == "succeeded"
    assert [(r["worker"], r["outcome"]) for r in await attempt_rows(conn, b.id)] == [
        ("A", "lease_expired"),
        ("B", "succeeded"),
    ]


@worker_writes
async def test_t3_expired_lease_blocks_writes_even_before_the_reaper_runs(conn, write):
    await queue.enqueue(conn, "k")
    a = await claim_one(conn, "A")
    await expire_lease(conn, a.id)
    before = await everything(conn, a.id)

    assert not await write(conn, a)
    assert await everything(conn, a.id) == before


# --- T4: dedupe ------------------------------------------------------------


async def test_t4_same_dedupe_key_twice_creates_one_job(conn):
    first = await queue.enqueue(conn, "k", {"n": 1}, dedupe_key="order-42")
    second = await queue.enqueue(conn, "k", {"n": 2}, dedupe_key="order-42")

    assert first is not None
    assert second is None
    rows = await fetch(conn, "SELECT id, payload FROM jobs")
    assert rows == [{"id": first, "payload": {"n": 1}}]


async def test_jobs_without_a_dedupe_key_are_never_merged(conn):
    assert await queue.enqueue(conn, "k") != await queue.enqueue(conn, "k")


# --- T5: failures ----------------------------------------------------------


async def test_t5_failing_max_attempts_times_ends_dead(conn):
    job_id = await queue.enqueue(conn, "k", max_attempts=3)

    states = []
    for _ in range(3):
        job = await claim_one(conn)
        states.append(await queue.fail(conn, job.id, job.fence, error="boom", delay=0))

    assert states == ["ready", "ready", "dead"]
    row = await job_row(conn, job_id)
    assert (row["state"], row["attempt"], row["last_error"]) == ("dead", 3, "boom")
    assert row["finished_at"] is not None
    assert await queue.claim(conn, worker="A", limit=1, lease_seconds=LEASE) == []
    assert [(r["outcome"], r["error"]) for r in await attempt_rows(conn, job_id)] == [
        ("failed", "boom")
    ] * 3


async def test_t5_permanent_error_is_dead_at_once(conn):
    await queue.enqueue(conn, "k", max_attempts=8)
    job = await claim_one(conn)

    state = await queue.fail(conn, job.id, job.fence, error="gone", delay=0, permanent=True)

    assert state == "dead"
    row = await job_row(conn, job.id)
    assert (row["state"], row["attempt"]) == ("dead", 1)


async def test_failed_job_waits_for_its_delay(conn):
    await queue.enqueue(conn, "k")
    job = await claim_one(conn)

    assert await queue.fail(conn, job.id, job.fence, error="x", delay=3600) == "ready"

    assert await queue.claim(conn, worker="A", limit=1, lease_seconds=LEASE) == []
    wait = (await job_row(conn, job.id))["run_at"] - datetime.now(UTC)
    assert timedelta(minutes=59) < wait < timedelta(minutes=61)


# --- T6 and T7: attempt and fence are different counters -------------------


async def test_t6_release_gives_the_attempt_back_but_fence_still_grows(conn):
    await queue.enqueue(conn, "k")
    first = await claim_one(conn, "A")
    assert (first.attempt, first.fence) == (1, 1)

    assert await queue.release(conn, first.id, first.fence)

    row = await job_row(conn, first.id)
    assert (row["state"], row["attempt"], row["fence"]) == ("ready", 0, 1)
    second = await claim_one(conn, "B")
    assert (second.attempt, second.fence) == (1, 2)
    assert (await attempt_rows(conn, first.id))[0]["outcome"] == "released"


async def test_t7_replay_resets_attempt_but_not_fence(conn):
    dead = await make_dead(conn)

    assert await queue.replay(conn, dead.id)

    row = await job_row(conn, dead.id)
    assert (row["state"], row["attempt"], row["fence"]) == ("ready", 0, 1)
    again = await claim_one(conn)
    assert (again.attempt, again.fence) == (1, 2)


async def test_replay_refuses_a_job_that_is_not_dead(conn):
    job_id = await queue.enqueue(conn, "k")
    before = await everything(conn, job_id)

    assert not await queue.replay(conn, job_id)
    assert await everything(conn, job_id) == before


# --- T8: transactions ------------------------------------------------------


async def test_t8_rolled_back_transaction_leaves_no_job(conn):
    async with conn.transaction(force_rollback=True):
        rolled_back = await queue.enqueue(conn, "rolled back")
        assert await job_row(conn, rolled_back)
    async with conn.transaction():
        await queue.enqueue(conn, "committed")

    assert await fetch(conn, "SELECT kind FROM jobs") == [{"kind": "committed"}]


# --- claim, reap and cancel ------------------------------------------------


async def test_claim_returns_due_jobs_oldest_first_up_to_the_limit(conn):
    now = datetime.now(UTC)
    await queue.enqueue(conn, "future", run_at=now + timedelta(hours=1))
    await queue.enqueue(conn, "newer", run_at=now - timedelta(minutes=1))
    await queue.enqueue(conn, "oldest", {"a": 1}, run_at=now - timedelta(minutes=9), max_attempts=4)

    [job] = await queue.claim(conn, worker="A", limit=1, lease_seconds=LEASE)
    assert (job.kind, job.payload, job.attempt, job.max_attempts) == ("oldest", {"a": 1}, 1, 4)

    rest = await queue.claim(conn, worker="A", limit=10, lease_seconds=LEASE)
    assert [job.kind for job in rest] == ["newer"]


async def test_reap_ignores_live_leases_and_kills_jobs_out_of_attempts(conn):
    for attempts in (1, 2, 2):
        await queue.enqueue(conn, "k", max_attempts=attempts)
    last_try, has_more, alive = sorted(
        await queue.claim(conn, worker="A", limit=3, lease_seconds=LEASE), key=lambda j: j.id
    )
    await expire_lease(conn, last_try.id)
    await expire_lease(conn, has_more.id)

    assert sorted(await queue.reap(conn)) == [(last_try.id, "dead"), (has_more.id, "ready")]
    assert (await job_row(conn, alive.id))["state"] == "running"
    assert (await job_row(conn, last_try.id))["last_error"] == "lease expired on A"


async def test_cancel_works_only_while_the_job_is_waiting(conn):
    job_id = await queue.enqueue(conn, "k")
    assert await queue.cancel(conn, job_id)
    assert (await job_row(conn, job_id))["state"] == "cancelled"
    assert await queue.claim(conn, worker="A", limit=1, lease_seconds=LEASE) == []

    await queue.enqueue(conn, "k")
    running = await claim_one(conn)
    assert not await queue.cancel(conn, running.id)
    assert (await job_row(conn, running.id))["state"] == "running"


async def test_claim_and_reap_skip_locked_jobs_instead_of_waiting(conn, dsn):
    for _ in range(4):
        await queue.enqueue(conn, "k")
    ready_locked, ready_free, expired_locked, expired_free = range(1, 5)
    await conn.execute(
        "UPDATE jobs SET state = 'running', locked_by = 'A', lease_until = now() - interval '1 s'"
        " WHERE id >= 3"
    )
    await conn.execute("SET lock_timeout = '2s'")  # waiting would be an error, not a hang

    async with (
        await psycopg.AsyncConnection.connect(dsn) as other,
        other.transaction(force_rollback=True),
    ):
        await other.execute(
            "SELECT FROM jobs WHERE id = ANY(%s) FOR UPDATE", [[ready_locked, expired_locked]]
        )
        claimed = await queue.claim(conn, worker="B", limit=10, lease_seconds=LEASE)
        reaped = await queue.reap(conn)

    assert [job.id for job in claimed] == [ready_free]
    assert [job_id for job_id, _ in reaped] == [expired_free]
