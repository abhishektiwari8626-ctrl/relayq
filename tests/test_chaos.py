"""The chaos test is only worth something if its checks can fail.

Each test here puts one kind of damage into a healthy result and expects exactly
the matching check to notice.
"""

import asyncio
import random
from collections import Counter
from datetime import timedelta

import httpx
import psycopg
import pytest

from chaos.invariants import Pause, check
from chaos.postgres import CrashablePostgres
from chaos.receiver import Receiver

EVENTS = {"evt_1": 1, "evt_2": 2}  # and which endpoint has to get them


@pytest.fixture
async def healthy(conn):
    """Two delivered jobs and one dead job of each harmful kind."""
    await conn.execute(
        "INSERT INTO jobs (kind, payload, dedupe_key, state, attempt, fence, finished_at, lane)"
        " VALUES"
        " ('webhook', '{\"event_id\": \"evt_1\"}', 'evt_1:1', 'succeeded', 1, 1, now(), '1'),"
        " ('webhook', '{\"event_id\": \"evt_2\"}', 'evt_2:2', 'succeeded', 2, 2, now(), '2'),"
        " ('always_fails', '{}', 'bad_1', 'dead', 1, 1, now(), ''),"
        " ('kills_worker', '{}', 'bad_2', 'dead', 1, 1, now(), '')"
    )
    await conn.execute(
        "INSERT INTO job_attempts (job_id, fence, worker, finished_at, outcome) VALUES"
        " (1, 1, 'A', now(), 'succeeded'),"
        " (2, 1, 'A', now(), 'lease_expired'), (2, 2, 'B', now(), 'succeeded'),"
        " (3, 1, 'A', now(), 'failed'), (4, 1, 'A', now(), 'lease_expired')"
    )
    await conn.execute(
        "INSERT INTO events (id, type, payload_bytes, request_hash) VALUES"
        " ('evt_1', 't', '', ''), ('evt_2', 't', '', '')"
    )
    return conn


async def failed_checks(
    conn, first=("evt_1",), second=("evt_2",), accepted=((1, 1), (2, 2)), pauses=()
):
    results = await check(
        conn,
        events=EVENTS,
        received={1: Counter(first), 2: Counter(second)},
        pauses=pauses,
        accepted=set(accepted),
        harmful_jobs=2,
    )
    return {r.name: r.found for r in results if not r.ok}


async def test_healthy_result_passes_and_duplicates_are_allowed(healthy):
    assert await failed_checks(healthy) == {}
    assert await failed_checks(healthy, ["evt_1", "evt_1"]) == {}


@pytest.mark.parametrize(
    ("damage", "expected"),
    [
        (
            "UPDATE jobs SET state = 'dead' WHERE id = 1",
            {"Normal jobs not `succeeded`": 1},
        ),
        (  # the job vanished completely
            "DELETE FROM jobs WHERE id = 1",
            {"Normal jobs not `succeeded`": 1},
        ),
        (
            "UPDATE job_attempts SET outcome = 'succeeded' WHERE job_id = 2",
            {"Jobs with more than one accepted completion": 1},
        ),
        (
            "UPDATE job_attempts SET outcome = 'failed' WHERE job_id = 1",
            {"Jobs `succeeded` without an accepted completion": 1},
        ),
        (
            "UPDATE job_attempts SET outcome = NULL WHERE job_id = 2 AND fence = 1",
            {"Attempts left without an outcome": 1},
        ),
        (  # the sender was told evt_2 when it asked again
            "INSERT INTO events (id, type, payload_bytes, request_hash) VALUES ('evt_3','t','','')",
            {"Events stored twice because a request was repeated": 1},
        ),
        (
            "UPDATE jobs SET state = 'ready', finished_at = NULL WHERE id = 4",
            {"Harmful jobs that are `dead`": 1},
        ),
    ],
)
async def test_each_kind_of_damage_is_noticed(healthy, damage, expected):
    await healthy.execute(damage)
    # Without the workers' own records, which would notice some of these as well.
    assert await failed_checks(healthy, accepted=()) == expected


async def test_event_the_receiver_never_got_is_noticed(healthy):
    never_got = {"Normal jobs the receiver never got": 1}
    assert await failed_checks(healthy, second=[]) == never_got


async def test_event_that_reached_somebody_else_as_well_is_noticed(healthy):
    leaked = {"Webhooks that reached the wrong receiver": 1}
    assert await failed_checks(healthy, first=["evt_1", "evt_2"]) == leaked
    assert await failed_checks(healthy, first=["evt_1", "evt_9"]) == leaked


async def test_delivery_to_a_paused_receiver_is_noticed(healthy):
    [now] = await (await healthy.execute("SELECT now()")).fetchone()
    minute = timedelta(minutes=1)
    while_it_ran = Pause(1, now - minute, now + minute)
    before = Pause(1, now - 2 * minute, now - minute)
    assert await failed_checks(healthy, pauses=[before]) == {}
    assert await failed_checks(healthy, pauses=[before, while_it_ran]) == {
        "Deliveries started while their receiver was paused": 1
    }


async def test_write_accepted_from_a_zombie_is_noticed(healthy):
    # Worker A was told "accepted" for fence 1 of job 2, which had expired. The final
    # state of the job looks perfect, so only the worker's own log can reveal this.
    zombie = await failed_checks(healthy, accepted=[(1, 1), (2, 1), (2, 2)])
    assert zombie == {"Completions accepted without holding the lease": 1}


async def test_completion_the_worker_could_not_log_is_fine(healthy):
    # Killed after the commit and before the log line.
    assert await failed_checks(healthy, accepted=[(1, 1)]) == {}


async def test_receiver_records_what_it_accepted_and_only_that():
    async with Receiver(random.Random(1), failure_rate=0.5, delay=lambda rng: 0) as receiver:
        async with httpx.AsyncClient() as client:
            answers = await asyncio.gather(
                *(
                    client.post(receiver.url, headers={"webhook-id": f"evt_{n}"}, content=b"{}")
                    for n in range(100)
                )
            )
    accepted = {f"evt_{n}" for n, answer in enumerate(answers) if answer.status_code == 200}

    assert 20 < len(accepted) < 80
    assert receiver.received == Counter(accepted)
    assert receiver.refused == 100 - len(accepted)


def test_private_postgres_tries_another_port_when_one_is_taken(crashable_postgres):
    second = CrashablePostgres(ports=[crashable_postgres.port, crashable_postgres.port + 1])
    try:
        assert second.port == crashable_postgres.port + 1
        with psycopg.connect(second.dsn) as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)
    finally:
        second.close()


def test_docker_errors_are_shown(crashable_postgres):
    with pytest.raises(RuntimeError, match="port"):
        CrashablePostgres(ports=[crashable_postgres.port])
