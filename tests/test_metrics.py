"""The numbers of SPEC.md section 9, read the way Prometheus reads them."""

import asyncio
import contextlib
import socket

import httpx
import psycopg
import pytest
from prometheus_client import REGISTRY
from prometheus_client.parser import text_string_to_metric_families
from support import HttpServer, answer, eventually
from test_api import KEY, api
from test_deliver import Webhooks
from test_worker import running_worker

from relayq.queue import queue
from relayq.webhooks import store


def samples(text):
    return {
        (s.name, *s.labels.values()): s.value
        for family in text_string_to_metric_families(text)
        for s in family.samples
    }


async def test_api_reports_the_state_of_the_queue_without_a_key(dsn, conn):
    async with api(dsn, key=None) as client:
        empty = samples((await client.get("/metrics")).text)
        for _ in range(3):
            await queue.enqueue(conn, "k")
        await conn.execute("UPDATE jobs SET run_at = now() - interval '90 s' WHERE id = 1")
        await conn.execute("UPDATE jobs SET run_at = now() + interval '1 h' WHERE id = 3")
        [job] = await queue.claim(conn, worker="A", limit=1, lease_seconds=30)
        await queue.fail(conn, job.id, job.fence, error="x", delay=0, permanent=True)
        await conn.execute("UPDATE jobs SET run_at = now() - interval '40 s' WHERE id = 2")
        found = samples((await client.get("/metrics")).text)
        await conn.execute("DELETE FROM jobs WHERE id = 2")
        only_later = samples((await client.get("/metrics")).text)

    # Every state is there from the start, or an alert on it would never have data.
    assert empty["jobs_total", "dead"] == 0
    assert empty["oldest_ready_age_seconds",] == 0
    assert empty["attempts_total", "lease_expired"] == 0
    assert found["jobs_total", "ready"] == 2
    assert found["jobs_total", "dead"] == 1
    assert found["attempts_total", "failed"] == 1
    # Job 3 waits as well, but nobody is supposed to run it yet.
    assert found["oldest_ready_age_seconds",] == pytest.approx(40, abs=5)
    assert only_later["oldest_ready_age_seconds",] == 0
    assert ("dead_tuples", "jobs") in found


async def test_private_metrics_are_for_the_operator_only(dsn, conn):
    customer_key = await store.create_customer(conn, "acme", "Acme Inc.")
    status = {}
    for who, key in {"stranger": None, "customer": customer_key, "operator": KEY}.items():
        async with api(dsn, key=key, public_metrics=False) as client:
            status[who] = (await client.get("/metrics")).status_code

    assert status == {"stranger": 401, "customer": 403, "operator": 200}


async def test_a_forgotten_transaction_shows_up(dsn, conn):
    name = "oldest_transaction_age_seconds"
    async with api(dsn, key=None) as client:

        async def age():
            return samples((await client.get("/metrics")).text)[name,]

        assert await age() == 0
        async with await psycopg.AsyncConnection.connect(dsn) as forgotten:
            await forgotten.execute("SELECT count(*) FROM jobs")
            await asyncio.sleep(0.3)  # makes it old, does not wait for anything
            assert 0.3 <= await age() < 20
            await forgotten.rollback()
            # The connection is still open, but no longer in anybody's way.
            assert await age() == 0


def counted(name):
    return REGISTRY.get_sample_value(name) or 0


async def test_worker_counts_claims_reaped_jobs_and_refused_results(dsn, conn):
    names = ("claim_duration_seconds_count", "reaped_total", "stale_writes_rejected_total")
    before = {name: counted(name) for name in names}

    async def loses_its_job(job):
        await conn.execute("UPDATE jobs SET fence = fence + 1 WHERE id = %s", [job.id])

    abandoned = await queue.enqueue(conn, "abandoned")
    await queue.claim(conn, worker="dead", limit=1, lease_seconds=0.01)
    await queue.enqueue(conn, "stolen")

    async with running_worker(dsn, {"stolen": loses_its_job, "abandoned": loses_its_job}):

        async def both_happened():
            return all(counted(name) > before[name] for name in names)

        await eventually(both_happened)
    assert abandoned == 1


async def test_deliveries_are_timed_whatever_their_result(dsn, conn):
    webhooks = Webhooks(dsn, conn)
    before = counted("delivery_duration_seconds_count")
    async with HttpServer(answer(500)) as server:
        await webhooks.create(server.url)
        async with webhooks.worker():
            await webhooks.after_attempt(1)
    assert counted("delivery_duration_seconds_count") == before + 1


async def test_worker_command_serves_its_metrics_when_asked(dsn, start_process):
    with socket.create_server(("127.0.0.1", 0)) as probe:
        port = probe.getsockname()[1]
    start_process("-m", "relayq.cli", "worker", env={"DATABASE_URL": dsn, "METRICS_PORT": port})

    async with httpx.AsyncClient(trust_env=False) as client:

        async def claimed():
            with contextlib.suppress(httpx.ConnectError):
                found = samples((await client.get(f"http://127.0.0.1:{port}/metrics")).text)
                return found["claim_duration_seconds_count",] > 0

        await eventually(claimed)
