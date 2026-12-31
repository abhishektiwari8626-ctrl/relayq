"""The real commands, as real processes, talking over real HTTP."""

import asyncio
import os
import subprocess
import sys

import httpx
import psycopg
import pytest
from standardwebhooks import Webhook
from support import HttpServer, answer, eventually

from relayq import cli
from relayq.queue.worker import Settings, Worker

KEY = "test-key-0123456789"


async def test_event_travels_from_the_api_through_the_worker_to_the_receiver(dsn, start_process):
    env = {"DATABASE_URL": dsn, "API_KEY": KEY, "ALLOW_INSECURE_TARGETS": "true"}
    api = start_process("-m", "relayq.cli", "api", "--port", "0", env=env)
    worker = start_process("-m", "relayq.cli", "worker", env=env)
    running = await api.said("INFO:     Uvicorn running on ")
    url = running.split()[4]

    async with HttpServer(answer(200)) as receiver:
        async with httpx.AsyncClient(
            base_url=url, headers={"authorization": f"Bearer {KEY}"}, trust_env=False
        ) as client:
            endpoint = (await client.post("/v1/endpoints", json={"url": receiver.url})).json()
            body = b'{"type":"order.paid",  "data":{"order":42}}'
            event = await client.post("/v1/events", content=body)
            assert event.status_code == 202

            async def delivered():
                details = (await client.get(f"/v1/events/{event.json()['id']}")).json()
                return details["deliveries"][0]["state"] == "succeeded"

            await eventually(delivered)
        [request] = receiver.requests

    assert request.body == body
    assert Webhook(endpoint["secret"]).verify(request.body, request.headers)["type"] == "order.paid"
    worker.terminate()
    assert await worker.exited() == 0
    api.terminate()
    await api.exited()


async def test_all_needs_nothing_but_an_empty_database(empty_database, start_process):
    """What a small host does: one process, its port in PORT, and a stop while work goes on."""
    env = {"DATABASE_URL": empty_database, "API_KEY": KEY, "ALLOW_INSECURE_TARGETS": "true"}
    process = start_process("-m", "relayq.cli", "all", env=env | {"PORT": "0"})
    url = (await process.said("INFO:     Uvicorn running on ")).split()[4]

    arrived, answer_now = asyncio.Event(), asyncio.Event()

    async def slow_receiver(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        arrived.set()
        await answer_now.wait()
        writer.write(answer(200))
        await writer.drain()
        writer.close()

    receiver = await asyncio.start_server(slow_receiver, "127.0.0.1", 0)
    port = receiver.sockets[0].getsockname()[1]
    async with httpx.AsyncClient(
        base_url=url, headers={"authorization": f"Bearer {KEY}"}, trust_env=False
    ) as client:
        await client.post("/v1/endpoints", json={"url": f"http://127.0.0.1:{port}/hook"})
        assert (await client.post("/v1/events", json={"type": "order.paid"})).status_code == 202
        async with asyncio.timeout(20):
            await arrived.wait()

    process.terminate()
    await process.said("INFO:     Finished server process")
    assert process.exit_code is None  # the website is gone, the delivery is not
    answer_now.set()
    assert await process.exited() == 0
    receiver.close()
    async with await psycopg.AsyncConnection.connect(empty_database) as conn:
        rows = await (await conn.execute("SELECT state, attempt FROM jobs")).fetchall()
    assert rows == [("succeeded", 1)]


async def test_all_does_not_show_its_metrics_to_strangers(dsn, start_process):
    env = {"DATABASE_URL": dsn, "API_KEY": KEY}
    process = start_process("-m", "relayq.cli", "all", "--port", "0", env=env)
    url = (await process.said("INFO:     Uvicorn running on ")).split()[4]

    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        stranger = await client.get("/metrics")
        operator = await client.get("/metrics", headers={"authorization": f"Bearer {KEY}"})

    assert stranger.status_code == 401
    assert "jobs_total" not in stranger.text
    assert 'jobs_total{state="dead"}' in operator.text


async def test_all_ends_when_its_worker_breaks(dsn, monkeypatch):
    """A website without a worker would accept events and never deliver them."""

    async def breaks(self):
        raise RuntimeError("the worker broke")

    monkeypatch.setattr(Worker, "run", breaks)
    with pytest.raises(RuntimeError, match="the worker broke"):
        async with asyncio.timeout(10) as patience:
            await cli.run_all(
                dsn, KEY, Settings(), host="127.0.0.1", port=0, retention_days=0, options={}
            )
    assert not patience.expired()  # it ended by itself


@pytest.mark.parametrize(
    ("command", "env", "complaint"),
    [
        ("migrate", {}, "DATABASE_URL"),
        ("worker", {}, "DATABASE_URL"),
        ("api", {"DATABASE_URL": "postgresql://x"}, "API_KEY"),
        ("api", {"DATABASE_URL": "postgresql://x", "API_KEY": "short"}, "API_KEY"),
        ("all", {"DATABASE_URL": "postgresql://x"}, "API_KEY"),
        ("all", {"DATABASE_URL": "postgresql://x", "API_KEY": KEY, "PORT": "web"}, "PORT"),
        # A typo here must not silently mean "secure", or "insecure".
        (
            "worker",
            {"DATABASE_URL": "postgresql://x", "ALLOW_INSECURE_TARGETS": "yes"},
            "ALLOW_INSECURE_TARGETS",
        ),
    ],
)
def test_commands_refuse_to_start_with_missing_or_unsafe_settings(command, env, complaint):
    clean = {
        k: v
        for k, v in os.environ.items()
        if k not in ("DATABASE_URL", "API_KEY", "ALLOW_INSECURE_TARGETS", "PORT")
    }
    done = subprocess.run(
        [sys.executable, "-m", "relayq.cli", command],
        env=clean | env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 2
    assert complaint in done.stderr
