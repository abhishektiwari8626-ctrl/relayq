"""The real commands, as real processes, talking over real HTTP."""

import os
import subprocess
import sys

import httpx
import pytest
from standardwebhooks import Webhook
from support import HttpServer, answer, eventually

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


@pytest.mark.parametrize(
    ("command", "env", "complaint"),
    [
        ("migrate", {}, "DATABASE_URL"),
        ("worker", {}, "DATABASE_URL"),
        ("api", {"DATABASE_URL": "postgresql://x"}, "API_KEY"),
        ("api", {"DATABASE_URL": "postgresql://x", "API_KEY": "short"}, "API_KEY"),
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
        if k not in ("DATABASE_URL", "API_KEY", "ALLOW_INSECURE_TARGETS")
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
