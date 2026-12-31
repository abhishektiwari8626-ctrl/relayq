"""SPEC.md, phase 5: kill a worker and watch its job move to another one on screen."""

import asyncio
import os
import re
import socket

import pytest
from playwright.sync_api import Error, expect, sync_playwright
from support import HttpServer, answer, eventually

from relayq.webhooks import store

KEY = "key-for-the-browser-test"


def watch(url, kill):
    """Sign in, kill the worker that has the job, and read what the page says."""
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch()
        except Error:
            if os.environ.get("CI"):
                raise
            pytest.skip("run this once: uv run playwright install chromium --only-shell")
        page = browser.new_page()
        problems = []
        page.on("pageerror", lambda error: problems.append(str(error)))
        page.goto(url)
        page.get_by_label("API key").fill(KEY)
        page.get_by_role("button", name="Sign in").click()
        expect(page.locator("#track .bar.running")).to_have_count(1, timeout=10_000)
        victim = page.locator("#track .lane-name").text_content()

        kill()

        handover = page.locator("#handover")
        expect(handover).to_have_text(
            re.compile(f"^{victim} went silent. 1 job moved to pid "), timeout=20_000
        )
        expect(page.locator("#track .bar.lease_expired")).to_have_count(1)
        expect(page.locator("#track .pass")).to_have_count(1)
        expect(page.locator("#track .lane")).to_have_count(2)
        expect(page.get_by_role("heading", level=1)).to_have_text(
            "Every event has been delivered", timeout=10_000
        )
        browser.close()
        return problems


async def test_a_killed_workers_job_moves_to_another_worker_on_screen(dsn, conn, start_process):
    with socket.create_server(("127.0.0.1", 0)) as probe:
        port = probe.getsockname()[1]
    env = {"DATABASE_URL": dsn, "API_KEY": KEY, "ALLOW_INSECURE_TARGETS": "true"}
    api = start_process("-m", "relayq.cli", "api", "--port", str(port), env=env)
    await api.said("INFO:     Uvicorn running")

    # The first worker never gets its answer. The second one does.
    async with HttpServer(None, answer(200)) as receiver:
        await store.create_endpoint(conn, receiver.url)
        await store.create_event(conn, type="order.paid", payload=b'{"type":"order.paid"}')
        settings = env | {"LEASE_SECONDS": 2}
        first = start_process("-m", "relayq.cli", "worker", env=settings)

        async def sending():
            return len(receiver.requests) == 1

        await eventually(sending)
        start_process("-m", "relayq.cli", "worker", env=settings)
        url = f"http://127.0.0.1:{port}"
        problems = await asyncio.to_thread(watch, url, first.close)

    assert problems == []
