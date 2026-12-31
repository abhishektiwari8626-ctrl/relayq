"""SPEC.md, phase 5: kill a worker and watch its job move to another one on screen."""

import asyncio
import contextlib
import os
import re
import socket

import httpx
import pytest
from playwright.sync_api import Error, expect, sync_playwright
from support import HttpServer, answer, eventually
from test_api import run_once

from relayq.webhooks import store

KEY = "key-for-the-browser-test"


@contextlib.contextmanager
def visitor():
    """A page in a real browser. Fails if a script on it does."""
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch()
        except Error:
            if os.environ.get("CI"):
                raise
            pytest.skip("run this once: uv run playwright install chromium --only-shell")
        page = browser.new_page()
        page.set_default_timeout(10_000)
        problems = []
        page.on("pageerror", lambda error: problems.append(str(error)))
        yield page
        browser.close()
    assert problems == []


@contextlib.contextmanager
def signed_in(url):
    with visitor() as page:
        page.goto(url)
        page.get_by_role("link", name="Sign in").click()
        page.get_by_label("API key").fill(KEY)
        page.get_by_role("button", name="Sign in").click()
        yield page


def watch(url, kill):
    """Kill the worker that has the job, and read what the page says."""
    with signed_in(url) as page:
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


def try_it(url, receiver):
    """What a newcomer does: add a receiver, send a test, and wait without reloading."""
    with signed_in(url) as page:
        page.get_by_role("link", name="Add a receiver").click()
        page.get_by_label("Address of a new receiver").fill(receiver)
        page.get_by_role("button", name="Add receiver").click()
        page.get_by_role("button", name="Send a test").click()
        title = page.get_by_role("heading", level=1)
        expect(title).to_have_text("Not delivered yet", timeout=10_000)
        expect(page.get_by_text("HTTP 500")).to_be_visible()
        expect(title).to_have_text("It works", timeout=30_000)
        expect(page.locator("#said")).to_contain_text("It works. Delivered on attempt 2")
        page.get_by_role("link", name="Board").click()
        expect(page.locator(".proof")).to_contain_text("Last delivery")


@pytest.fixture
async def dashboard(dsn, start_process):
    """The address of a running API, and the settings for its workers."""
    with socket.create_server(("127.0.0.1", 0)) as probe:
        port = probe.getsockname()[1]
    env = {"DATABASE_URL": dsn, "API_KEY": KEY, "ALLOW_INSECURE_TARGETS": "true"}
    api = start_process("-m", "relayq.cli", "api", "--port", str(port), env=env)
    await api.said("INFO:     Uvicorn running")
    return f"http://127.0.0.1:{port}", env


async def test_a_newcomer_can_test_it_without_a_terminal(dashboard, start_process):
    url, env = dashboard
    start_process("-m", "relayq.cli", "worker", env=env)
    async with HttpServer(answer(500), answer(200)) as receiver:
        await asyncio.to_thread(try_it, url, receiver.url)
        assert len(receiver.requests) == 2


def first_day(url, receiver):
    """A customer from the first key to the first event, with a pause in between."""
    with signed_in(url) as page:
        page.get_by_role("link", name="Customers").click()
        page.get_by_label("Name").fill("Acme Inc.")
        page.get_by_label("Short id").fill("acme")
        page.get_by_role("button", name="Add customer").click()
        key = page.get_by_text(re.compile("^rk_")).text_content()
        page.get_by_role("button", name="Sign out").click()

        page.get_by_role("link", name="Sign in").click()
        page.get_by_label("API key").fill(key)
        page.get_by_role("button", name="Sign in").click()
        expect(page.get_by_role("link", name="Customers")).to_have_count(0)
        page.get_by_role("link", name="Add a receiver").click()
        page.get_by_label("Address of a new receiver").fill(receiver)
        page.get_by_label("Only these events").fill("order.*")
        page.get_by_role("button", name="Add receiver").click()
        page.get_by_role("link", name="Board").click()
        page.get_by_role("link", name=receiver.removeprefix("http://")).click()
        page.get_by_role("button", name="Pause").click()
        expect(page.get_by_text("Paused. New deliveries wait here")).to_be_visible()

        # The application of whoever runs relayq, which has another key.
        headers = {"authorization": f"Bearer {KEY}", "relayq-customer": "acme"}
        for type in ("user.signed_up", "order.paid"):
            sent = httpx.post(f"{url}/v1/events", json={"type": type}, headers=headers)
            assert sent.status_code == 202
        page.get_by_role("link", name="Board").click()
        expect(page.get_by_text("Paused, 1 waiting")).to_be_visible()  # without reloading
        page.get_by_role("link", name=receiver.removeprefix("http://")).click()
        page.get_by_role("button", name="Resume").click()
        page.get_by_role("link", name="Board").click()
        expect(page.get_by_role("heading", level=1)).to_have_text("Every event has been delivered")


async def test_a_customer_adds_and_pauses_a_receiver(dashboard, start_process):
    url, env = dashboard
    start_process("-m", "relayq.cli", "worker", env=env)
    async with HttpServer(answer(200)) as receiver:
        await asyncio.to_thread(first_day, url, receiver.url)
        assert [b"order.paid" in request.body for request in receiver.requests] == [True]


def replay(url):
    with signed_in(url) as page:
        page.get_by_role("button", name="Replay").click()
        expect(page.get_by_text("No delivery has given up")).to_be_visible(timeout=10_000)


def play(url):
    """Crash two workers of the simulation, and see that every event is still accounted for."""
    with visitor() as page:
        page.goto(url)
        story = page.locator("#handover")
        page.get_by_role("button", name="Crash a worker").click()  # takes the busiest one
        expect(story).to_contain_text(re.compile("^Worker [123] crashed while it held [1-4] job"))
        victim = story.text_content()[: len("Worker 1")]
        expect(page.get_by_role("button", name=f"{victim} is restarting")).to_be_visible()
        expect(story).to_have_text(
            re.compile(f"^{victim} went silent. [1-4] jobs? moved to Worker [123]")
        )
        page.get_by_role("button", name=re.compile("^Crash Worker")).first.click()
        expect(page.get_by_role("button", name="is restarting")).to_have_count(2)
        read = "() => [...document.querySelectorAll('[data-count]')].map(n => +n.textContent)"
        sent, moving, delivered, _, lost = page.evaluate(read)
        assert (sent - moving - delivered, lost) == (0, 0)
        assert delivered > 0


async def test_visitors_can_crash_a_worker_on_the_product_page(dashboard):
    url, _ = dashboard
    await asyncio.to_thread(play, url)


async def test_the_replay_button_works_in_a_real_browser(conn, dashboard):
    url, _ = dashboard
    await store.create_endpoint(conn, "http://127.0.0.1:9/hook")
    await store.create_event(conn, type="order.paid", payload=b'{"type":"order.paid"}')
    await run_once(conn, permanent=True)
    await asyncio.to_thread(replay, url)
    [state] = await (await conn.execute("SELECT state FROM jobs")).fetchone()
    assert state == "ready"


async def test_a_killed_workers_job_moves_to_another_worker_on_screen(
    conn, dashboard, start_process
):
    url, env = dashboard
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
        await asyncio.to_thread(watch, url, first.close)
