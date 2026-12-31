"""The dashboard: who may see it, what it says, and that nothing a stranger sends can run in it."""

import asyncio
import re
import time

import pytest
from support import eventually
from test_api import EVENT, KEY, api, run_once

from relayq.api.dashboard import Counts, headline, new_session
from relayq.queue import queue
from relayq.webhooks import store

URL = "https://hooks.example/in/secret-token?key=1"


@pytest.fixture
async def browser(dsn):
    """Signed in the way a browser is: with a cookie and no Authorization header."""
    async with api(dsn, key=None) as client:
        await client.post("/login", content=f"key={KEY}")
        yield client


@pytest.fixture
async def dead_job(conn):
    await store.create_endpoint(conn, URL)
    event = await store.create_event(conn, type="order.paid", payload=EVENT)
    job_id = await run_once(conn, permanent=True)
    return event, job_id


# --- Signing in ------------------------------------------------------------


@pytest.mark.parametrize("path", ["/", "/events/evt_1", "/events?id=evt_1"])
async def test_pages_send_strangers_to_the_login(dsn, path):
    async with api(dsn, key=None) as client:
        answer = await client.get(path)
        assert (answer.status_code, answer.headers["location"]) == (303, "/login")
        assert (await client.get("/board")).status_code == 401
        assert (await client.get("/login")).status_code == 200


async def test_right_key_opens_a_session_that_scripts_and_other_sites_cannot_use(dsn):
    async with api(dsn, key=None) as client:
        answer = await client.post("/login", content=f"key={KEY}")

        assert (answer.status_code, answer.headers["location"]) == (303, "/")
        cookie = answer.headers["set-cookie"].lower()
        assert "httponly" in cookie
        assert "samesite=strict" in cookie
        assert KEY not in cookie
        assert (await client.get("/")).status_code == 200

        await client.post("/logout")
        assert (await client.get("/")).status_code == 303


@pytest.mark.parametrize("key", ["", "wrong", KEY[:-1], "schl%C3%BCssel"])
async def test_wrong_key_is_refused_with_an_explanation(dsn, key):
    async with api(dsn, key=None) as client:
        answer = await client.post("/login", content=f"key={key}")
        assert answer.status_code == 401
        assert "not the API key" in answer.text
        assert "set-cookie" not in answer.headers


@pytest.mark.parametrize(
    "cookie",
    [
        "",
        "nonsense",
        "9999999999.",
        "9999999999.00",
        new_session(KEY, now=time.time() - 13 * 3600),  # expired an hour ago
        new_session("another-key-0123456789"),
        new_session(KEY).replace(".", "0.", 1),  # a later expiry with the old signature
    ],
)
async def test_sessions_cannot_be_forged_or_kept_for_ever(dsn, cookie):
    async with api(dsn, key=None) as client:
        answer = await client.get("/", headers={"cookie": f"relayq_session={cookie}"})
    assert answer.status_code == 303


# --- Replaying -------------------------------------------------------------


async def test_replay_button_sends_a_dead_job_back(browser, conn, dead_job):
    _, job_id = dead_job
    assert f'action="/jobs/{job_id}/replay"' in (await browser.get("/")).text

    answer = await browser.post(f"/jobs/{job_id}/replay", headers={"origin": "http://api"})

    assert answer.status_code == 303
    [state] = await (await conn.execute("SELECT state FROM jobs")).fetchone()
    assert state == "ready"
    # Two people clicked, or one clicked twice.
    assert (await browser.post(f"/jobs/{job_id}/replay")).status_code == 303


async def test_replay_is_refused_for_strangers_and_for_other_websites(dsn, browser, conn, dead_job):
    _, job_id = dead_job
    async with api(dsn, key=None) as stranger:
        assert (await stranger.post(f"/jobs/{job_id}/replay")).status_code == 401
    foreign = await browser.post(f"/jobs/{job_id}/replay", headers={"origin": "https://evil.test"})
    assert foreign.status_code == 403
    [state] = await (await conn.execute("SELECT state FROM jobs")).fetchone()
    assert state == "dead"


# --- What strangers send ---------------------------------------------------


async def test_nothing_from_an_event_or_an_answer_becomes_html(browser, conn):
    evil = "<script>alert(1)</script>"
    await store.create_endpoint(conn, f"http://127.0.0.1/{evil}")
    payload = f'{{"type":"x","note":"{evil}"}}'.encode()
    event = await store.create_event(conn, type="x", payload=payload)
    [job] = await queue.claim(conn, worker=f"host-1-{evil}", limit=1, lease_seconds=30)
    await queue.fail(conn, job.id, job.fence, error=evil, delay=0, permanent=True)

    for path in ("/", f"/events/{event.id}"):
        answer = await browser.get(path)
        assert "&lt;script&gt;" in answer.text
        assert evil not in answer.text
        # The second line of defence: no script runs unless it is one of our files.
        policy = answer.headers["content-security-policy"]
        assert "default-src 'none'" in policy
        assert "unsafe" not in policy
        assert not re.search(r"<script(?![^>]*src=)|<style|\son\w+=|\sstyle=", answer.text)
    assert evil not in (await browser.get("/board")).json()["html"]["attempts"]


# --- Public view -----------------------------------------------------------


async def test_public_view_shows_the_board_but_nothing_private(dsn, conn, dead_job):
    event, job_id = dead_job
    await conn.execute("UPDATE jobs SET last_error = 'HTTP 500: private answer'")
    await conn.execute("UPDATE job_attempts SET error = 'HTTP 500: private answer'")
    async with api(dsn, key=None, public_dashboard=True) as client:
        pages = [await client.get(p) for p in ("/", "/board", f"/events/{event.id}")]
        replay = await client.post(f"/jobs/{job_id}/replay")
        assert (await client.get("/v1/jobs?state=dead")).status_code == 401

    assert [p.status_code for p in pages] == [200, 200, 200]
    everything = "".join(p.text for p in pages)
    assert "hooks.example" in everything
    assert "HTTP 500" in everything
    for private in (
        "secret-token",
        "private answer",
        "/replay",
        "&#34;order&#34;:42",
        '"order":42',
    ):
        assert private not in everything
    assert replay.status_code == 401


# --- What it says ----------------------------------------------------------


@pytest.mark.parametrize(
    ("counts", "says"),
    [
        (Counts(), "No events yet"),
        (Counts(succeeded=5), "Every event has been delivered"),
        (Counts(ready=3, succeeded=5), "Every event is delivered or on its way"),
        (Counts(running=1), "Every event is delivered or on its way"),
        (Counts(dead=1, succeeded=5), "1 delivery gave up"),
        (Counts(dead=2, running=1), "2 deliveries gave up"),
        # Worse than dead jobs: nothing moves at all.
        (Counts(ready=3, dead=2, oldest_waiting=61), "Nobody is picking up the work"),
        (Counts(ready=3, running=4, oldest_waiting=61), "The workers cannot keep up"),
    ],
)
def test_headline_names_the_worst_problem(counts, says):
    assert headline(counts)[0] == says


async def test_board_data_shows_a_job_moving_from_a_dead_worker_to_another(browser, conn, dsn):
    endpoint = await store.create_endpoint(conn, URL)
    event = await store.create_event(conn, type="order.paid", payload=EVENT)
    await queue.claim(conn, worker="host-1-aaaa", limit=1, lease_seconds=0.01)
    await eventually(lambda: queue.reap(conn))
    await conn.execute("UPDATE jobs SET run_at = now()")
    await queue.claim(conn, worker="host-2-bbbb", limit=1, lease_seconds=30)

    data = (await browser.get("/board")).json()

    first, second = data["track"]
    assert (first["worker"], first["outcome"]) == ("host-1-aaaa", "lease_expired")
    assert (second["worker"], second["outcome"]) == ("host-2-bbbb", None)
    assert (first["job"], first["run"], second["run"]) == (second["job"], 1, 2)
    assert first["start"] <= first["end"] <= second["start"] <= data["now"]
    assert first["lease"] is None
    assert 25_000 < second["lease"] - data["now"] <= 30_000
    assert (second["event"], second["type"], second["to"]) == (event.id, "order.paid", URL)
    assert endpoint.id == 1


async def test_event_page_explains_what_happens_next(browser, conn):
    await store.create_endpoint(conn, URL)
    event = await store.create_event(conn, type="order.paid", payload=EVENT)

    async def page():
        return (await browser.get(f"/events/{event.id}")).text

    assert "Waiting for a free worker" in await page()
    [job] = await queue.claim(conn, worker="host-1-a", limit=1, lease_seconds=30)
    assert "A worker is sending it now" in await page()
    await queue.fail(conn, job.id, job.fence, error="HTTP 500", delay=600)
    text = await page()
    assert "Attempt 1 of 8 failed. The next one is in 10 min" in text
    assert "HTTP 500" in text
    await conn.execute("UPDATE jobs SET run_at = now()")
    [job] = await queue.claim(conn, worker="host-1-a", limit=1, lease_seconds=30)
    await queue.complete(conn, job.id, job.fence)
    assert "Delivered on attempt 2" in await page()
    assert "&#34;order&#34;:42" in text  # the payload


async def test_events_can_be_found_by_id(browser, conn, dead_job):
    event, _ = dead_job
    found = await browser.get("/events", params={"id": f" {event.id} "})
    assert (found.status_code, found.headers["location"]) == (303, f"/events/{event.id}")
    missing = await browser.get("/events/evt_missing")
    assert missing.status_code == 404
    assert "There is no event with this id" in missing.text


async def test_viewers_at_the_same_moment_share_one_look_at_the_database(browser, conn):
    answers = await asyncio.gather(*(browser.get("/board") for _ in range(10)))
    assert len({answer.json()["now"] for answer in answers}) == 1
    # But a change made here shows up at once, not after the shared look has expired.
    await store.create_endpoint(conn, URL)
    await store.create_event(conn, type="x", payload=EVENT)
    job_id = await run_once(conn, permanent=True)
    await browser.post(f"/jobs/{job_id}/replay")
    summary = (await browser.get("/board")).json()["html"]["summary"]
    assert re.search(r'class="ready"><dt>Waiting</dt><dd>1</dd>', summary)
