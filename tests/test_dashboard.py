"""The dashboard: who may see it, what it says, and that nothing a stranger sends can run in it."""

import asyncio
import re
import time
from pathlib import Path
from urllib.parse import urlencode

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


@pytest.mark.parametrize("path", ["/live", "/events/evt_1", "/events?id=evt_1"])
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
        assert (await client.get("/live")).status_code == 200

        await client.post("/logout")
        assert (await client.get("/live")).status_code == 303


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
        session = {"cookie": f"relayq_session={cookie}"}
        assert (await client.get("/live", headers=session)).status_code == 303
        assert 'id="handover" class="story"' in (await client.get("/", headers=session)).text


# --- The product page --------------------------------------------------------


async def test_strangers_see_what_relayq_is_and_nothing_about_this_server(dsn, conn, dead_job):
    event, _ = dead_job
    async with api(dsn, key=None) as client:
        answer = await client.get("/")
    assert answer.status_code == 200
    assert "Nothing gets lost." in answer.text
    assert 'href="/login"' in answer.text
    assert 'href="/live"' not in answer.text  # it would only ask for the key
    for private in (event.id, "example.com", "order.paid", "Replay"):
        assert private not in answer.text


async def test_a_public_board_is_linked_from_the_product_page(dsn):
    async with api(dsn, key=None, public_dashboard=True) as client:
        assert 'href="/live"' in (await client.get("/")).text


async def test_whoever_is_signed_in_gets_the_board_at_once(browser):
    assert "Workers, last 60 seconds" in (await browser.get("/")).text


async def test_the_product_page_shows_the_sql_that_really_runs(dsn):
    async with api(dsn, key=None) as client:
        text = (await client.get("/")).text
    for marked in (
        "ON CONFLICT (customer_id, idempotency_key) DO NOTHING",
        "lease_until &lt;= clock_timestamp()",
        "fence = %(fence)s",
    ):
        assert f"<mark>{marked}</mark>" in text


async def test_the_product_pages_numbers_are_the_measured_ones(dsn):
    """docs/chaos.md is what the chaos test printed. The page must not drift away from it."""
    report = (Path(__file__).parent.parent / "docs/chaos.md").read_text(encoding="utf-8")

    def total(name):
        [row] = [r for r in report.splitlines() if r.startswith(f"| {name}")]
        return int(row.split("|")[-2].replace(",", ""))

    sent, twice = total("Events sent"), total("Webhooks received more than once")
    killed = total("Workers killed at random") + total("Workers killed by their own job")
    async with api(dsn, key=None) as client:
        text = (await client.get("/")).text
    assert (
        f"sent {sent:,} events through relayq. Meanwhile it killed {killed} workers, froze"
        f" {total('Workers frozen')} and crashed the database {total('Database crashes')} times."
    ) in text
    assert f'data-all="{sent}" data-twice="{twice}"' in text
    assert f"{sent - twice:,} arrived once" in text
    assert f"{twice:,} arrived more than once" in text
    assert total("Events the receiver never got") == total("**Events lost**") == 0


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

    for path in ("/", "/live", f"/events/{event.id}"):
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
        pages = [await client.get(p) for p in ("/live", "/board", f"/events/{event.id}")]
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
        (Counts(ready=3, running=4, oldest_waiting=61, unserved=61), "The workers cannot keep up"),
        # Workers are busy with that receiver. More workers would not help it.
        (Counts(ready=3, running=4, oldest_waiting=61), "A receiver answers too slowly"),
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


# --- Trying it out ---------------------------------------------------------


async def add_receiver(browser, url, **headers):
    return await browser.post("/endpoints", content=urlencode({"url": url}), headers=headers)


async def rows(conn, sql):
    return await (await conn.execute(sql)).fetchall()


async def test_a_new_install_says_what_to_do_first(browser):
    text = (await browser.get("/")).text
    assert "Add a receiver" in text
    assert 'action="/endpoints"' in text
    assert "Send a test" not in text  # there is nobody to send it to


async def test_a_receiver_can_be_added_from_the_page_and_shows_its_secret_once(browser, conn):
    url = "http://127.0.0.1:9/hook"  # must resolve, unlike URL
    answer = await add_receiver(browser, url)

    assert answer.status_code == 201
    [(stored, secret)] = await rows(conn, "SELECT url, secret FROM endpoints")
    assert stored == url
    assert secret in answer.text
    board = (await browser.get("/")).text
    assert "127.0.0.1:9/hook" in board
    assert secret not in board


async def test_an_address_that_is_not_allowed_is_explained_and_not_stored(dsn, conn):
    async with api(dsn, key=None, allow_insecure=False) as browser:
        await browser.post("/login", content=f"key={KEY}")
        answer = await add_receiver(browser, "http://127.0.0.1/hook")
    assert answer.status_code == 422
    assert 'role="alert"' in answer.text
    assert 'value="http://127.0.0.1/hook"' in answer.text  # nobody likes to type it again
    assert await rows(conn, "SELECT 1 FROM endpoints") == []


async def test_a_test_event_goes_to_the_chosen_receiver_only(browser, conn):
    await store.create_endpoint(conn, URL)
    chosen = await store.create_endpoint(conn, URL)

    answer = await browser.post(f"/endpoints/{chosen.id}/test")

    [(event_id, event_type)] = await rows(conn, "SELECT id, type FROM events")
    assert (answer.status_code, answer.headers["location"]) == (303, f"/events/{event_id}")
    assert event_type == "relayq.test"
    [(payload,)] = await rows(conn, "SELECT payload FROM jobs")
    assert payload == {"event_id": event_id, "endpoint_id": chosen.id}


async def test_a_receiver_that_is_turned_off_gets_no_test(browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    await store.disable_endpoint(conn, endpoint.id, "the receiver answered 410 Gone")

    board = (await browser.get("/")).text
    assert "the receiver answered 410 Gone" in board
    assert "Send a test" not in board
    for missing in (endpoint.id, 99, 2**63):
        assert (await browser.post(f"/endpoints/{missing}/test")).status_code == 404
    assert await rows(conn, "SELECT 1 FROM events") == []


async def test_strangers_and_other_websites_cannot_add_receivers_or_send_tests(dsn, browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    evil = {"origin": "https://evil.test"}
    async with api(dsn, key=None, public_dashboard=True) as stranger:
        assert (await add_receiver(stranger, URL)).status_code == 401
        assert (await stranger.post(f"/endpoints/{endpoint.id}/test")).status_code == 401
        page = (await stranger.get("/live")).text
        assert "<form" not in page.partition("<main")[2]
        assert "secret-token" not in page
    assert (await add_receiver(browser, URL, **evil)).status_code == 403
    assert (await browser.post(f"/endpoints/{endpoint.id}/test", headers=evil)).status_code == 403
    assert len(await rows(conn, "SELECT 1 FROM endpoints")) == 1
    assert await rows(conn, "SELECT 1 FROM events") == []


# --- Knowing that it works -------------------------------------------------


async def test_the_test_events_page_says_whether_it_worked(browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    path = (await browser.post(f"/endpoints/{endpoint.id}/test")).headers["location"]

    async def page():
        return (await browser.get(path)).text

    text = await page()
    assert "Sending your test" in text
    assert "data-unfinished" in text  # the script keeps looking
    [job] = await queue.claim(conn, worker="host-1-a", limit=1, lease_seconds=30)
    await queue.fail(conn, job.id, job.fence, error="HTTP 500", delay=600)
    assert "Not delivered yet" in await page()

    await conn.execute("UPDATE jobs SET run_at = now()")
    [job] = await queue.claim(conn, worker="host-1-a", limit=1, lease_seconds=30)
    await queue.complete(conn, job.id, job.fence)
    text = await page()
    assert "It works" in text
    assert "data-unfinished" not in text


async def test_a_test_that_failed_for_good_does_not_say_that_it_works(browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    path = (await browser.post(f"/endpoints/{endpoint.id}/test")).headers["location"]
    await run_once(conn, permanent=True)
    text = (await browser.get(path)).text
    assert "The test was not delivered" in text
    assert "It works" not in text


async def test_board_says_when_the_last_delivery_was(browser, conn, dsn):
    await store.create_endpoint(conn, URL)
    await store.create_event(conn, type="order.paid", payload=EVENT)
    assert "Last delivery" not in (await browser.get("/")).text
    [job] = await queue.claim(conn, worker="host-1-a", limit=1, lease_seconds=30)
    await queue.complete(conn, job.id, job.fence)
    await conn.execute("UPDATE job_attempts SET finished_at = now() - interval '3 hours'")

    async with api(dsn, key=None, public_dashboard=True) as later:
        assert "Last delivery 3 h ago" in (await later.get("/live")).text


@pytest.mark.parametrize(
    ("waiting", "says"),
    [(4.9, ""), (5, "Some are waiting for a free worker, the oldest for 5.0 s.")],
)
def test_a_queue_that_is_growing_is_mentioned_before_it_is_a_problem(waiting, says):
    assert headline(Counts(ready=3, running=1, oldest_waiting=waiting))[1] == says
