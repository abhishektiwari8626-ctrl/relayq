"""What an endpoint gets: chosen events, nothing while paused, nothing after it was deleted.

And what relayq does on its own: report deliveries that gave up, and delete old events.
"""

import asyncio
import json
import re

import psycopg
import pytest
from support import HttpServer, answer, eventually
from test_api import EVENT, KEY, api, client, run_once  # noqa: F401 (client is a fixture)
from test_deliver import webhooks  # noqa: F401

from relayq.cli import MIGRATIONS, migrate
from relayq.db import make_pool
from relayq.queue import queue
from relayq.webhooks import housekeeping, store
from relayq.webhooks.housekeeping import FAILED, delete_old_events, report_failures

URL = "http://127.0.0.1:9/hook"


async def rows(conn, sql, *params):
    return await (await conn.execute(sql, params)).fetchall()


async def send(http, type="order.paid", **headers):
    body = json.dumps({"type": type}).encode()
    sent = await http.post("/v1/events", content=body, headers=headers)
    assert sent.status_code == 202
    return sent.json()


# --- Choosing events ---------------------------------------------------------


@pytest.mark.parametrize(
    ("wanted", "type", "gets_it"),
    [
        (None, "order.paid", True),
        (["order.paid"], "order.paid", True),
        (["order.paid"], "order.paid.twice", False),
        (["order.paid"], "order", False),
        (["order.paid", "user.made"], "user.made", True),
        (["order.*"], "order.paid", True),
        (["order.*"], "order.item.added", True),
        (["order.*"], "order", False),
        (["order.*"], "orders.paid", False),
        (["order.*"], "reorder.paid", False),
        (["ord_r.*"], "order.paid", False),  # not a LIKE pattern
    ],
)
async def test_an_endpoint_gets_the_types_it_asked_for(client, wanted, type, gets_it):  # noqa: F811
    made = await client.post("/v1/endpoints", json={"url": URL, "event_types": wanted})
    assert made.json()["event_types"] == wanted
    assert (await send(client, type))["deliveries"] == int(gets_it)


@pytest.mark.parametrize(
    "types", [[], ["*"], [""], ["order.**"], ["a b"], [".*"], [1], "order.paid", ["a"] * 101]
)
async def test_bad_event_types_are_refused(client, conn, types):  # noqa: F811
    refused = await client.post("/v1/endpoints", json={"url": URL, "event_types": types})
    assert refused.status_code == 422
    good = await store.create_endpoint(conn, URL)
    refused = await client.patch(f"/v1/endpoints/{good.id}", json={"event_types": types})
    assert refused.status_code == 422


async def test_changing_the_types_counts_from_the_next_event(client):  # noqa: F811
    path = f"/v1/endpoints/{(await client.post('/v1/endpoints', json={'url': URL})).json()['id']}"
    changed = await client.patch(path, json={"event_types": ["invoice.*", "invoice.*"]})
    assert changed.json()["event_types"] == ["invoice.*"]
    assert (await send(client, "order.paid"))["deliveries"] == 0
    # A change of something else leaves them alone, and null means all again.
    await client.patch(path, json={"url": URL + "2"})
    assert (await client.get(path)).json()["event_types"] == ["invoice.*"]
    await client.patch(path, json={"event_types": None})
    assert (await send(client, "order.paid"))["deliveries"] == 1


async def test_nobody_can_send_news_in_the_name_of_relayq(client):  # noqa: F811
    refused = await client.post("/v1/events", json={"type": FAILED})
    assert refused.status_code == 422


@pytest.mark.parametrize(
    "body", [{"satus": "paused"}, {"status": "disabled"}, {"status": None}, {"url": None}, []]
)
async def test_a_mistake_in_a_change_is_not_ignored(client, conn, body):  # noqa: F811
    endpoint = await store.create_endpoint(conn, URL)
    refused = await client.patch(f"/v1/endpoints/{endpoint.id}", json=body)
    assert refused.status_code == 422


# --- Pausing -----------------------------------------------------------------


async def test_deliveries_of_a_paused_endpoint_wait_and_nothing_is_lost(webhooks, conn, client):  # noqa: F811
    async with HttpServer(answer(204)) as paused, HttpServer(answer(204)) as other:
        endpoint = await store.create_endpoint(conn, paused.url)
        await store.create_endpoint(conn, other.url)
        path = f"/v1/endpoints/{endpoint.id}"
        assert (await client.patch(path, json={"status": "paused"})).json()["status"] == "paused"
        async with webhooks.worker():
            for _ in range(3):
                await send(client)

            async def reached(server=other):
                return len(server.requests) == 3

            await eventually(reached)
            await asyncio.sleep(0.5)
            assert paused.requests == []
            # Waiting costs no attempts, however long it takes.
            assert await rows(
                conn, "SELECT DISTINCT state, attempt FROM jobs WHERE lane = %s", str(endpoint.id)
            ) == [("ready", 0)]

            await client.patch(path, json={"status": "active"})
            await eventually(lambda: reached(paused))


async def test_an_endpoint_that_answered_410_can_be_turned_on_again(client, conn):  # noqa: F811
    endpoint = await store.create_endpoint(conn, URL)
    await store.disable_endpoint(conn, endpoint.id, "the receiver answered 410 Gone")
    path = f"/v1/endpoints/{endpoint.id}"
    assert (await client.get(path)).json()["status"] == "disabled"
    assert (await send(client))["deliveries"] == 0
    on = (await client.patch(path, json={"status": "active"})).json()
    assert (on["status"], on["disabled_reason"]) == ("active", None)
    assert (await send(client))["deliveries"] == 1


# --- Deleting ----------------------------------------------------------------


async def test_a_deleted_endpoint_gets_nothing_more(client, conn):  # noqa: F811
    endpoint = await store.create_endpoint(conn, URL)
    event = await send(client)
    path = f"/v1/endpoints/{endpoint.id}"
    await client.patch(path, json={"status": "paused"})
    assert (await client.delete(path)).status_code == 204

    assert await rows(conn, "SELECT state FROM jobs") == [("cancelled",)]
    assert await rows(conn, "SELECT secret FROM endpoints") == [("",)]
    assert await rows(conn, "SELECT 1 FROM paused_lanes") == []
    assert (await send(client))["deliveries"] == 0
    assert (await client.get("/v1/endpoints")).json()["endpoints"] == []
    for method, where in [("GET", ""), ("PATCH", ""), ("DELETE", ""), ("POST", "/replay")]:
        gone = await client.request(method, path + where, json={})
        assert gone.status_code == 404, method
    # What was sent there before can still be looked up.
    assert (await client.get(f"/v1/events/{event['id']}")).json()["deliveries"][0]["url"] == URL


async def test_a_delivery_of_a_deleted_endpoint_cannot_be_replayed(client, conn):  # noqa: F811
    endpoint = await store.create_endpoint(conn, URL)
    await send(client)
    job_id = await run_once(conn, permanent=True)
    await client.delete(f"/v1/endpoints/{endpoint.id}")
    assert (await client.post(f"/v1/jobs/{job_id}/replay")).status_code == 409
    assert await rows(conn, "SELECT state FROM jobs") == [("dead",)]


async def test_an_event_that_slips_past_a_deletion_is_not_sent(webhooks, conn, dsn):  # noqa: F811
    async with HttpServer(answer(204)) as server:
        endpoint = await store.create_endpoint(conn, server.url)
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as other:
            async with other.transaction():  # accepted, but not committed yet
                await store.create_event(other, type="x", payload=EVENT)
                await store.delete_endpoint(conn, endpoint.id, None)
        async with webhooks.worker():
            job = await webhooks.after_attempt(1)
        assert (job["state"], job["last_error"]) == ("dead", "the endpoint was deleted")
        assert server.requests == []


# --- Replaying everything ----------------------------------------------------


async def test_everything_that_gave_up_can_be_replayed_at_once(client, conn):  # noqa: F811
    endpoint = await store.create_endpoint(conn, URL, event_types=["a"])
    await store.create_endpoint(conn, URL, event_types=["b"])
    for type in "aab":
        await send(client, type)
        await run_once(conn, permanent=True)
    replayed = await client.post(f"/v1/endpoints/{endpoint.id}/replay")
    assert replayed.json() == {"id": endpoint.id, "replayed": 2}
    states = await rows(conn, "SELECT state FROM jobs ORDER BY id")
    assert states == [("ready",), ("ready",), ("dead",)]


# --- Reports about failures --------------------------------------------------


async def gives_up(conn, customer="default", error="HTTP 500", type="order.paid"):
    event = await store.create_event(conn, type=type, payload=EVENT, customer=customer)
    while jobs := await queue.claim(conn, worker="host-1-x", limit=10, lease_seconds=30):
        for job in jobs:
            await queue.fail(conn, job.id, job.fence, error=error, delay=0, permanent=True)
    return event.id


async def reports(conn):
    found = await rows(
        conn, "SELECT customer_id, payload_bytes FROM events WHERE type = %s ORDER BY 1", FAILED
    )
    return [(customer, json.loads(payload)) for customer, payload in found]


async def test_the_customer_and_the_operator_hear_about_failures(conn):
    await store.create_customer(conn, "acme", "Acme")
    await store.create_customer(conn, "rival", "Rival")
    broken = await store.create_endpoint(conn, URL, customer="acme")
    for customer in ("acme", "rival", "default"):
        await store.create_endpoint(conn, URL, customer=customer, event_types=[FAILED])
    events = [await gives_up(conn, "acme"), await gives_up(conn, "acme", "HTTP 503")]

    assert await report_failures(conn, settle=0) == 1

    found = await reports(conn)
    assert [customer for customer, _ in found] == ["acme", "default"]  # and not the rival
    for _, report in found:
        assert report["type"] == FAILED
        assert (report["customer"], report["endpoint_id"]) == ("acme", broken.id)
        assert (report["gave_up"], report["last_error"]) == (2, "HTTP 503")
        assert report["latest_events"] == events[::-1]
    # Not to the endpoint that takes every event, but did not ask for this one by name.
    asked = (
        "SELECT j.lane FROM jobs j JOIN events e ON e.id = payload->>'event_id' WHERE e.type = %s"
    )
    assert str(broken.id) not in {lane for (lane,) in await rows(conn, asked, FAILED)}


async def test_a_report_comes_at_most_once_an_hour_and_misses_nothing(conn):
    await store.create_endpoint(conn, URL)
    await store.create_endpoint(conn, URL, event_types=[FAILED])
    await gives_up(conn)
    assert await report_failures(conn, settle=0) == 1
    assert await report_failures(conn, settle=0) == 0  # nothing new

    await gives_up(conn)
    await gives_up(conn)
    assert await report_failures(conn, settle=0) == 0  # too early
    await conn.execute("UPDATE endpoints SET reported_at = now() - interval '61 minutes'")
    assert await report_failures(conn, settle=0) == 1
    assert sorted(r["gave_up"] for _, r in await reports(conn)) == [1, 2]


async def test_a_report_that_fails_is_not_reported_again(conn):
    await store.create_endpoint(conn, URL, event_types=["order.*", FAILED])
    await gives_up(conn)
    await report_failures(conn, settle=0)
    while jobs := await queue.claim(conn, worker="w", limit=10, lease_seconds=30):
        for job in jobs:
            await queue.fail(conn, job.id, job.fence, error="x", delay=0, permanent=True)
    await conn.execute("UPDATE endpoints SET reported_at = NULL")
    assert await report_failures(conn, settle=0) == 0
    assert len(await reports(conn)) == 1


async def test_a_report_does_not_name_our_servers(conn):
    await store.create_endpoint(conn, URL)
    await store.create_endpoint(conn, URL, event_types=[FAILED])
    await gives_up(conn, error="lease expired on secret-host-1-ab")
    await report_failures(conn, settle=0)
    [(_, report)] = await reports(conn)
    assert report["last_error"] == "the worker was lost"


async def test_two_workers_make_one_report(conn, dsn):
    await store.create_endpoint(conn, URL)
    await store.create_endpoint(conn, URL, event_types=[FAILED])
    await gives_up(conn)
    async with make_pool(dsn, max_size=4) as pool:

        async def report():
            async with pool.connection() as conn:
                return await report_failures(conn, settle=0)

        assert sum(await asyncio.gather(*(report() for _ in range(4)))) == 1
    assert len(await reports(conn)) == 1


# --- Cleaning up -------------------------------------------------------------


async def age(conn, *event_ids, days=31):
    await conn.execute(
        "UPDATE events SET created_at = now() - make_interval(days => %s) WHERE id = ANY(%s)",
        [days, list(event_ids)],
    )


async def test_old_events_go_with_their_deliveries_and_new_ones_stay(conn):
    await store.create_endpoint(conn, URL)
    old = [await gives_up(conn) for _ in range(5)]
    new = await gives_up(conn)
    await age(conn, *old)
    await age(conn, new, days=29)

    assert await delete_old_events(conn, days=30, batch=2) == 5

    assert await rows(conn, "SELECT id FROM events") == [(new,)]
    assert await rows(conn, "SELECT payload->>'event_id' FROM jobs") == [(new,)]
    assert len(await rows(conn, "SELECT 1 FROM job_attempts")) == 1


@pytest.mark.parametrize("state", ["ready", "running"])
async def test_an_old_event_stays_while_something_is_left_to_deliver(conn, state):
    await store.create_endpoint(conn, URL)
    await store.create_endpoint(conn, URL)
    event = await store.create_event(conn, type="x", payload=EVENT)
    done, open_ = await queue.claim(conn, worker="w", limit=2, lease_seconds=30, lane_limit=2)
    await queue.complete(conn, done.id, done.fence)
    if state == "ready":
        await queue.fail(conn, open_.id, open_.fence, error="x", delay=100)
    await age(conn, event.id)

    assert await delete_old_events(conn, days=30) == 0
    states = await rows(conn, "SELECT state FROM jobs ORDER BY state")
    assert states == sorted([(state,), ("succeeded",)])


async def test_a_replay_during_the_cleanup_wins(conn, dsn):
    await store.create_endpoint(conn, URL)
    event = await gives_up(conn)
    await age(conn, event)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as other:
        async with other.transaction():
            [(job_id,)] = await rows(other, "SELECT id FROM jobs")
            await queue.replay(other, job_id)
            cleanup = asyncio.create_task(delete_old_events(conn, days=30))
            await asyncio.sleep(0.3)
            assert not cleanup.done()  # it waits to see how the replay ends
        assert await cleanup == 0
    assert await rows(conn, "SELECT state FROM jobs") == [("ready",)]
    assert await rows(conn, "SELECT id FROM events") == [(event,)]


async def test_housekeeping_goes_on_after_trouble(conn, dsn, monkeypatch):
    await store.create_endpoint(conn, URL)
    await store.create_endpoint(conn, URL, event_types=[FAILED])
    await gives_up(conn)
    await conn.execute("UPDATE jobs SET finished_at = now() - interval '1 minute'")
    await conn.execute("UPDATE endpoints SET reported_until = now() - interval '1 hour'")
    calls = 0
    real = housekeeping.report_failures

    async def breaks_twice(conn):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise psycopg.OperationalError("the connection was closed")
        if calls == 2:
            raise RuntimeError("a bug")
        return await real(conn)

    monkeypatch.setattr(housekeeping, "report_failures", breaks_twice)
    async with make_pool(dsn, max_size=1) as pool:
        task = asyncio.create_task(housekeeping.keep_house(pool, retention_days=30, every=0.01))
        try:
            await eventually(lambda: reports(conn))
        finally:
            task.cancel()
            await asyncio.wait([task])


# --- An older database -------------------------------------------------------


def test_an_update_keeps_what_is_in_the_database(empty_database, monkeypatch):
    monkeypatch.setattr("relayq.cli.MIGRATIONS", MIGRATIONS[:3])
    migrate(empty_database)
    with psycopg.connect(empty_database, autocommit=True) as conn:
        conn.execute("INSERT INTO endpoints (url, secret) VALUES (%s, 's'), (%s, 's')", [URL, URL])
        conn.execute(
            "INSERT INTO events (id, type, payload_bytes, idempotency_key, request_hash)"
            " VALUES ('evt_1', 'x', '{}', 'key', '')"
        )
        conn.execute(
            "INSERT INTO jobs (kind, payload, dedupe_key) VALUES"
            """ ('webhook', '{"event_id": "evt_1", "endpoint_id": 2}', 'evt_1:2'),"""
            " ('other', '{}', NULL)"
        )
        monkeypatch.undo()
        assert migrate(empty_database) == ["queue-002", "webhooks-002"]

        assert conn.execute("SELECT lane FROM jobs ORDER BY id").fetchall() == [("2",), ("",)]
        assert (
            conn.execute("SELECT customer_id, event_types, enabled FROM endpoints").fetchall()
            == [("default", None, True)] * 2
        )
        assert conn.execute("SELECT customer_id FROM events").fetchone() == ("default",)


# --- The page of a receiver --------------------------------------------------


@pytest.fixture
async def browser(dsn):
    async with api(dsn, key=None) as browser:
        await browser.post("/login", content=f"key={KEY}")
        yield browser


async def test_the_page_of_a_receiver_does_what_its_buttons_say(browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    await gives_up(conn)
    path = f"/endpoints/{endpoint.id}"

    async def status():
        found = await store.get_endpoint(conn, endpoint.id, None)
        return found and found.status

    page = (await browser.get(f"/receivers/{endpoint.id}")).text
    for button in ("test", "pause", "replay", "change", "delete"):
        assert f'action="{path}/{button}"' in page
    assert (await browser.post(path + "/pause")).status_code == 303
    assert await status() == "paused"
    page = (await browser.get(f"/receivers/{endpoint.id}")).text
    assert f'action="{path}/resume"' in page
    assert "nothing gets lost" in page
    assert "Paused" in (await browser.get("/")).text

    await browser.post(path + "/replay")
    assert await rows(conn, "SELECT state FROM jobs") == [("ready",)]
    [(event_id,)] = await rows(conn, "SELECT id FROM events")
    assert "On hold" in (await browser.get(f"/events/{event_id}")).text
    await browser.post(path + "/resume")
    assert await status() == "active"
    await browser.post(path + "/delete")
    assert await status() is None
    assert (await browser.get(f"/receivers/{endpoint.id}")).status_code == 404


async def test_settings_are_saved_or_explained(browser, conn):
    endpoint = await store.create_endpoint(conn, URL)
    path = f"/endpoints/{endpoint.id}/change"
    saved = await browser.post(path, content=f"url={URL}2&event_types=order.paid, invoice.*")
    assert saved.status_code == 303
    now = await store.get_endpoint(conn, endpoint.id, None)
    assert (now.url, now.event_types) == (URL + "2", ["order.paid", "invoice.*"])

    for form in (f"url={URL}&event_types=what?", "url=nonsense&event_types=", "url="):
        refused = await browser.post(path, content=form)
        assert (refused.status_code, 'role="alert"' in refused.text) == (422, True), form
        wrong = "event_types" if "what" in form else "url"  # where the cursor waits
        assert re.search(rf'<input id="{wrong}"[^>]*autofocus', refused.text)
    assert await store.get_endpoint(conn, endpoint.id, None) == now

    await browser.post(path, content=f"url={URL}&event_types=")
    assert (await store.get_endpoint(conn, endpoint.id, None)).event_types is None


@pytest.mark.parametrize("path", ["/receivers/99", "/receivers/0", f"/receivers/{2**70}"])
async def test_a_receiver_that_does_not_exist(browser, path):
    assert (await browser.get(path)).status_code == 404
