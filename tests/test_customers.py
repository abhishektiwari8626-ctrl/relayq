"""Many customers on one relayq: nobody ever gets or sees anything of somebody else."""

import asyncio
import contextlib
import re
from dataclasses import dataclass
from urllib.parse import urlencode

import httpx
import pytest
from fastapi.routing import iter_route_contexts
from support import HttpServer, answer, eventually
from test_api import EVENT, KEY, api, count

from relayq.api.app import create_app
from relayq.db import make_pool
from relayq.queue import queue
from relayq.queue.worker import Settings, Worker
from relayq.webhooks import store
from relayq.webhooks.deliver import KIND, Deliverer, http_client


@dataclass
class Customer:
    id: str
    key: str
    api: httpx.AsyncClient  # with the customer's key
    browser: httpx.AsyncClient  # signed in with the customer's key
    endpoint: store.NewEndpoint
    event: store.Event
    dead_job: int


@pytest.fixture
async def operator(dsn):
    async with api(dsn) as client:
        yield client


@contextlib.asynccontextmanager
async def customer(dsn, conn, id):
    """A customer with one endpoint, one event and one delivery that gave up."""
    key = await store.create_customer(conn, id, f"{id} Inc.")
    endpoint = await store.create_endpoint(
        conn, f"http://127.0.0.1:9/{id}-private-url", customer=id
    )
    payload = b'{"type":"order.paid","note":"%s-private-payload"}' % id.encode()
    event = await store.create_event(conn, type="order.paid", payload=payload, customer=id)
    [job] = await queue.claim(conn, worker=f"host-77-{id}", limit=1, lease_seconds=30)
    error = f"HTTP 500: {id}-private-answer"
    await queue.fail(conn, job.id, job.fence, error=error, delay=0, permanent=True)
    async with api(dsn, key=key) as client, api(dsn, key=None) as browser:
        assert (await browser.post("/login", content=f"key={key}")).status_code == 303
        yield Customer(id, key, client, browser, endpoint, event, job.id)


@pytest.fixture
async def acme(dsn, conn):
    async with customer(dsn, conn, "acme") as acme:
        yield acme


@pytest.fixture
async def rival(dsn, conn, acme):
    async with customer(dsn, conn, "rival") as rival:
        yield rival


async def rows(conn, sql, *params):
    return await (await conn.execute(sql, params)).fetchall()


async def everything(conn):
    """All that a customer could damage."""
    return [
        await rows(conn, f"SELECT * FROM {table} ORDER BY 1")
        for table in ("customers", "endpoints", "events", "jobs", "job_attempts", "paused_lanes")
    ]


# --- Getting only what is meant for you --------------------------------------


async def test_an_event_reaches_only_its_own_customer(conn, dsn, operator):
    async with HttpServer(answer(204)) as acme, HttpServer(answer(204)) as rival:
        for id, server in (("acme", acme), ("rival", rival)):
            made = await operator.post("/v1/customers", json={"id": id, "name": id})
            async with api(dsn, key=made.json()["api_key"]) as client:
                created = await client.post("/v1/endpoints", json={"url": server.url})
                assert (created.status_code, created.json()["customer"]) == (201, id)
        await operator.post("/v1/endpoints", json={"url": rival.url + "?ours"})
        for _ in range(5):
            sent = await operator.post(
                "/v1/events", content=EVENT, headers={"relayq-customer": "acme"}
            )
            assert (sent.json()["customer"], sent.json()["deliveries"]) == ("acme", 1)

        async with make_pool(dsn, max_size=3) as pool, http_client() as http:
            deliver = Deliverer(pool, http, allow_insecure=True)
            worker = Worker(dsn, {KIND: deliver}, Settings(shutdown_grace=0))
            task = asyncio.create_task(worker.run())

            async def arrived():
                return await rows(conn, "SELECT 1 FROM jobs WHERE state = 'succeeded' OFFSET 4")

            await eventually(arrived)
            worker.stop()
            await task
    assert len(acme.requests) == 5
    assert rival.requests == []


async def test_a_delivery_that_mixes_customers_is_impossible(conn, acme, rival):
    # Even if a bug ever made such a job, the worker finds nothing to send.
    assert await store.get_delivery(conn, acme.event.id, rival.endpoint.id) is None
    assert await store.get_delivery(conn, acme.event.id, acme.endpoint.id)


async def test_the_same_idempotency_key_of_two_customers_is_two_events(conn, acme, rival):
    headers = {"idempotency-key": "order-42"}
    first = await acme.api.post("/v1/events", content=EVENT, headers=headers)
    other = await rival.api.post("/v1/events", content=b'{"type":"x"}', headers=headers)

    assert (first.status_code, other.status_code) == (202, 202)
    again = await acme.api.post("/v1/events", content=EVENT, headers=headers)
    assert again.json() == first.json()
    again = await rival.api.post("/v1/events", content=b'{"type":"x"}', headers=headers)
    assert again.json() == other.json()
    assert other.json()["id"] != first.json()["id"]


# --- Reaching for what belongs to somebody else ------------------------------

FOREIGN = [
    ("GET", "/v1/events/{event}", None),
    ("GET", "/v1/endpoints/{endpoint}", None),
    ("PATCH", "/v1/endpoints/{endpoint}", {"status": "paused"}),
    ("PATCH", "/v1/endpoints/{endpoint}", {"url": "http://127.0.0.1:9/stolen"}),
    ("PATCH", "/v1/endpoints/{endpoint}", {"event_types": ["none"]}),
    ("DELETE", "/v1/endpoints/{endpoint}", None),
    ("POST", "/v1/endpoints/{endpoint}/replay", None),
    ("POST", "/v1/jobs/{job}/replay", None),
    ("POST", "/v1/jobs/{job}/cancel", None),
]


@pytest.mark.parametrize(("method", "path", "body"), FOREIGN)
async def test_the_api_finds_nothing_of_somebody_else(conn, acme, rival, method, path, body):
    before = await everything(conn)
    theirs = path.format(event=rival.event.id, endpoint=rival.endpoint.id, job=rival.dead_job)
    refused = await acme.api.request(method, theirs, json=body)
    missing = path.format(event="evt_0", endpoint=999, job=999)
    unknown = await acme.api.request(method, missing, json=body)

    # Exactly what they get for something that does not exist, or they could guess ids.
    assert (refused.status_code, refused.json()) == (404, unknown.json())
    assert await everything(conn) == before


FOREIGN_PAGES = [
    ("GET", "/events/{event}"),
    ("GET", "/receivers/{endpoint}"),
    ("GET", "/live?customer=rival"),
    ("POST", "/jobs/{job}/replay"),
    *[
        ("POST", "/endpoints/{endpoint}/" + action)
        for action in ("test", "change", "pause", "resume", "replay", "delete")
    ],
    ("GET", "/customers"),
    ("POST", "/customers"),
    ("POST", "/customers/rival/key"),
    ("POST", "/customers/rival/delete"),
]


ONLY_OPERATOR = [
    ("GET", "/v1/customers"),
    ("POST", "/v1/customers"),
    ("POST", "/v1/customers/acme/key"),
    ("DELETE", "/v1/customers/acme"),
]


@pytest.mark.parametrize(("method", "path"), FOREIGN_PAGES)
async def test_the_dashboard_shows_and_changes_nothing_of_somebody_else(
    conn, acme, rival, method, path
):
    before = await everything(conn)
    theirs = path.format(event=rival.event.id, endpoint=rival.endpoint.id, job=rival.dead_job)
    content = "url=http://127.0.0.1:9/&id=new&name=New" if method == "POST" else None
    page = await acme.browser.request(method, theirs, content=content)

    assert page.status_code in (200, 403, 404)
    assert "rival-private" not in page.text
    if page.status_code == 200:  # their own board, whatever they add to the address
        assert "acme-private-url" in page.text
    assert await everything(conn) == before


def test_no_page_and_no_part_of_the_api_is_missing_above():
    """Whoever adds a route with an id has to say here what other customers get."""
    app = create_app("postgresql://unused", KEY)
    routes = {
        (method, re.sub(r"{\w+}", "{}", route.path))
        for route in iter_route_contexts(app.routes)
        for method in route.methods or ()
        if "{" in route.path
    }
    tried = {
        (method, re.sub(r"{\w+}|(?<=/customers/)\w+", "{}", path))
        for method, path, *_ in FOREIGN + FOREIGN_PAGES + ONLY_OPERATOR
    }
    tried.add(("POST", "/endpoints/{}/{}"))  # pause, resume, replay and delete

    assert len(routes) > 10
    assert routes - tried == set()


async def test_lists_and_boards_show_only_your_own(acme, rival):
    pages = [
        await acme.api.get("/v1/endpoints"),
        await acme.api.get("/v1/jobs?state=dead"),
        await acme.browser.get("/"),
        await acme.browser.get("/live"),
        await acme.browser.get("/board"),
        await acme.browser.get(f"/events/{acme.event.id}"),
        await acme.browser.get(f"/receivers/{acme.endpoint.id}"),
    ]
    for page in pages:
        assert page.status_code == 200
        assert "rival" not in page.text
        # Nor where our workers run.
        assert "host-77" not in page.text
        assert "pid 77" not in page.text
    assert [e["id"] for e in pages[0].json()["endpoints"]] == [acme.endpoint.id]
    assert [j["id"] for j in pages[1].json()["jobs"]] == [acme.dead_job]
    assert pages[4].json()["track"] == []
    for page in pages[2:4]:
        assert "acme-private-url" in page.text
        assert "acme-private-answer" in page.text


async def test_a_board_counts_only_your_own(acme, rival):
    for _ in range(3):
        await rival.api.post("/v1/events", content=EVENT)
    summary = (await acme.browser.get("/board")).json()["html"]["summary"]
    numbers = re.findall(r"<dt>([\w ]+)</dt><dd>([\d,]+)</dd>", summary)
    assert {name for name, number in numbers if number != "0"} == {"Gave up"}
    assert dict(numbers)["Gave up"] == "1"


async def test_a_lost_worker_is_not_named_to_customers(conn, acme):
    await conn.execute("UPDATE jobs SET last_error = 'lease expired on secret-host-1-ab'")
    for page in (
        await acme.api.get("/v1/jobs?state=dead"),
        await acme.api.get(f"/v1/events/{acme.event.id}"),
        await acme.browser.get("/"),
        await acme.browser.get(f"/events/{acme.event.id}"),
        await acme.browser.get(f"/receivers/{acme.endpoint.id}"),
    ):
        assert "secret-host" not in page.text


async def test_a_public_board_shows_strangers_nothing_of_the_customers(dsn, conn, acme):
    await store.create_endpoint(conn, "http://127.0.0.1:9/ours")
    async with api(dsn, key=None, public_dashboard=True) as stranger:
        board = (await stranger.get("/live")).text + (await stranger.get("/board")).text
        assert "127.0.0.1" in board
        assert "acme" not in board
        assert "order.paid" not in board
        assert (await stranger.get("/live?customer=acme")).text.count("acme") == 0
        assert (await stranger.get(f"/events/{acme.event.id}")).status_code == 404
        assert (await stranger.get(f"/receivers/{acme.endpoint.id}")).status_code == 303
        assert (await stranger.post(f"/endpoints/{acme.endpoint.id}/pause")).status_code == 401


# --- Keys --------------------------------------------------------------------


@pytest.mark.parametrize(("method", "path"), ONLY_OPERATOR)
async def test_customers_cannot_manage_customers(conn, acme, method, path):
    before = await everything(conn)
    body = {"id": "new", "name": "New"}
    assert (await acme.api.request(method, path, json=body)).status_code == 403
    assert await everything(conn) == before


async def test_a_customer_cannot_act_as_another(conn, acme, rival):
    for id, status in (("rival", 403), ("default", 403), ("", 403), ("acme", 202)):
        sent = await acme.api.post("/v1/events", content=EVENT, headers={"relayq-customer": id})
        assert sent.status_code == status, id


async def test_the_operator_must_name_a_customer_that_exists(operator, acme):
    for id in ("nobody", "", "ACME", "x" * 300, "%"):
        sent = await operator.post("/v1/events", content=EVENT, headers={"relayq-customer": id})
        assert sent.status_code == 404, id


async def test_the_operator_sees_everybody_or_the_customer_they_name(operator, acme, rival):
    async def endpoints(**headers):
        found = await operator.get("/v1/endpoints", headers=headers)
        return {e["customer"] for e in found.json()["endpoints"]}

    assert await endpoints() == {"acme", "rival"}
    assert await endpoints(**{"relayq-customer": "acme"}) == {"acme"}
    foreign = await operator.get(
        f"/v1/events/{rival.event.id}", headers={"relayq-customer": "acme"}
    )
    assert foreign.status_code == 404


async def test_a_key_is_shown_once_and_stored_only_as_a_hash(conn, operator):
    made = await operator.post("/v1/customers", json={"id": "acme", "name": "Acme"})
    key = made.json()["api_key"]

    assert key not in (await operator.get("/v1/customers")).text
    [(stored,)] = await rows(conn, "SELECT row_to_json(c)::text FROM customers c WHERE id = 'acme'")
    assert key not in stored
    assert len(key) > 40


async def test_a_new_key_ends_the_old_one_and_its_sessions(dsn, operator, acme):
    new = (await operator.post("/v1/customers/acme/key")).json()["api_key"]

    assert (await acme.api.get("/v1/endpoints")).status_code == 401
    assert (await acme.browser.get("/live")).headers["location"] == "/login"
    assert (await acme.browser.get("/board")).status_code == 401
    async with api(dsn, key=new) as client:
        assert (await client.get("/v1/endpoints")).status_code == 200


@pytest.mark.parametrize("forge", ["other customer", "operator"])
async def test_a_session_cannot_be_turned_into_another(dsn, acme, rival, forge):
    expires, customer, seal = acme.browser.cookies["relayq_session"].split(".")
    assert customer == "acme"
    forged = f"{expires}.{'rival' if forge == 'other customer' else ''}.{seal}"
    async with api(dsn, key=None) as client:
        page = await client.get("/live", headers={"cookie": f"relayq_session={forged}"})
        assert page.status_code == 303


async def test_deleting_a_customer_ends_everything_for_them_and_nobody_else(
    conn, operator, acme, rival
):
    await acme.api.post("/v1/events", content=EVENT)
    await rival.api.post("/v1/events", content=EVENT)
    assert (await operator.delete("/v1/customers/acme")).status_code == 204

    assert (await acme.api.get("/v1/endpoints")).status_code == 401
    assert (await acme.browser.get("/live")).status_code == 303
    states = await rows(
        conn,
        "SELECT p.customer_id, j.state FROM jobs j JOIN endpoints p ON p.id::text = j.lane"
        " ORDER BY j.id",
    )
    assert states == [
        ("acme", "dead"),
        ("rival", "dead"),
        ("acme", "cancelled"),
        ("rival", "ready"),
    ]
    assert (await rival.api.get("/v1/endpoints")).json()["endpoints"][0]["status"] == "active"
    # Neither the id nor the customer can come back by accident.
    named = {"relayq-customer": "acme"}
    assert (await operator.post("/v1/events", content=EVENT, headers=named)).status_code == 404
    again = await operator.post("/v1/customers", json={"id": "acme", "name": "Acme"})
    assert again.status_code == 409
    for gone in ("acme", "default", "nobody"):
        assert (await operator.delete(f"/v1/customers/{gone}")).status_code == 404
        assert (await operator.post(f"/v1/customers/{gone}/key")).status_code == 404


async def test_an_endpoint_cannot_slip_in_while_its_customer_is_deleted(conn, dsn, acme):
    async with make_pool(dsn, max_size=2) as pool, pool.connection() as other:
        async with conn.transaction():
            await store.delete_customer(conn, "acme")
            late = asyncio.create_task(
                store.create_endpoint(other, "http://127.0.0.1:9/", customer="acme")
            )
            await asyncio.sleep(0.3)
            assert not late.done()  # it waits to see how this ends
        with pytest.raises(store.NoSuchCustomer):
            await late
    assert await rows(conn, "SELECT 1 FROM endpoints WHERE deleted_at IS NULL") == []


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"id": "acme"},
        {"id": "Acme", "name": "x"},
        {"id": "a b", "name": "x"},
        {"id": "", "name": "x"},
        {"id": "a" * 64, "name": "x"},
        {"id": "a\n", "name": "x"},
        {"id": "a", "name": ""},
        {"id": "a", "name": "x\x00"},
        {"id": "a", "name": "x", "admin": True},
    ],
)
async def test_bad_customers_are_refused(conn, operator, body):
    assert (await operator.post("/v1/customers", json=body)).status_code == 422
    assert await count(conn, "customers") == 1


# --- The pages for customers -------------------------------------------------


async def post(browser, path, **form):
    return await browser.post(path, content=urlencode(form))


async def test_the_operator_adds_a_customer_who_can_sign_in(dsn, conn):
    async with api(dsn, key=None) as browser, api(dsn, key=None) as theirs:
        await browser.post("/login", content=f"key={KEY}")
        page = await post(browser, "/customers", id="acme", name="Acme <Inc>")
        assert page.status_code == 201
        assert "Acme &lt;Inc&gt;" in page.text
        key = page.text.split("<code>rk_")[1].split("</code>")[0]
        assert key not in (await browser.get("/customers")).text

        assert (await post(theirs, "/login", key=f"rk_{key}")).status_code == 303
        board = await theirs.get("/")
        assert "No events yet" in board.text
        assert 'href="/customers"' not in board.text
        assert "Workers, last 60 seconds" not in board.text
        added = await post(theirs, "/endpoints", url="http://127.0.0.1:9/a", customer="default")
        assert added.status_code == 201
        # What a customer writes into the form does not make it somebody else's.
        assert await rows(conn, "SELECT customer_id FROM endpoints") == [("acme",)]

        for id, name in (("acme", "Again"), ("Bad Id", "x"), ("ok", ""), ("ok", "x\x00")):
            page = await post(browser, "/customers", id=id, name=name)
            assert (page.status_code, 'role="alert"' in page.text) == (422, True)


async def test_the_operator_can_look_at_one_customer(dsn, acme, rival):
    async with api(dsn, key=None) as browser:
        await browser.post("/login", content=f"key={KEY}")
        both = (await browser.get("/live")).text
        one = (await browser.get("/live?customer=acme")).text
        data = (await browser.get("/board?customer=acme")).text
        added = await post(browser, "/endpoints", url="http://127.0.0.1:9/b", customer="acme")
        assert (await browser.get("/live?customer=nobody")).status_code == 404
    assert "rival-private-url" in both
    assert "acme-private-url" in both
    for page in (one, data):
        assert "acme-private-url" in page
        assert "rival" not in page
    assert "of acme" in added.text


async def test_deleting_a_customer_from_the_page(dsn, conn, acme):
    async with api(dsn, key=None) as browser:
        await browser.post("/login", content=f"key={KEY}")
        assert (await browser.post("/customers/acme/delete")).status_code == 303
        assert "acme Inc." not in (await browser.get("/customers")).text
        evil = {"origin": "https://evil.test"}
        assert (await browser.post("/customers/x/delete", headers=evil)).status_code == 403
    assert (await acme.browser.get("/live")).status_code == 303
