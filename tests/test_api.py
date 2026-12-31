"""T15 and T18, and every route of SPEC.md 7.2 including the ways it can go wrong."""

import asyncio
import contextlib

import httpx
import pytest

from relayq.api.app import create_app
from relayq.queue import queue
from relayq.webhooks import store

KEY = "test-key-0123456789"
EVENT = b'{"type":"order.paid", "data":{"order":42}}'


@contextlib.asynccontextmanager
async def api(dsn, key=KEY, **options):
    app = create_app(dsn, KEY, **{"allow_insecure": True} | options)
    transport = httpx.ASGITransport(app, raise_app_exceptions=False)
    headers = {"authorization": f"Bearer {key}"} if key else {}
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://api", headers=headers) as client,
    ):
        yield client


@pytest.fixture
async def client(dsn):
    async with api(dsn) as client:
        yield client


@pytest.fixture
async def endpoint(conn):
    return await store.create_endpoint(conn, "http://127.0.0.1:9/hook")


async def count(conn, table):
    [number] = await (await conn.execute(f"SELECT count(*) FROM {table}")).fetchone()
    return number


async def run_once(conn, *, permanent):
    [job] = await queue.claim(conn, worker="A", limit=1, lease_seconds=30)
    await queue.fail(conn, job.id, job.fence, error="boom", delay=0, permanent=permanent)
    return job.id


# --- Authorisation ---------------------------------------------------------


@pytest.mark.parametrize("key", [None, "", "wrong", KEY + "x", KEY[:-1], "schlüssel"])
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/v1/endpoints"),
        ("POST", "/v1/events"),
        ("GET", "/v1/events/evt_1"),
        ("GET", "/v1/jobs?state=dead"),
        ("POST", "/v1/jobs/1/replay"),
        ("POST", "/v1/jobs/1/cancel"),
    ],
)
async def test_every_v1_route_needs_the_right_key(dsn, method, path, key):
    async with api(dsn, key=None) as client:
        headers = {} if key is None else {"authorization": f"Bearer {key}".encode()}
        answer = await client.request(method, path, headers=headers, content=EVENT)
    assert answer.status_code == 401


# --- Endpoints -------------------------------------------------------------


async def test_registering_an_endpoint_returns_its_secret_once(client, conn):
    answer = await client.post("/v1/endpoints", json={"url": "http://127.0.0.1:9/hook"})

    assert answer.status_code == 201
    created = answer.json()
    assert created["url"] == "http://127.0.0.1:9/hook"
    assert created["secret"].startswith("whsec_")
    event = (await client.post("/v1/events", content=EVENT)).json()
    details = await client.get(f"/v1/events/{event['id']}")
    assert details.json()["deliveries"][0]["endpoint_id"] == created["id"]
    assert created["secret"] not in details.text


UNSAFE = ["http://example.com/", "https://127.0.0.1/", "https://localhost/", "nonsense"]


@pytest.mark.parametrize("url", UNSAFE)
async def test_a_safe_url_cannot_be_changed_to_an_unsafe_one(dsn, conn, url):
    endpoint = await store.create_endpoint(conn, "https://example.com/hook")
    async with api(dsn, allow_insecure=False) as client:
        answer = await client.patch(f"/v1/endpoints/{endpoint.id}", json={"url": url})

    assert answer.status_code == 422
    assert (await store.get_endpoint(conn, endpoint.id, None)).url == "https://example.com/hook"


@pytest.mark.parametrize("url", UNSAFE)
async def test_unsafe_urls_cannot_be_registered(dsn, conn, url):
    async with api(dsn, allow_insecure=False) as client:
        answer = await client.post("/v1/endpoints", json={"url": url})

    assert answer.status_code == 422
    assert isinstance(answer.json()["detail"], str)
    assert await count(conn, "endpoints") == 0


@pytest.mark.parametrize(
    ("body", "status"),
    [(b"", 422), (b"{}", 422), (b'{"url":5}', 422), (b'{"url":"' + b"a" * 300_000 + b'"}', 413)],
    ids=["empty", "no url", "not text", "too large"],
)
async def test_bad_endpoint_bodies_are_refused(client, body, status):
    assert (await client.post("/v1/endpoints", content=body)).status_code == status


async def test_body_is_not_read_without_the_right_key(dsn):
    read = []

    async def endless():
        for _ in range(1000):
            read.append(1)
            yield b"x" * 1000

    for path in ("/v1/endpoints", "/v1/events"):
        async with api(dsn, key="wrong") as client:
            assert (await client.post(path, content=endless())).status_code == 401
    assert read == []


# --- T15: idempotency ------------------------------------------------------


async def test_t15_same_key_and_body_gives_the_original_response(client, conn, endpoint):
    headers = {"idempotency-key": "order-42"}
    first = await client.post("/v1/events", content=EVENT, headers=headers)
    second = await client.post("/v1/events", content=EVENT, headers=headers)

    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert (await count(conn, "events"), await count(conn, "jobs")) == (1, 1)


async def test_t15_same_key_with_a_different_body_is_a_conflict(client, conn, endpoint):
    headers = {"idempotency-key": "order-42"}
    await client.post("/v1/events", content=EVENT, headers=headers)
    # Same meaning, different bytes: the bytes are what gets signed and delivered.
    answer = await client.post("/v1/events", content=EVENT + b" ", headers=headers)

    assert answer.status_code == 409
    assert (await count(conn, "events"), await count(conn, "jobs")) == (1, 1)


async def test_t15_20_simultaneous_identical_requests_create_one_event(client, conn, endpoint):
    answers = await asyncio.gather(
        *(
            client.post("/v1/events", content=EVENT, headers={"idempotency-key": "order-42"})
            for _ in range(20)
        )
    )

    assert {a.status_code for a in answers} == {202}
    assert len({a.text for a in answers}) == 1
    assert (await count(conn, "events"), await count(conn, "jobs")) == (1, 1)


async def test_without_a_key_every_request_is_a_new_event(client, conn):
    for _ in range(2):
        await client.post("/v1/events", content=EVENT)
    assert await count(conn, "events") == 2


# --- T18: all or nothing ---------------------------------------------------


@contextlib.asynccontextmanager
async def database_refuses(conn, when, timing):
    """Makes PostgreSQL itself fail for some jobs, immediately or only at the commit."""
    await conn.execute(
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS"
        " $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$"
    )
    await conn.execute(
        f"CREATE CONSTRAINT TRIGGER refuse AFTER INSERT ON jobs {timing}"
        f" FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION refuse()"
    )
    try:
        yield
    finally:
        await conn.execute("DROP FUNCTION refuse CASCADE")


@pytest.mark.parametrize("timing", ["", "DEFERRABLE INITIALLY DEFERRED"])
async def test_t18_event_and_jobs_are_saved_together_or_not_at_all(client, conn, timing):
    first = await store.create_endpoint(conn, "http://127.0.0.1:9/1")
    second = await store.create_endpoint(conn, "http://127.0.0.1:9/2")

    # The event and the first job are fine, the second job is not.
    async with database_refuses(conn, f"NEW.dedupe_key LIKE '%:{second.id}'", timing):
        answer = await client.post("/v1/events", content=EVENT)
        assert answer.status_code == 500  # in particular not 2xx when the commit fails
    assert (await count(conn, "events"), await count(conn, "jobs")) == (0, 0)

    event = (await client.post("/v1/events", content=EVENT)).json()
    rows = await (await conn.execute("SELECT dedupe_key FROM jobs ORDER BY id")).fetchall()
    assert rows == [(f"{event['id']}:{first.id}",), (f"{event['id']}:{second.id}",)]


# --- Events ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "status"),
    [
        (b"", 422),
        (b"not json", 422),
        (b"[]", 422),
        (b'{"data":1}', 422),
        (b'{"type":""}', 422),
        (b'{"type":5}', 422),
        (b'{"type":"a\\u0000b"}', 422),
        (b'{"type":"' + b"a" * 129 + b'"}', 422),
        (b'{"type":"a","n":NaN}', 422),
        (b'{"type":"\xff"}', 422),
        ('{"type":"a"}'.encode("utf-16"), 422),
        (b"[" * 100_000, 422),
        (b'{"type":"a","x":"' + b"a" * 262_144 + b'"}', 413),
    ],
    ids=lambda v: repr(v)[:30],
)
async def test_bodies_that_are_refused(client, conn, body, status):
    answer = await client.post("/v1/events", content=body)
    assert answer.status_code == status
    assert await count(conn, "events") == 0


@pytest.mark.parametrize("key", ["", "k" * 256])
async def test_idempotency_keys_that_are_refused(client, key):
    answer = await client.post("/v1/events", content=EVENT, headers={"idempotency-key": key})
    assert answer.status_code == 422


async def test_event_details_show_deliveries_and_every_attempt(client, conn, endpoint):
    event = (await client.post("/v1/events", content=EVENT)).json()
    await run_once(conn, permanent=False)
    job_id = await run_once(conn, permanent=True)

    answer = await client.get(f"/v1/events/{event['id']}")

    assert answer.status_code == 200
    body = answer.json()
    assert (body["id"], body["type"]) == (event["id"], "order.paid")
    assert body["payload"] == {"type": "order.paid", "data": {"order": 42}}
    [delivery] = body["deliveries"]
    assert (delivery["job_id"], delivery["state"], delivery["attempt"]) == (job_id, "dead", 2)
    assert (delivery["endpoint_id"], delivery["url"]) == (endpoint.id, endpoint.url)
    assert [(a["outcome"], a["error"]) for a in delivery["attempts"]] == [("failed", "boom")] * 2


@pytest.mark.parametrize("event_id", ["evt_unknown", "evt_%00", "nonsense"])
async def test_unknown_events_are_not_found(client, event_id):
    assert (await client.get(f"/v1/events/{event_id}")).status_code == 404


# --- Jobs ------------------------------------------------------------------


async def test_dead_jobs_are_listed_page_by_page_newest_first(client, conn):
    dead = []
    for _ in range(5):
        await queue.enqueue(conn, "k")
        dead.append(await run_once(conn, permanent=True))
    await queue.enqueue(conn, "k")  # waiting, so not in the list

    seen, cursor = [], None
    for expected_size in (2, 2, 1):
        params = {"state": "dead", "limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await client.get("/v1/jobs", params=params)).json()
        assert len(page["jobs"]) == expected_size
        seen += [job["id"] for job in page["jobs"]]
        cursor = page["next_cursor"]

    assert cursor is None
    assert seen == dead[::-1]
    assert page["jobs"][0]["last_error"] == "boom"


async def test_last_page_that_is_exactly_full_has_no_next_page(client, conn):
    for _ in range(2):
        await queue.enqueue(conn, "k")
    page = (await client.get("/v1/jobs", params={"state": "ready", "limit": 2})).json()
    assert (len(page["jobs"]), page["next_cursor"]) == (2, None)


@pytest.mark.parametrize(
    "query", ["state=nonsense", "state=dead&limit=0", "state=dead&limit=101", "state=dead&cursor=x"]
)
async def test_bad_list_parameters_are_refused(client, query):
    assert (await client.get(f"/v1/jobs?{query}")).status_code == 422


async def test_only_dead_jobs_can_be_replayed(client, conn):
    waiting = await queue.enqueue(conn, "k")
    assert (await client.post(f"/v1/jobs/{waiting}/replay")).status_code == 409
    await run_once(conn, permanent=True)

    answer = await client.post(f"/v1/jobs/{waiting}/replay")

    assert (answer.status_code, answer.json()) == (200, {"id": waiting, "state": "ready"})
    assert (await client.post(f"/v1/jobs/{waiting}/replay")).status_code == 409


async def test_only_waiting_jobs_can_be_cancelled(client, conn):
    waiting = await queue.enqueue(conn, "k")
    answer = await client.post(f"/v1/jobs/{waiting}/cancel")

    assert (answer.status_code, answer.json()) == (200, {"id": waiting, "state": "cancelled"})
    assert (await client.post(f"/v1/jobs/{waiting}/cancel")).status_code == 409


@pytest.mark.parametrize("action", ["replay", "cancel"])
async def test_unknown_jobs_are_not_found(client, action):
    assert (await client.post(f"/v1/jobs/12345/{action}")).status_code == 404
    assert (await client.post(f"/v1/jobs/{2**70}/{action}")).status_code == 422


# --- Database down ---------------------------------------------------------


async def test_health_needs_no_key_and_tells_whether_the_database_answers(dsn):
    async with api(dsn, key=None) as client:
        assert (await client.get("/healthz")).status_code == 200
    nobody = "postgresql://relayq@127.0.0.1:9/relayq"
    async with api(nobody, db_timeout=0.5) as client:
        assert (await client.get("/healthz")).status_code == 503
        assert (await client.post("/v1/events", content=EVENT)).status_code == 503
