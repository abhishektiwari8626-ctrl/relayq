"""T13, T14, T16 and T17: what happens to a delivery, seen from both ends."""

import asyncio
import contextlib
import ssl
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
import trustme
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from standardwebhooks import Webhook
from support import HttpServer, answer, eventually

from relayq.queue.backoff import backoff
from relayq.queue.worker import Settings, Worker
from relayq.webhooks import store
from relayq.webhooks.deliver import KIND, Deliverer, http_client

BODY = '{ "type":"order.paid",  "note":"é", "total": 1.50 }'.encode()  # odd spacing on purpose


class Webhooks:
    """Creates events and runs a real worker that delivers them."""

    def __init__(self, dsn, conn):
        self.dsn, self.conn = dsn, conn

    async def create(self, url):
        endpoint = await store.create_endpoint(self.conn, url)
        event = await store.create_event(self.conn, type="order.paid", payload=BODY)
        return endpoint, event

    @contextlib.asynccontextmanager
    async def worker(self, *, retry_delay=backoff, client=None, **options):
        options = {"allow_insecure": True} | options
        async with (
            AsyncConnectionPool(self.dsn, kwargs={"autocommit": True}, open=False) as pool,
            client or http_client() as client,
        ):
            worker = Worker(
                self.dsn,
                {KIND: Deliverer(pool, client, **options)},
                Settings(shutdown_grace=0),
                retry_delay=retry_delay,
            )
            task = asyncio.create_task(worker.run())
            try:
                yield
            finally:
                worker.stop()
                await asyncio.wait_for(task, 20)

    async def after_attempt(self, number):
        """The job as soon as this many attempts have an outcome."""

        async def check():
            async with self.conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "SELECT j.*, extract(epoch FROM j.run_at - a.finished_at)::float AS wait"
                    " FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.fence = %s"
                    " WHERE a.outcome IS NOT NULL",
                    [number],
                )
                return await cur.fetchone()

        return await eventually(check)

    async def endpoint(self, endpoint_id):
        async with self.conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM endpoints WHERE id = %s", [endpoint_id])
            return await cur.fetchone()


@pytest.fixture
def webhooks(dsn, conn):
    return Webhooks(dsn, conn)


# --- T13: the result table in SPEC.md 7.3 ----------------------------------

FIRST_BACKOFF = (2.4, 5.1)


def in_two_minutes():
    return format_datetime(datetime.now(UTC) + timedelta(seconds=120), usegmt=True)


@pytest.mark.parametrize(
    ("reply", "error", "wait"),
    [
        (lambda: answer(500, body=b"oops"), "HTTP 500: oops", FIRST_BACKOFF),
        (lambda: answer(404), "HTTP 404", FIRST_BACKOFF),
        (lambda: answer(429), "HTTP 429", FIRST_BACKOFF),
        (lambda: answer(429, "retry-after: 120"), "HTTP 429", (119, 121)),
        (lambda: answer(503, "retry-after: 120"), "HTTP 503", (119, 121)),
        (lambda: answer(503, f"retry-after: {in_two_minutes()}"), "HTTP 503", (116, 121)),
        (lambda: answer(429, "retry-after: 1"), "HTTP 429", FIRST_BACKOFF),  # backoff is larger
        (lambda: answer(429, "retry-after: 999999"), "HTTP 429", (3599, 3601)),  # capped
        (lambda: answer(429, "retry-after: soon"), "HTTP 429", FIRST_BACKOFF),
        (lambda: answer(429, "retry-after: -5"), "HTTP 429", FIRST_BACKOFF),
        (lambda: answer(500, "retry-after: 120"), "HTTP 500", FIRST_BACKOFF),  # only 429 and 503
        (lambda: None, "no answer within 0.5 s", FIRST_BACKOFF),
        (lambda: b"this is not HTTP\r\n\r\n", "RemoteProtocolError: ", FIRST_BACKOFF),
    ],
)
async def test_t13_failed_delivery_is_retried(webhooks, reply, error, wait):
    async with HttpServer(reply()) as server:
        endpoint, _ = await webhooks.create(server.url)
        async with webhooks.worker(timeout=0.5):
            job = await webhooks.after_attempt(1)

    assert job["state"] == "ready"
    assert job["last_error"].startswith(error)
    assert wait[0] < job["wait"] < wait[1]
    assert (await webhooks.endpoint(endpoint.id))["enabled"]


@pytest.mark.parametrize("status", [200, 202, 204, 299])
async def test_t13_any_2xx_is_a_success(webhooks, status):
    async with HttpServer(answer(status)) as server:
        await webhooks.create(server.url)
        async with webhooks.worker():
            assert (await webhooks.after_attempt(1))["state"] == "succeeded"


async def test_t13_connection_error_is_retried(webhooks):
    async with HttpServer(None) as server:
        pass  # closed again: nobody listens on this port now
    await webhooks.create(server.url)
    async with webhooks.worker():
        job = await webhooks.after_attempt(1)

    assert job["state"] == "ready"
    assert job["last_error"].startswith("ConnectError")


async def test_t13_410_disables_the_endpoint_for_good(webhooks):
    async with HttpServer(answer(410)) as server:
        endpoint, _ = await webhooks.create(server.url)
        async with webhooks.worker():
            job = await webhooks.after_attempt(1)

    assert (job["state"], job["attempt"]) == ("dead", 1)
    row = await webhooks.endpoint(endpoint.id)
    assert (row["enabled"], row["disabled_reason"]) == (False, "the receiver answered 410 Gone")
    # Later events do not even create a job for it.
    await store.create_event(webhooks.conn, type="t", payload=BODY)
    [count] = await (await webhooks.conn.execute("SELECT count(*) FROM jobs")).fetchone()
    assert count == 1


async def test_t13_nothing_is_sent_to_a_disabled_endpoint(webhooks):
    async with HttpServer(answer(200)) as server:
        endpoint, _ = await webhooks.create(server.url)
        await store.disable_endpoint(webhooks.conn, endpoint.id, "test")
        async with webhooks.worker():
            job = await webhooks.after_attempt(1)
        assert server.requests == []

    assert (job["state"], job["last_error"]) == ("dead", "endpoint disabled")


# --- T14: what is sent -----------------------------------------------------


async def test_t14_retries_keep_the_id_and_renew_timestamp_and_signature(webhooks):
    async with HttpServer(answer(500), answer(200)) as server:
        endpoint, event = await webhooks.create(server.url)
        async with webhooks.worker(retry_delay=lambda attempt: 1.1):
            assert (await webhooks.after_attempt(2))["state"] == "succeeded"
        first, second = server.requests

    assert first.headers["webhook-id"] == second.headers["webhook-id"] == event.id
    assert int(first.headers["webhook-timestamp"]) < int(second.headers["webhook-timestamp"])
    assert abs(int(second.headers["webhook-timestamp"]) - time.time()) < 10
    for request in (first, second):
        assert request.line == "POST /hook HTTP/1.1"
        assert request.body == BODY  # byte for byte
        assert request.headers["content-type"] == "application/json"
        Webhook(endpoint.secret).verify(request.body, request.headers)


async def test_endless_answer_does_not_hold_the_worker(webhooks):
    flood = b"HTTP/1.1 500 X\r\ncontent-length: 99999999999\r\n\r\n" + b"x" * 10_000_000
    async with HttpServer(flood) as server:
        await webhooks.create(server.url)
        async with webhooks.worker(timeout=10):
            begin = time.monotonic()
            job = await webhooks.after_attempt(1)
    assert time.monotonic() - begin < 5
    assert job["last_error"].startswith("HTTP 500: xxx")
    assert len(job["last_error"]) < 300


# --- T17: redirects --------------------------------------------------------


async def test_t17_redirects_are_not_followed(webhooks):
    async with HttpServer(answer(200)) as secret_server:
        async with HttpServer(answer(302, f"location: {secret_server.url}")) as server:
            await webhooks.create(server.url)
            async with webhooks.worker():
                job = await webhooks.after_attempt(1)
            assert len(server.requests) == 1
        assert secret_server.connections == 0

    assert (job["state"], job["last_error"]) == ("ready", "HTTP 302")


# --- T16: the target is checked again on every attempt ---------------------


async def test_t16_name_that_turns_private_after_registration_is_not_contacted(webhooks):
    async def resolve(host, port):
        return ["127.0.0.1"]

    async with HttpServer(answer(200)) as server:
        await webhooks.create("https://example.com/hook")
        async with webhooks.worker(allow_insecure=False, resolve=resolve):
            job = await webhooks.after_attempt(1)
        assert server.connections == 0

    assert job["state"] == "ready"
    assert job["last_error"] == "UnsafeTarget: example.com has an address that is not public"


async def test_the_checked_address_is_used_and_the_name_is_not_looked_up_again(webhooks):
    lookups = []

    async def resolve(host, port):
        lookups.append((host, port))
        return ["127.0.0.1"]

    async with HttpServer(answer(200)) as server:
        # Real DNS does not know this name, so any other lookup would fail.
        await webhooks.create(f"http://shop.invalid:{server.port}/hook")
        async with webhooks.worker(resolve=resolve):
            assert (await webhooks.after_attempt(1))["state"] == "succeeded"
        assert server.requests[0].headers["host"] == f"shop.invalid:{server.port}"
    assert lookups == [("shop.invalid", server.port)]


async def test_next_address_is_tried_when_one_cannot_be_reached(webhooks):
    async def resolve(host, port):
        return ["127.0.0.2", "127.0.0.1"]  # nobody listens on the first one

    async with HttpServer(answer(200)) as server:
        await webhooks.create(f"http://shop.invalid:{server.port}/hook")
        async with webhooks.worker(resolve=resolve):
            assert (await webhooks.after_attempt(1))["state"] == "succeeded"


async def test_certificate_must_belong_to_the_original_hostname(webhooks):
    ca = trustme.CA()
    server_side, client_side = (
        ssl.create_default_context(ssl.Purpose.CLIENT_AUTH),
        (ssl.create_default_context()),
    )
    ca.issue_cert("right.example").configure_cert(server_side)
    ca.configure_trust(client_side)
    names = []
    server_side.sni_callback = lambda sock, name, context: names.append(name)

    async def resolve(host, port):
        return ["127.0.0.1"]

    async with HttpServer(answer(200), ssl=server_side) as server:
        right = await store.create_endpoint(webhooks.conn, f"https://right.example:{server.port}/")
        await store.create_event(webhooks.conn, type="t", payload=BODY)
        async with webhooks.worker(client=http_client(client_side), resolve=resolve):
            assert (await webhooks.after_attempt(1))["state"] == "succeeded"
            await store.disable_endpoint(webhooks.conn, right.id, "test")
            await webhooks.conn.execute("TRUNCATE jobs, job_attempts")

            # The same server and address, so a reused connection would hide the problem.
            await store.create_endpoint(webhooks.conn, f"https://wrong.example:{server.port}/")
            await store.create_event(webhooks.conn, type="t", payload=BODY)
            job = await webhooks.after_attempt(1)
        assert len(server.requests) == 1

    assert job["state"] == "ready"
    assert "certificate" in job["last_error"].lower()
    assert names == ["right.example", "wrong.example"]


def test_http_client_ignores_proxy_settings(monkeypatch):
    # A proxy would do its own DNS lookup, after our check.
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    transport = http_client()._transport_for_url(httpx.URL("https://example.com/"))
    assert type(transport._pool).__name__ == "AsyncConnectionPool"
