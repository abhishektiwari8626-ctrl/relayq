"""The job handler that sends one event to one endpoint."""

import asyncio
import contextlib
import email.utils
import ssl
import time
from dataclasses import dataclass

import httpx
from prometheus_client import Histogram
from psycopg_pool import AsyncConnectionPool

from relayq.queue.queue import Job
from relayq.queue.worker import Failure
from relayq.webhooks import store
from relayq.webhooks.signing import sign
from relayq.webhooks.ssrf import Resolver, find_addresses, host_of, parse_target, resolve_host
from relayq.webhooks.store import KIND

__all__ = ["KIND", "Deliverer", "http_client"]

MAX_RETRY_AFTER = 3600
DELIVERY_SECONDS = Histogram(
    "delivery_duration_seconds",
    "Time from looking up the receiver to the end of its answer, failures included",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15),
)


def http_client(verify: ssl.SSLContext | bool = True) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        verify=verify,
        follow_redirects=False,
        # A proxy from the environment would look up the host itself, after our check.
        trust_env=False,
        # The total time is limited in Deliverer. This only makes sure that one dead
        # address leaves time to try the next one.
        timeout=httpx.Timeout(None, connect=5),
        # Never reuse a connection. They are pooled by IP address, so a webhook for one
        # host could travel over a connection whose certificate was checked for another.
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=0),
    )


@dataclass(frozen=True, slots=True)
class _Answer:
    status: int
    retry_after: float
    text: str


class Deliverer:
    """Use an instance as the worker's handler for jobs of kind KIND."""

    def __init__(
        self,
        pool: AsyncConnectionPool,
        client: httpx.AsyncClient,
        *,
        allow_insecure: bool = False,
        timeout: float = 15,
        resolve: Resolver = resolve_host,
    ) -> None:
        self._pool = pool
        self._client = client
        self._allow_insecure = allow_insecure
        self._timeout = timeout
        self._resolve = resolve

    async def __call__(self, job: Job) -> None:
        event_id, endpoint_id = job.payload["event_id"], job.payload["endpoint_id"]
        async with self._pool.connection() as conn:
            delivery = await store.get_delivery(conn, event_id, endpoint_id)
        if delivery is None:
            raise Failure("the event or the endpoint no longer exists", permanent=True)
        if delivery["deleted"]:
            raise Failure("the endpoint was deleted", permanent=True)
        if not delivery["enabled"]:
            raise Failure("endpoint disabled", permanent=True)

        try:
            with DELIVERY_SECONDS.time():
                async with asyncio.timeout(self._timeout):
                    answer = await self._send(
                        event_id, delivery["url"], delivery["secret"], delivery["payload_bytes"]
                    )
        except TimeoutError:
            raise Failure(f"no answer within {self._timeout:g} s") from None

        if 200 <= answer.status < 300:
            return
        if answer.status == 410:
            async with self._pool.connection() as conn:
                await store.disable_endpoint(conn, endpoint_id, "the receiver answered 410 Gone")
            raise Failure("HTTP 410: the endpoint is now disabled", permanent=True)
        raise Failure(
            f"HTTP {answer.status}" + (f": {answer.text}" if answer.text else ""),
            retry_after=answer.retry_after if answer.status in (429, 503) else 0,
        )

    async def _send(self, event_id: str, target: str, secret: str, body: bytes) -> _Answer:
        url = parse_target(target, allow_insecure=self._allow_insecure)
        addresses = await find_addresses(
            url, allow_insecure=self._allow_insecure, resolve=self._resolve
        )
        timestamp = int(time.time())
        headers = {
            "host": url.netloc.decode("ascii"),
            "content-type": "application/json",
            "user-agent": "relayq",
            "webhook-id": event_id,
            "webhook-timestamp": str(timestamp),
            "webhook-signature": sign(secret, event_id, timestamp, body),
        }
        for address in addresses:
            request = self._client.build_request(
                "POST",
                url.copy_with(host=address),  # exactly the address that was checked
                headers=headers,
                content=body,
                # The certificate must still belong to the original name.
                extensions={"sni_hostname": host_of(url)},
            )
            try:
                response = await self._client.send(request, stream=True)
                break
            except (httpx.ConnectError, httpx.ConnectTimeout):
                # Nothing was sent yet, so trying the next address is safe.
                if address == addresses[-1]:
                    raise
        try:
            return _Answer(
                response.status_code,
                _retry_after(response.headers.get("retry-after")),
                "" if response.is_success else await _beginning(response),
            )
        finally:
            await response.aclose()


async def _beginning(response: httpx.Response) -> str:
    """A short piece of the answer for the error message, never more than one chunk."""
    chunk = b""
    # The status already decided the result, so a slow or broken body does not matter.
    with contextlib.suppress(TimeoutError, httpx.TransportError):
        async with asyncio.timeout(1):
            chunk = await anext(response.aiter_raw(), b"")  # at most 64 KB
    return chunk[:200].decode("utf-8", "replace").strip()


def _retry_after(value: str | None) -> float:
    """Seconds from a Retry-After header, which holds a number or a date."""
    if value is None:
        return 0
    if value.isascii() and value.isdigit():
        seconds = float(value[:10])
    else:
        try:
            seconds = email.utils.parsedate_to_datetime(value).timestamp() - time.time()
        except (ValueError, OverflowError):
            return 0
    return min(max(seconds, 0), MAX_RETRY_AFTER)
