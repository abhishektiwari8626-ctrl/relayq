"""Customers, endpoints and events in the database.

Everything belongs to one customer. Functions that take `customer` find nothing that
belongs to somebody else. Only None, for whoever runs relayq, means everybody.
"""

import hashlib
import re
import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from psycopg import AsyncConnection
from psycopg.rows import class_row, dict_row

from relayq.queue import queue
from relayq.sql import load_queries
from relayq.webhooks.signing import new_secret

KIND = "webhook"  # the kind of the jobs that deliver an event to one endpoint
DEFAULT = "default"  # the customer when nobody names one
KEY_PREFIX = "rk_"
CUSTOMER_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}", re.ASCII)
MAX_ID = 2**63 - 1

_SQL = load_queries(__package__)


@dataclass(frozen=True, slots=True)
class Endpoint:
    id: int
    customer: str
    url: str
    event_types: list[str] | None  # None: all of them
    status: Literal["active", "paused", "disabled"]
    disabled_reason: str | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class NewEndpoint(Endpoint):
    secret: str


@dataclass(frozen=True, slots=True)
class Event:
    id: str
    customer: str
    type: str
    created_at: datetime
    deliveries: int  # to how many endpoints it goes


class IdempotencyConflict(Exception):
    """The idempotency key was already used with a different body."""


class NoSuchCustomer(Exception):
    """There is no customer with this id, or not any more."""


# --- Customers ---------------------------------------------------------------


def _new_key() -> tuple[str, bytes]:
    key = KEY_PREFIX + secrets.token_urlsafe(32)
    return key, hash_key(key)


def hash_key(key: str) -> bytes:
    """What is stored. The key is long and random, so a slow password hash adds nothing."""
    return hashlib.sha256(key.encode()).digest()


async def create_customer(conn: AsyncConnection, id: str, name: str) -> str | None:
    """Returns the customer's API key, which cannot be read again. None if the id is taken."""
    key, key_hash = _new_key()
    cur = await conn.execute(
        _SQL["create_customer"], {"id": id, "name": name, "key_hash": key_hash}
    )
    return key if await cur.fetchone() else None


async def change_customer_key(conn: AsyncConnection, id: str) -> str | None:
    """A new key. The old one stops working at once. None if there is no such customer."""
    key, key_hash = _new_key()
    cur = await conn.execute(_SQL["change_customer_key"], {"id": id, "key_hash": key_hash})
    return key if await cur.fetchone() else None


async def delete_customer(conn: AsyncConnection, id: str) -> bool:
    """Take away the key, delete the endpoints and cancel what is still waiting."""
    async with conn.transaction():
        cur = await conn.execute(_SQL["delete_customer"], {"id": id})
        if await cur.fetchone() is None:
            return False
        while endpoints := await list_endpoints(conn, id):
            for endpoint in endpoints:
                await delete_endpoint(conn, endpoint.id, id)
    return True


async def list_customers(conn: AsyncConnection) -> list[dict[str, Any]]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SQL["customers"])
        return await cur.fetchall()


async def customer_exists(conn: AsyncConnection, id: str) -> bool:
    cur = await conn.execute(_SQL["customer_exists"], {"id": id})
    return await cur.fetchone() is not None


async def customer_by_key(conn: AsyncConnection, key: str) -> str | None:
    if not key.startswith(KEY_PREFIX):
        return None
    cur = await conn.execute(_SQL["customer_by_key"], {"key_hash": hash_key(key)})
    row = await cur.fetchone()
    return row[0] if row else None


async def customer_key_hash(conn: AsyncConnection, id: str) -> bytes | None:
    row = await (await conn.execute(_SQL["customer_key_hash"], {"id": id})).fetchone()
    return row[0] if row else None


# --- Endpoints ---------------------------------------------------------------


async def create_endpoint(
    conn: AsyncConnection,
    url: str,
    *,
    customer: str = DEFAULT,
    event_types: Sequence[str] | None = None,
) -> NewEndpoint:
    secret = new_secret()
    async with conn.transaction():
        cur = await conn.execute(
            _SQL["create_endpoint"],
            {
                "customer": customer,
                "url": url,
                "secret": secret,
                "event_types": None if event_types is None else list(event_types),
            },
        )
        row = await cur.fetchone()
        if row is None:
            raise NoSuchCustomer(customer)
        new = await get_endpoint(conn, row[0], customer)
    fields = {name: getattr(new, name) for name in Endpoint.__slots__}
    return NewEndpoint(**fields, secret=secret)


async def list_endpoints(
    conn: AsyncConnection,
    customer: str | None,
    *,
    id: int | None = None,
    before: int = MAX_ID,
    limit: int = 100,
) -> list[Endpoint]:
    async with conn.cursor(row_factory=class_row(Endpoint)) as cur:
        await cur.execute(
            _SQL["endpoints"], {"customer": customer, "id": id, "before": before, "limit": limit}
        )
        return await cur.fetchall()


async def get_endpoint(conn: AsyncConnection, id: int, customer: str | None) -> Endpoint | None:
    found = await list_endpoints(conn, customer, id=id)
    return found[0] if found else None


async def change_endpoint(
    conn: AsyncConnection, id: int, customer: str | None, **changes: Any
) -> Endpoint | None:
    """Set `url`, `event_types` or `status` ("active" or "paused"). None if not found.

    While an endpoint is paused, new deliveries wait. Nothing is lost or uses up attempts.
    """
    async with conn.transaction():
        if not await _lock(conn, id, customer):
            return None
        if "url" in changes:
            await conn.execute(_SQL["change_url"], {"id": id, "url": changes["url"]})
        if "event_types" in changes:
            types = {"id": id, "event_types": changes["event_types"]}
            await conn.execute(_SQL["change_event_types"], types)
        if "status" in changes:
            await conn.execute(_SQL["enable_endpoint"], {"id": id})
            switch = queue.pause if changes["status"] == "paused" else queue.resume
            await switch(conn, str(id))
        return await get_endpoint(conn, id, customer)


async def disable_endpoint(conn: AsyncConnection, endpoint_id: int, reason: str) -> None:
    await conn.execute(_SQL["disable_endpoint"], {"id": endpoint_id, "reason": reason})


async def delete_endpoint(conn: AsyncConnection, id: int, customer: str | None) -> bool:
    """Send nothing there any more. What was waiting is cancelled."""
    async with conn.transaction():
        if not await _lock(conn, id, customer):
            return False
        await conn.execute(_SQL["delete_endpoint"], {"id": id})
        await queue.cancel_lane(conn, str(id))
        await queue.resume(conn, str(id))  # forgets the pause
    return True


async def replay_endpoint(conn: AsyncConnection, id: int, customer: str | None) -> int | None:
    """Try everything again that gave up. Returns how many, or None if not found."""
    async with conn.transaction():
        if not await _lock(conn, id, customer):
            return None
        return await queue.replay_lane(conn, str(id))


async def _lock(conn: AsyncConnection, id: int, customer: str | None) -> bool:
    cur = await conn.execute(_SQL["lock_endpoint"], {"id": id, "customer": customer})
    return await cur.fetchone() is not None


# --- Events ------------------------------------------------------------------


async def create_event(
    conn: AsyncConnection,
    *,
    type: str,
    payload: bytes,
    customer: str = DEFAULT,
    idempotency_key: str | None = None,
    max_attempts: int = 8,
    only: int | None = None,
) -> Event:
    """Store an event together with one job for each endpoint of the customer that wants it.

    With `only`, just that endpoint gets it, if it is enabled.

    Once this returns, everything is committed. If it raises, nothing was stored,
    unless the connection broke during the commit: then nobody can tell, and trying
    again with the same idempotency key is the way to find out.

    With a key that this customer used before, the first event is returned and nothing
    is added.
    """
    digest = hashlib.sha256(payload).digest()
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            _SQL["insert_event"],
            {
                "id": f"evt_{secrets.token_hex(16)}",
                "customer": customer,
                "type": type,
                "payload": payload,
                "key": idempotency_key,
                "hash": digest,
            },
        )
        row = await cur.fetchone()
        if row is None:
            # If the other request is still running, the insert waited for its commit.
            await cur.execute(
                _SQL["event_by_idempotency_key"], {"customer": customer, "key": idempotency_key}
            )
            row = await cur.fetchone()
            if row.pop("request_hash") != digest:
                raise IdempotencyConflict
            return Event(**row)

        endpoints = await wanting_endpoints(conn, customer, type, only=only)
        for endpoint_id in endpoints:
            await queue.enqueue(
                conn,
                KIND,
                {"event_id": row["id"], "endpoint_id": endpoint_id},
                max_attempts=max_attempts,
                dedupe_key=f"{row['id']}:{endpoint_id}",
                lane=str(endpoint_id),
            )
    return Event(**row, deliveries=len(endpoints))


async def wanting_endpoints(
    conn: AsyncConnection, customer: str, type: str, *, only: int | None = None
) -> list[int]:
    cur = await conn.execute(
        _SQL["wanting_endpoints"], {"customer": customer, "type": type, "only": only}
    )
    return [id for (id,) in await cur.fetchall()]


async def get_delivery(
    conn: AsyncConnection, event_id: str, endpoint_id: int
) -> dict[str, Any] | None:
    """What is needed to send an event. None unless both belong to the same customer."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SQL["delivery"], {"event_id": event_id, "endpoint_id": endpoint_id})
        return await cur.fetchone()
