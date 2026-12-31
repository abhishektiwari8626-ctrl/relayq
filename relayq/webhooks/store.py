"""Endpoints and events in the database."""

import hashlib
import secrets
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import class_row, dict_row

from relayq.queue import queue
from relayq.sql import load_queries
from relayq.webhooks.signing import new_secret

KIND = "webhook"  # the kind of the jobs that deliver an event to one endpoint

_SQL = load_queries(__package__)


@dataclass(frozen=True, slots=True)
class Endpoint:
    id: int
    url: str
    secret: str
    enabled: bool
    created_at: datetime


@dataclass(frozen=True, slots=True)
class Event:
    id: str
    type: str
    created_at: datetime


class IdempotencyConflict(Exception):
    """The idempotency key was already used with a different body."""


async def create_endpoint(conn: AsyncConnection, url: str) -> Endpoint:
    async with conn.cursor(row_factory=class_row(Endpoint)) as cur:
        await cur.execute(_SQL["create_endpoint"], {"url": url, "secret": new_secret()})
        return await cur.fetchone()


async def disable_endpoint(conn: AsyncConnection, endpoint_id: int, reason: str) -> None:
    await conn.execute(_SQL["disable_endpoint"], {"id": endpoint_id, "reason": reason})


async def create_event(
    conn: AsyncConnection,
    *,
    type: str,
    payload: bytes,
    idempotency_key: str | None = None,
    max_attempts: int = 8,
    only: int | None = None,
) -> Event:
    """Store an event together with one delivery job per enabled endpoint.

    With `only`, just that endpoint gets it, if it is enabled.

    Once this returns, everything is committed. If it raises, nothing was stored,
    unless the connection broke during the commit: then nobody can tell, and trying
    again with the same idempotency key is the way to find out.

    With a key that was used before, the first event is returned and nothing is added.
    """
    digest = hashlib.sha256(payload).digest()
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            _SQL["insert_event"],
            {
                "id": f"evt_{secrets.token_hex(16)}",
                "type": type,
                "payload": payload,
                "key": idempotency_key,
                "hash": digest,
            },
        )
        row = await cur.fetchone()
        if row is None:
            # If the other request is still running, the insert waited for its commit.
            await cur.execute(_SQL["event_by_idempotency_key"], {"key": idempotency_key})
            row = await cur.fetchone()
            if row.pop("request_hash") != digest:
                raise IdempotencyConflict
            return Event(**row)

        event = Event(**row)
        await cur.execute(_SQL["enabled_endpoints"])
        for endpoint in await cur.fetchall():
            if only not in (None, endpoint["id"]):
                continue
            await queue.enqueue(
                conn,
                KIND,
                {"event_id": event.id, "endpoint_id": endpoint["id"]},
                max_attempts=max_attempts,
                dedupe_key=f"{event.id}:{endpoint['id']}",
            )
    return event


async def get_delivery(
    conn: AsyncConnection, event_id: str, endpoint_id: int
) -> dict[str, Any] | None:
    """What is needed to send an event: payload_bytes, url, secret and enabled."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SQL["delivery"], {"event_id": event_id, "endpoint_id": endpoint_id})
        return await cur.fetchone()
