"""What a worker does besides delivering: report failures and delete old events.

Every worker runs this, but a lock in the database lets only one work at a time.
"""

import asyncio
import json
import logging
import random
from datetime import UTC, datetime

from psycopg import AsyncConnection, OperationalError
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from relayq.queue import queue
from relayq.sql import load_queries
from relayq.webhooks import store

log = logging.getLogger(__name__)

FAILED = "relayq.deliveries_failed"  # the type of the events that report failures
REPORT_PAUSE = 3600  # seconds between two reports about one endpoint
SETTLE = 5  # seconds a failure must be old, see queries.sql
BATCH = 500  # events deleted in one transaction

_SQL = load_queries(__package__)


async def keep_house(pool: AsyncConnectionPool, *, retention_days: int, every: float = 30) -> None:
    """Runs until it is cancelled. Trouble here must never stop the deliveries."""
    while True:
        try:
            async with pool.connection() as conn:
                await report_failures(conn)
                if retention_days:
                    await delete_old_events(conn, days=retention_days)
        except (OperationalError, PoolTimeout) as e:
            log.warning("housekeeping has to wait: %s", e)
        except Exception:
            log.exception("housekeeping failed")
        await asyncio.sleep(every * random.uniform(0.8, 1.2))


async def _alone(conn: AsyncConnection) -> bool:
    [mine] = await (await conn.execute(_SQL["alone"])).fetchone()
    return mine


async def report_failures(
    conn: AsyncConnection, *, pause: float = REPORT_PAUSE, settle: float = SETTLE
) -> int:
    """Send an event about each endpoint for which deliveries gave up. Returns how many.

    It goes to the customer, and to whoever runs relayq, if an endpoint of theirs asks for
    it by name. The report and the note that it was made are saved together.
    """
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        if not await _alone(conn):
            return 0
        await cur.execute(_SQL["unreported_failures"], {"pause": pause, "settle": settle})
        failures = await cur.fetchall()
        for failure in failures:
            until = failure.pop("until")
            await cur.execute(_SQL["reported"], {"id": failure["id"], "until": until})
            payload = json.dumps(
                {
                    "type": FAILED,
                    "customer": failure["customer"],
                    "endpoint_id": failure["id"],
                    "url": failure["url"],
                    "gave_up": failure["gave_up"],
                    "since": failure["since"].isoformat(),
                    "last_error": queue.without_worker(failure["last_error"]),
                    "latest_events": failure["events"],
                }
            ).encode()
            for customer in {failure["customer"], store.DEFAULT}:
                if await store.wanting_endpoints(conn, customer, FAILED):
                    await store.create_event(conn, type=FAILED, payload=payload, customer=customer)
            log.warning(
                "endpoint %s of %s: %s deliveries gave up",
                failure["id"],
                failure["customer"],
                failure["gave_up"],
            )
    return len(failures)


async def delete_old_events(conn: AsyncConnection, *, days: int, batch: int = BATCH) -> int:
    """Delete events older than `days`, with their deliveries. Returns how many.

    An event stays as long as one of its deliveries is waiting or running.
    """
    deleted, after, after_id = 0, datetime.min.replace(tzinfo=UTC), ""
    while True:
        async with conn.transaction():
            if not await _alone(conn):
                return deleted
            cur = await conn.execute(
                _SQL["old_events"],
                {"days": days, "after": after, "after_id": after_id, "limit": batch},
            )
            rows = await cur.fetchall()
            if not rows:
                return deleted
            ids = {"ids": [id for id, _ in rows]}
            await conn.execute(_SQL["delete_deliveries"], ids)
            deleted += (await conn.execute(_SQL["delete_events"], ids)).rowcount
        after_id, after = rows[-1]
        await asyncio.sleep(0.05)  # leaves the database to the deliveries for a moment
