"""Runs the statements of queries.sql."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import dict_row

from relayq.queue import queue
from relayq.sql import load_queries

_SQL = load_queries(__package__)


async def fetch(conn: AsyncConnection, query: str, **params: Any) -> list[dict[str, Any]]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SQL[query], params)
        return await cur.fetchall()


def without_workers(row: dict[str, Any]) -> dict[str, Any]:
    """The row as a customer may see it. The names of our servers are none of their business."""
    row = {name: value for name, value in row.items() if name != "worker"}
    for field in ("error", "last_error"):
        if field in row:
            row[field] = queue.without_worker(row[field])
    return row
