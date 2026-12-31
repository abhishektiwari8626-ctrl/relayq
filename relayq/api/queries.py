"""Runs the statements of queries.sql."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import dict_row

from relayq.sql import load_queries

_SQL = load_queries(__package__)


async def fetch(conn: AsyncConnection, query: str, **params: Any) -> list[dict[str, Any]]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_SQL[query], params)
        return await cur.fetchall()
