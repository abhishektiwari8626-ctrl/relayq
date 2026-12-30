"""The job queue: one thin function per statement in queries.sql.

Every function takes an open connection, so the caller decides the transaction:

- Worker calls (claim, heartbeat, complete, fail, release, reap) use a connection
  with autocommit=True. Each one is then a complete transaction on its own.
- enqueue can also run inside the caller's transaction, so that the job and the
  caller's own data are saved together or not at all.

A worker proves it still owns a job by passing the `fence` it got from claim().
A falsy result means "this job is no longer yours": stop working on it, and do
not retry the write.
"""

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from importlib import resources
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import class_row
from psycopg.types.json import Jsonb


def _load_queries() -> dict[str, str]:
    text = (resources.files(__package__) / "queries.sql").read_text(encoding="utf-8")
    # Splits into ["", name, sql, name, sql, ...].
    parts = re.split(r"^-- name: (\w+)\n", text, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


_SQL = _load_queries()


@dataclass(frozen=True, slots=True)
class Job:
    """A job this worker has claimed."""

    id: int
    kind: str
    payload: Any
    attempt: int
    max_attempts: int
    fence: int


async def enqueue(
    conn: AsyncConnection,
    kind: str,
    payload: Any = None,
    *,
    run_at: datetime | None = None,
    max_attempts: int = 8,
    dedupe_key: str | None = None,
) -> int | None:
    """Add a job and return its id, or None if `dedupe_key` was already used."""
    cur = await conn.execute(
        _SQL["enqueue"],
        {
            "kind": kind,
            "payload": Jsonb({} if payload is None else payload),
            "run_at": run_at,
            "max_attempts": max_attempts,
            "dedupe_key": dedupe_key,
        },
    )
    row = await cur.fetchone()
    return row[0] if row else None


async def claim(
    conn: AsyncConnection, *, worker: str, limit: int, lease_seconds: float
) -> list[Job]:
    """Take up to `limit` due jobs. Their leases start running immediately."""
    async with conn.cursor(row_factory=class_row(Job)) as cur:
        await cur.execute(_SQL["claim"], {"worker": worker, "limit": limit, "lease": lease_seconds})
        return await cur.fetchall()


async def heartbeat(
    conn: AsyncConnection, held: Sequence[tuple[int, int]], *, lease_seconds: float
) -> set[int]:
    """Renew the leases of `held`, given as (job id, fence) pairs.

    Returns the ids that were renewed. Any id missing from it has been lost.
    """
    cur = await conn.execute(
        _SQL["heartbeat"],
        {
            "ids": [job_id for job_id, _ in held],
            "fences": [fence for _, fence in held],
            "lease": lease_seconds,
        },
    )
    return {job_id for (job_id,) in await cur.fetchall()}


async def complete(conn: AsyncConnection, job_id: int, fence: int) -> bool:
    """Mark a job as succeeded. False if the lease was lost."""
    cur = await conn.execute(_SQL["complete"], {"id": job_id, "fence": fence})
    return await cur.fetchone() is not None


async def fail(
    conn: AsyncConnection,
    job_id: int,
    fence: int,
    *,
    error: str,
    delay: float,
    permanent: bool = False,
) -> str | None:
    """Record a failed attempt and return the job's new state.

    That is "ready" (it will run again after `delay` seconds) or "dead" (attempts
    used up, or `permanent`). None if the lease was lost.
    """
    cur = await conn.execute(
        _SQL["fail"],
        {
            "id": job_id,
            "fence": fence,
            "error": error,
            "delay": delay,
            "permanent": permanent,
        },
    )
    row = await cur.fetchone()
    return row[0] if row else None


async def release(conn: AsyncConnection, job_id: int, fence: int) -> bool:
    """Hand a job back unfinished without using up an attempt. False if the lease was lost."""
    cur = await conn.execute(_SQL["release"], {"id": job_id, "fence": fence})
    return await cur.fetchone() is not None


async def reap(conn: AsyncConnection) -> list[tuple[int, str]]:
    """Take back up to 100 jobs whose lease has expired, as (job id, new state) pairs."""
    cur = await conn.execute(_SQL["reap"])
    return await cur.fetchall()


async def replay(conn: AsyncConnection, job_id: int) -> bool:
    """Give a dead job a fresh set of attempts. False if the job is not dead."""
    cur = await conn.execute(_SQL["replay"], {"id": job_id})
    return await cur.fetchone() is not None


async def cancel(conn: AsyncConnection, job_id: int) -> bool:
    """Cancel a job that has not started. False if it is running or finished."""
    cur = await conn.execute(_SQL["cancel"], {"id": job_id})
    return await cur.fetchone() is not None
