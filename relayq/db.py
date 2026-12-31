"""The connection pool of the API and of the webhook handler."""

from psycopg_pool import AsyncConnectionPool


def make_pool(dsn: str, *, max_size: int, timeout: float = 5) -> AsyncConnectionPool:
    """A closed pool of autocommit connections. Open it with `async with`.

    Opening does not wait for the database, so a process can start before it.
    """
    return AsyncConnectionPool(
        dsn,
        min_size=1,
        max_size=max_size,
        timeout=timeout,
        kwargs={"autocommit": True, "connect_timeout": 5},
        # Replaces connections that died in a PostgreSQL restart before they are used.
        check=AsyncConnectionPool.check_connection,
        open=False,
    )
