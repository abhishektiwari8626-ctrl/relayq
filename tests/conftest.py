"""Fixtures. Every test talks to a real PostgreSQL server; nothing is mocked.

The suite creates its own throwaway database and drops it at the end, so it can
never empty a database that somebody is using.
"""

import asyncio
import os
import uuid

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from support import Process, worker_process

from chaos.postgres import CrashablePostgres
from relayq.cli import migrate

SERVER = os.environ.get("RELAYQ_TEST_SERVER", "postgresql://relayq@127.0.0.1:54329/relayq")


@pytest.fixture(scope="session")
def anyio_backend():
    # psycopg's async mode does not support Windows' default event loop.
    return "asyncio", {"loop_factory": asyncio.SelectorEventLoop}


@pytest.fixture
def empty_database():
    """A brand-new database with no tables. Yields its connection string."""
    yield from _temporary_database()


@pytest.fixture(scope="session")
def migrated_database():
    for dsn in _temporary_database():
        migrate(dsn)
        yield dsn


@pytest.fixture
def dsn(migrated_database):
    """The shared test database, emptied before each test."""
    with psycopg.connect(migrated_database, autocommit=True) as conn:
        conn.execute(
            "TRUNCATE jobs, job_attempts, endpoints, events, paused_lanes RESTART IDENTITY"
        )
        conn.execute("DELETE FROM customers WHERE id <> 'default'")
    return migrated_database


@pytest.fixture
async def conn(dsn):
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture
def start_process():
    """Starts Python processes and makes sure none of them outlives the test."""
    started = []

    def start(*arguments, env):
        started.append(Process(*arguments, env=env))
        return started[-1]

    yield start
    for process in started:
        process.close()


@pytest.fixture
def start_worker(start_process):
    def start(dsn, **settings):
        arguments, env = worker_process(dsn, **settings)
        return start_process(*arguments, env=env)

    return start


@pytest.fixture
def crashable_postgres():
    server = CrashablePostgres()
    try:
        migrate(server.dsn)
        yield server
    finally:
        server.close()


def _temporary_database():
    name = f"relayq_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(SERVER, autocommit=True, connect_timeout=5) as server:
        server.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            yield make_conninfo(SERVER, dbname=name)
        finally:
            server.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
