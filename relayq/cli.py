"""Command line entry point: `relayq migrate`, `relayq worker` and `relayq api`."""

import argparse
import asyncio
import logging
import os
from importlib import resources

import psycopg
import uvicorn
from prometheus_client import start_http_server

from relayq.api.app import create_app
from relayq.db import make_pool
from relayq.queue.worker import Settings, Worker, serve
from relayq.webhooks.deliver import KIND, Deliverer, http_client
from relayq.webhooks.housekeeping import keep_house

# Applied in this order, each exactly once. A file that has been deployed is
# never edited again; a schema change is a new file at the end of this list.
MIGRATIONS = [
    ("queue-001", resources.files("relayq.queue") / "schema.sql"),
    ("webhooks-001", resources.files("relayq.webhooks") / "schema.sql"),
    ("api-001", resources.files("relayq.api") / "schema.sql"),
    ("queue-002", resources.files("relayq.queue") / "002_lanes.sql"),
    ("webhooks-002", resources.files("relayq.webhooks") / "002_customers.sql"),
]

# Any fixed number works, as long as every copy of this program uses the same one.
MIGRATE_LOCK = 7_265_001


def migrate(dsn: str) -> list[str]:
    """Bring the database up to date and return the names of what was applied.

    Everything happens in one transaction: a failure half way changes nothing.
    """
    applied = []
    with psycopg.connect(dsn) as conn:
        # Two deploys at the same moment: the second waits, then finds nothing to do.
        conn.execute("SELECT pg_advisory_xact_lock(%s)", [MIGRATE_LOCK])
        if conn.execute("SELECT to_regclass('relayq_migrations')").fetchone() == (None,):
            conn.execute(
                "CREATE TABLE relayq_migrations ("
                " name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
            )
        done = {name for (name,) in conn.execute("SELECT name FROM relayq_migrations")}
        for name, file in MIGRATIONS:
            if name not in done:
                conn.execute(file.read_text(encoding="utf-8"))
                conn.execute("INSERT INTO relayq_migrations (name) VALUES (%s)", [name])
                applied.append(name)
    return applied


def main() -> None:
    parser = argparse.ArgumentParser(prog="relayq")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="create or update the database tables")
    commands.add_parser("worker", help="deliver webhooks until stopped")
    api = commands.add_parser("api", help="serve the HTTP API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("set DATABASE_URL, for example postgresql://relayq@127.0.0.1:54329/relayq")
    switches = {}
    for name in ("ALLOW_INSECURE_TARGETS", "PUBLIC_DASHBOARD"):
        value = os.environ.get(name, "false")
        if value not in ("true", "false"):
            parser.error(f"{name} must be true or false")
        switches[name] = value == "true"
    insecure = switches["ALLOW_INSECURE_TARGETS"]

    if args.command == "migrate":
        applied = migrate(dsn)
        print(f"applied: {', '.join(applied)}" if applied else "already up to date")
        return
    if args.command == "worker":
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        if port := os.environ.get("METRICS_PORT"):
            if not port.isdecimal():
                parser.error("METRICS_PORT must be a port number")
            start_http_server(int(port), os.environ.get("METRICS_HOST", "127.0.0.1"))
        days = os.environ.get("RETENTION_DAYS", "30")
        if not (days.isascii() and days.isdigit()) or int(days) > 36_500:
            parser.error("RETENTION_DAYS must be a number of days, or 0 to keep everything")
        task = run_worker(
            dsn, Settings.from_env(os.environ), allow_insecure=insecure, retention_days=int(days)
        )
    else:
        key = os.environ.get("API_KEY", "")
        if len(key) < 16:
            parser.error("set API_KEY to a random secret of at least 16 characters")
        app = create_app(
            dsn, key, allow_insecure=insecure, public_dashboard=switches["PUBLIC_DASHBOARD"]
        )
        task = uvicorn.Server(uvicorn.Config(app, host=args.host, port=args.port)).serve()
    # psycopg's async mode does not support Windows' default event loop.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(task)


async def run_worker(
    dsn: str, settings: Settings, *, allow_insecure: bool, retention_days: int
) -> None:
    async with make_pool(dsn, max_size=5) as pool, http_client() as client:
        deliver = Deliverer(pool, client, allow_insecure=allow_insecure)
        housekeeping = asyncio.create_task(keep_house(pool, retention_days=retention_days))
        try:
            await serve(Worker(dsn, {KIND: deliver}, settings))
        finally:
            housekeeping.cancel()
            await asyncio.wait([housekeeping])


if __name__ == "__main__":
    main()
