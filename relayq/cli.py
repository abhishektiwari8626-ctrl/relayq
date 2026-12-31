"""Command line entry point: `relayq migrate`, `relayq worker`, `relayq api` and `relayq all`."""

import argparse
import asyncio
import contextlib
import logging
import os
from collections.abc import AsyncIterator
from importlib import resources

import psycopg
import uvicorn
from prometheus_client import start_http_server

from relayq.api.app import create_app
from relayq.db import make_pool
from relayq.queue.worker import Settings, Worker, serve, stop_on_signals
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
    api.add_argument("--port", type=int, default=8000)
    both = commands.add_parser(
        "all", help="all three in one process, for a host that gives you only one"
    )
    # argparse checks this text like one from the command line.
    both.add_argument("--port", type=int, default=os.environ.get("PORT", "8000"), help="or PORT")
    for command in (api, both):
        command.add_argument("--host", default="127.0.0.1")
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
    if args.command in ("worker", "all"):
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        if port := os.environ.get("METRICS_PORT"):
            if not port.isdecimal():
                parser.error("METRICS_PORT must be a port number")
            start_http_server(int(port), os.environ.get("METRICS_HOST", "127.0.0.1"))
        days = os.environ.get("RETENTION_DAYS", "30")
        if not (days.isascii() and days.isdigit()) or int(days) > 36_500:
            parser.error("RETENTION_DAYS must be a number of days, or 0 to keep everything")
        settings = Settings.from_env(os.environ)
    if args.command in ("api", "all"):
        key = os.environ.get("API_KEY", "")
        if len(key) < 16:
            parser.error("set API_KEY to a random secret of at least 16 characters")
    options = {"allow_insecure": insecure, "public_dashboard": switches["PUBLIC_DASHBOARD"]}
    if args.command == "worker":
        task = run_worker(dsn, settings, allow_insecure=insecure, retention_days=int(days))
    elif args.command == "api":
        app = create_app(dsn, key, **options)
        task = uvicorn.Server(uvicorn.Config(app, host=args.host, port=args.port)).serve()
    else:
        migrate(dsn)
        task = run_all(
            dsn,
            key,
            settings,
            host=args.host,
            port=args.port,
            retention_days=int(days),
            options=options,
        )
    # psycopg's async mode does not support Windows' default event loop.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(task)


async def run_worker(
    dsn: str, settings: Settings, *, allow_insecure: bool, retention_days: int
) -> None:
    async with webhook_worker(
        dsn, settings, allow_insecure=allow_insecure, retention_days=retention_days
    ) as worker:
        await serve(worker)


async def run_all(
    dsn: str,
    key: str,
    settings: Settings,
    *,
    host: str,
    port: int,
    retention_days: int,
    options: dict[str, bool],
) -> None:
    """The API and a worker together. If one of them ends, so does the other."""
    # There may be nothing in front of us that hides the metrics.
    app = create_app(dsn, key, **options, public_metrics=False)
    # Hosts wait 30 seconds before they kill us, and the worker wants 20 of them.
    config = uvicorn.Config(app, host=host, port=port, timeout_graceful_shutdown=5)
    server = uvicorn.Server(config)
    async with webhook_worker(
        dsn,
        settings,
        allow_insecure=options.get("allow_insecure", False),
        retention_days=retention_days,
    ) as worker:
        # uvicorn stops first and then raises the signal again. Without our own handler,
        # that would end the process in the middle of a delivery.
        stop_on_signals(worker)
        working = asyncio.create_task(worker.run())
        working.add_done_callback(lambda _: setattr(server, "should_exit", True))
        try:
            await server.serve()
        finally:
            worker.stop()
            await working


@contextlib.asynccontextmanager
async def webhook_worker(
    dsn: str, settings: Settings, *, allow_insecure: bool, retention_days: int
) -> AsyncIterator[Worker]:
    async with make_pool(dsn, max_size=5) as pool, http_client() as client:
        deliver = Deliverer(pool, client, allow_insecure=allow_insecure)
        housekeeping = asyncio.create_task(keep_house(pool, retention_days=retention_days))
        try:
            yield Worker(dsn, {KIND: deliver}, settings)
        finally:
            housekeeping.cancel()
            await asyncio.wait([housekeeping])


if __name__ == "__main__":
    main()
