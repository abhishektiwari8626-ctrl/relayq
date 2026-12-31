"""Command line entry point: `relayq migrate`."""

import argparse
import os
from importlib import resources

import psycopg

# Applied in this order, each exactly once. A file that has been deployed is
# never edited again; a schema change is a new file at the end of this list.
MIGRATIONS = [
    ("queue-001", resources.files("relayq.queue") / "schema.sql"),
    ("webhooks-001", resources.files("relayq.webhooks") / "schema.sql"),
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
    parser.parse_args()

    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("set DATABASE_URL, for example postgresql://relayq@127.0.0.1:54329/relayq")
    applied = migrate(dsn)
    print(f"applied: {', '.join(applied)}" if applied else "already up to date")


if __name__ == "__main__":
    main()
