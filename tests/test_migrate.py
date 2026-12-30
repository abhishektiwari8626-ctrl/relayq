import psycopg

from relayq.cli import migrate


def tables(dsn):
    with psycopg.connect(dsn) as conn:
        rows = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        return {name for (name,) in rows}


def test_migrate_creates_the_queue_tables(empty_database):
    migrate(empty_database)
    assert {"jobs", "job_attempts"} <= tables(empty_database)


def test_migrate_again_keeps_existing_jobs(empty_database):
    # Every deploy runs migrate, so a second run must be harmless.
    migrate(empty_database)
    with psycopg.connect(empty_database) as conn:
        conn.execute("INSERT INTO jobs (kind) VALUES ('keep me')")

    migrate(empty_database)

    with psycopg.connect(empty_database) as conn:
        assert conn.execute("SELECT kind FROM jobs").fetchall() == [("keep me",)]
