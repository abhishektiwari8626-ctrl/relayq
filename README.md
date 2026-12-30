# relayq

A job queue on PostgreSQL that does not lose work when workers crash. It will
become a webhook delivery service; the full plan is in [SPEC.md](SPEC.md).

**Status: Phase 2 of 8.** The queue core and the worker exist and are tested.
There is no API or webhook delivery yet. Until there is, the only job handlers are
the ones in the tests, so there is no `relayq worker` command either.

## Run the tests

Needs [uv](https://docs.astral.sh/uv/) and Docker.

```
docker compose up -d --wait
uv run pytest
```

The tests use a real PostgreSQL 16. They create their own temporary database and
drop it afterwards. Two of them crash PostgreSQL on purpose. Those start their own
container for it and never touch the one from docker-compose.yml.

To create the tables in the development database, set `DATABASE_URL` to
`postgresql://relayq@127.0.0.1:54329/relayq` and run `uv run relayq migrate`.

## Worker settings

| Variable | Default | Meaning |
|---|---|---|
| `LEASE_SECONDS` | 30 | How long a silent worker keeps its jobs. It renews them every quarter of this. |
| `CONCURRENCY` | 20 | Jobs running at once in one process |
| `SHUTDOWN_GRACE` | 20 | Seconds that running jobs get to finish after SIGTERM |

Whatever stops the process must wait longer than `SHUTDOWN_GRACE` before it kills
it. `docker stop` waits only 10 seconds unless told otherwise.

## Known limits

- If one job kills the worker process, the other jobs in that process lose their
  leases too, and each of them uses up one attempt.
- A handler that blocks the event loop stops the heartbeat for the whole process.
