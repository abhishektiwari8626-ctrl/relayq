# relayq

A job queue on PostgreSQL that does not lose work when workers crash. It will
become a webhook delivery service; the full plan is in [SPEC.md](SPEC.md).

**Status: Phase 3 of 8.** The queue core and the worker exist, and a chaos test
tries to break them. There is no API or webhook delivery yet. Until there is, the only job handlers are
the ones in the tests and the chaos test, so there is no `relayq worker` command either.

## Chaos test

```
uv run python -m chaos.run --jobs 6000 --seed 1
```

Six worker processes deliver jobs to a slow receiver that refuses 5% of requests.
Meanwhile workers are killed (`SIGKILL`) and frozen past their lease (`SIGSTOP`), and
PostgreSQL is crashed twice. Afterwards the script compares the database, the
receiver's list and the workers' own logs. Any broken promise fails the run.

| | Seed 1 | Seed 2 | Seed 3 | Total |
|---|---|---|---|---|
| Normal jobs | 6,000 | 6,000 | 6,000 | 18,000 |
| Workers killed at random | 40 | 40 | 40 | 120 |
| Workers killed by their own job | 15 | 15 | 15 | 45 |
| Workers frozen longer than their lease | 5 | 5 | 5 | 15 |
| Database crashes | 2 | 2 | 2 | 6 |
| Attempts cut off in the middle | 1,636 | 1,437 | 1,433 | 4,506 |
| **Normal jobs lost** (not `succeeded`) | 0 | 0 | 0 | 0 |
| Normal jobs the receiver never got | 0 | 0 | 0 | 0 |
| Jobs with more than one accepted completion | 0 | 0 | 0 | 0 |
| Jobs `succeeded` without an accepted completion | 0 | 0 | 0 | 0 |
| Completions accepted without holding the lease | 0 | 0 | 0 | 0 |
| Attempts left without an outcome | 0 | 0 | 0 | 0 |
| Harmful jobs that ended `dead` (of 23) | 23 | 23 | 23 | 69 |
| Webhooks received more than once | 1,091 | 1,057 | 1,018 | 3,166 |

Measured on Linux (Docker Desktop, Python 3.12, PostgreSQL 16), three runs at the same
time. The seed fixes the plan of faults but not the exact timing, so your numbers will
differ.

**Repeated webhooks are expected.** Delivery is at least once. When a worker dies, the
receiver often still finishes the request, but nobody recorded it, so it is sent again
with the same `webhook-id`. This test makes that common on purpose: a worker dies about
three times per second.

The run also has to be able to fail. If the database accepts results without checking
who holds the lease, and workers ignore their own deadlines, the run fails with seeds 1,
2 and 3. It fails as well if workers claim jobs without `FOR UPDATE SKIP LOCKED`, or if
PostgreSQL runs with `synchronous_commit = off`.

On Windows, workers are frozen by suspending the process, because there is no `SIGSTOP`.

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
