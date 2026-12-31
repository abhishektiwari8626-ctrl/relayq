# relayq

A webhook delivery service on PostgreSQL that does not lose work when workers crash.
The full plan is in [SPEC.md](SPEC.md).

**Status: Phase 4 of 8.** The queue, the worker, the API and signed webhook delivery
exist, and a chaos test tries to break them. The dashboard and `/metrics` come next.
It has not been deployed anywhere yet.

## Try it

Needs [uv](https://docs.astral.sh/uv/) and Docker. Set these variables first:

| Variable | Value for a local try |
|---|---|
| `DATABASE_URL` | `postgresql://relayq@127.0.0.1:54329/relayq` |
| `API_KEY` | A random secret of at least 16 characters |
| `ALLOW_INSECURE_TARGETS` | `true`, only if you want to deliver to a server on your own machine |

```
docker compose up -d --wait
uv run relayq migrate
uv run relayq api        # http://127.0.0.1:8000, and in a second terminal:
uv run relayq worker
```

## API

Every `/v1` route needs the header `Authorization: Bearer <API_KEY>`.

| Route | What it does |
|---|---|
| `POST /v1/endpoints` | Registers `{"url": "https://..."}`. The only answer that shows the signing secret. |
| `POST /v1/events` | Accepts a JSON object with a `"type"`, up to 256 KB, and delivers those exact bytes to every enabled endpoint. |
| `GET /v1/events/{id}` | The event, its deliveries and every attempt |
| `GET /v1/jobs?state=dead` | Jobs in one state, newest first. Pass `next_cursor` back as `cursor`. |
| `POST /v1/jobs/{id}/replay` | Tries a `dead` job again |
| `POST /v1/jobs/{id}/cancel` | Cancels a waiting job |
| `GET /healthz` | 200 only if the database answers. Needs no key. |

A `202` for an event means that it and its deliveries are committed. If you get no answer,
or a 5xx, send the same request again with the same `Idempotency-Key` header: you get the
original event back, not a second one. The same key with a different body is a `409`.

## What a receiver gets

Webhooks follow [Standard Webhooks](https://www.standardwebhooks.com/), so its libraries
can verify them. **The same webhook can arrive more than once**, always with the same
`webhook-id`. Remember the ids you have handled and ignore repeats.

| Your answer | What happens |
|---|---|
| 2xx within 15 seconds | Done |
| 410 | The endpoint is disabled and gets nothing more |
| 429 or 503 with `Retry-After` | Tried again after that time, at most 1 hour, but never sooner than the normal delay |
| Anything else, including redirects | Tried again with growing random delays, 8 attempts in total |

Users choose the URLs, so each attempt looks the host up again, refuses it if any of its
addresses is not public, and connects to exactly the address that was checked. Only
`https` on port 443 is allowed, and the certificate must belong to the host name.

## Chaos test

```
uv run python -m chaos.run --jobs 6000 --seed 1
```

Six worker processes deliver real, signed webhooks to a slow receiver that refuses 5% of
requests. Meanwhile workers are killed (`SIGKILL`) and frozen past their lease
(`SIGSTOP`), and PostgreSQL is crashed twice. Afterwards the script compares the database,
the receiver's list and the workers' own logs. Any broken promise fails the run.

| | Seed 1 | Seed 2 | Seed 3 | Total |
|---|---|---|---|---|
| Events sent | 6,000 | 6,000 | 6,000 | 18,000 |
| Workers killed at random | 40 | 40 | 40 | 120 |
| Workers killed by their own job | 15 | 15 | 15 | 45 |
| Workers frozen longer than their lease | 10 | 10 | 10 | 30 |
| ...that woke up holding lost jobs | 8 | 7 | 8 | 23 |
| Database crashes | 2 | 2 | 2 | 6 |
| Attempts cut off in the middle | 1,524 | 1,348 | 1,357 | 4,229 |
| **Events lost** (delivery not `succeeded`) | 0 | 0 | 0 | 0 |
| Events the receiver never got | 0 | 0 | 0 | 0 |
| Events stored twice because a request was repeated | 0 | 0 | 0 | 0 |
| Jobs with more than one accepted completion | 0 | 0 | 0 | 0 |
| Jobs `succeeded` without an accepted completion | 0 | 0 | 0 | 0 |
| Completions accepted without holding the lease | 0 | 0 | 0 | 0 |
| Attempts left without an outcome | 0 | 0 | 0 | 0 |
| Harmful jobs that ended `dead` (of 23) | 23 | 23 | 23 | 69 |
| Webhooks received more than once | 1,080 | 897 | 1,052 | 3,029 |

Measured on Linux (Docker Desktop, Python 3.12, PostgreSQL 16), three runs at the same
time. The seed fixes the plan of faults but not the exact timing, so your numbers will
differ.

**Repeated webhooks are expected.** Delivery is at least once. When a worker dies, the
receiver often still finishes the request, but nobody recorded it, so it is sent again
with the same `webhook-id`. This test makes that common on purpose: a worker dies about
three times per second.

The run also has to be able to fail, so the protections were removed on purpose. If the
database accepts results without checking who holds the lease, and workers ignore their
own deadlines, all of seeds 1 to 6 fail. Claiming without `FOR UPDATE SKIP LOCKED` fails
too. `synchronous_commit = off` failed in 2 of 3 runs: it is only noticed if a crash
comes within milliseconds of a commit.

On Windows, workers are frozen by suspending the process, because there is no `SIGSTOP`.

## Run the tests

```
docker compose up -d --wait
uv run pytest
```

The tests use a real PostgreSQL 16. They create their own temporary database and
drop it afterwards. Two of them crash PostgreSQL on purpose. Those start their own
container for it and never touch the one from docker-compose.yml.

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
- Signing secrets are stored in plain form, because every delivery needs them. Whoever can
  read the database can forge webhooks.
- There is one API key for everything, and no route yet to list, enable or disable
  endpoints.
- Events and finished jobs are never deleted.
