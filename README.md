# relayq

A webhook delivery service on PostgreSQL that does not lose work when workers crash.
The full plan is in [SPEC.md](SPEC.md).

![Three workers deliver webhooks. One is killed, its leases run out, and another worker finishes its jobs.](docs/killed-worker.gif)

*A real recording, made by `uv run python -m chaos.record`: the first worker is killed, its
leases run out, and another worker finishes its two jobs.*

**Status: Phase 7 of 8.** Everything needed to run it on AWS is in [deploy/](deploy/README.md),
but it has not been deployed yet.

## See it work

Needs [uv](https://docs.astral.sh/uv/) and Docker.

```
docker compose up -d --wait
uv run python -m chaos.demo
```

This starts the API, three workers and a receiver that is slow and sometimes refuses. It
prints the address of the dashboard, a key to sign in with, and the command that kills each
worker. It uses a database of its own, `relayq_demo`, which it replaces on every start.

## Run it yourself

Set these variables first:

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
| `GET /metrics` | Numbers for Prometheus. Needs no key, so do not expose it to the internet. |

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

## Dashboard

`/` shows what every worker is doing. A white bar is a running job, and the thin line after
"now" is the time the worker has left to renew its lease. Click a bar to see the event, its
payload and every attempt. Deliveries that gave up have a Replay button.

Sign in with the `API_KEY`. The browser gets a signed cookie that lasts 12 hours, not the
key. With `PUBLIC_DASHBOARD=true` anyone may look without signing in, but sees only host
names and status codes: no full URLs, payloads or answers, and no buttons.

It is server-rendered HTML and one file of plain JavaScript, with nothing to build. All
viewers together cost one look at the database per second.

## Metrics

The API reports what the database knows:

| Metric | Meaning |
|---|---|
| `oldest_ready_age_seconds` | How long the oldest due job has waited. **Alert on this one:** it rises if workers are down, slow or too few. |
| `jobs_total{state}` | Jobs by state |
| `attempts_total{outcome}` | Finished attempts |
| `dead_tuples{table}` | Old row versions that VACUUM has not removed |
| `oldest_transaction_age_seconds` | How long the oldest open transaction has kept VACUUM from cleaning up |

Each worker reports what only it can measure, if you set `METRICS_PORT`:
`claim_duration_seconds`, `delivery_duration_seconds`, `reaped_total` and
`stale_writes_rejected_total`. The last one counts results that were refused because the
job already belonged to another worker.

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

## How one forgotten transaction slows everything down

![With one transaction left open, claiming a job takes longer every second and dead rows pile up. With a timeout, both recover after ten seconds.](docs/slowdown.svg)

PostgreSQL does not overwrite a row when it changes. It writes a new version, and `VACUUM`
removes the old one later. It may only do that when no open transaction could still want to
see it. So if someone opens a transaction anywhere in the database and forgets it, the old
versions of every job stay, and each claim has to step over more of them. Nothing fails. The
queue only gets slower, until it cannot keep up.

| 800 jobs per second for one minute, 4 consumers | Median claim, first 10 s | Median claim, last 10 s | Most dead rows | Jobs waiting at the end |
|---|---|---|---|---|
| Healthy | 0.3 ms | 0.3 ms | 6,430 | 1 |
| One transaction left open | 0.8 ms | 5.9 ms | 90,549 | 2,686 |
| Left open, 10 s timeout | 0.5 ms | 0.3 ms | 13,622 | 1 |
| Left open on a replica | 0.3 ms | 0.3 ms | 6,434 | 4 |
| On a replica with feedback | 0.8 ms | 6.0 ms | 89,760 | 2,828 |

What protects this queue:

- **`idle_in_transaction_session_timeout`** ends a transaction that does nothing for 60
  seconds, both in `docker-compose.yml` and on AWS. It does not stop a long query that is
  still running.
- **`oldest_transaction_age_seconds`** in `/metrics` shows such a query as well.
- **Long reports belong on a replica,** with `hot_standby_feedback` off. Switched on, the
  replica asks the main server to keep the old rows, and the problem is back.

Measured with `uv run python -m experiments.bloat` on Linux (Docker Desktop, PostgreSQL 16),
one run each. Two settings differ from a real server: `synchronous_commit` is off, because
waiting for a laptop's disk hid the effect, and autovacuum looks every 5 seconds instead of
every minute, because the run is short. [All the numbers](experiments/bloat.csv).

## Run the tests

```
docker compose up -d --wait
uv run playwright install chromium --only-shell
uv run pytest
```

One test kills a worker and reads the dashboard in a real browser. Without the second
command it is skipped.

The tests use a real PostgreSQL 16. They create their own temporary database and
drop it afterwards. Two of them crash PostgreSQL on purpose. Those start their own
container for it and never touch the one from docker-compose.yml.

## Deploy it

[deploy/README.md](deploy/README.md) describes one small server and a private database on AWS,
for about $25 a month. To see a deploy without an AWS account:

```
uv run python deploy/rehearse.py
```

It starts the production setup on your machine and deploys again while events keep coming
in. The old workers finish their jobs, so every event is delivered, and delivered once.

## Worker settings

| Variable | Default | Meaning |
|---|---|---|
| `LEASE_SECONDS` | 30 | How long a silent worker keeps its jobs. It renews them every quarter of this. |
| `CONCURRENCY` | 20 | Jobs running at once in one process |
| `SHUTDOWN_GRACE` | 20 | Seconds that running jobs get to finish after SIGTERM |
| `METRICS_PORT` | off | Serves this worker's metrics on this port |
| `METRICS_HOST` | 127.0.0.1 | The address for it |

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
- Events and finished jobs are never deleted, and the dashboard and `/metrics` count all of
  them each time. That gets slow with millions of jobs.

The dashboard uses the typeface Archivo, under the
[SIL Open Font License](relayq/api/static/archivo-LICENSE.txt).
