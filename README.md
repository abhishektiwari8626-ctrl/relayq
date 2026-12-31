# relayq

A webhook delivery service on PostgreSQL that does not lose work when its workers crash.

**[See it live: relayq.onrender.com](https://relayq.onrender.com)**. Crash a worker on the front
page, in a simulation. The first visit can take a minute, because free hosting falls asleep.

![Three workers deliver webhooks. One is killed, its leases run out, and another worker finishes its jobs.](docs/killed-worker.gif)

*A real recording, made by `python -m chaos.record`. The first worker is killed, its leases
run out, and the others finish its jobs.*

Your application sends one event. relayq stores it, signs it, and delivers it to every
address that wants it, for hours if it has to. It needs PostgreSQL and nothing else: no
Redis, no Kafka, no queue library.

One relayq can serve many customers. Each has receivers, events and a key of their own and
sees nothing of the others. They choose which events a receiver gets, pause it, and replay
what it missed, in the dashboard or with the [API](docs/usage.md#api).

The live site runs on [free hosting](docs/free-hosting.md). For one that never sleeps, there is a
[setup for AWS](deploy/README.md) with two workers, for about $25 a month.

## Does it really not lose anything?

A test tries to prove the opposite. Six workers deliver signed webhooks for three customers
to slow receivers that refuse 5% of requests. Meanwhile, workers are killed (`SIGKILL`),
others are frozen until they have lost their jobs and then woken up (`SIGSTOP`), receivers
are paused, and PostgreSQL itself is crashed twice. Then the database, the receivers' lists
and the workers' own logs have to agree.

| Three runs together | |
|---|---|
| Events sent | 18,000 |
| Workers killed | 154 |
| Workers frozen for longer than their lease | 30 |
| ...that woke up holding jobs they had lost | 20 |
| Database crashes | 6 |
| Attempts cut off in the middle | 3,728 |
| **Events lost** | **0** |
| **Events that reached somebody else's receiver** | **0** |
| **Results accepted from a worker that had lost the job** | **0** |
| Webhooks received more than once | 2,360 |

The last line is the price, and it is on purpose: see the promises below. A test that cannot
fail proves nothing, so the protections were also removed, one after the other. [The full
results, including what this test does not notice](docs/chaos.md).

## How it works

```mermaid
flowchart TB
    app[Your application] -- "one event" --> api[API]
    api -- "event + jobs" --> db[(PostgreSQL)]
    db -- "lease + fence" --> w[Workers]
    w -- "result" --> db
    db --> dash[Dashboard]
    w -- "signed webhook" --> r[Receivers]
```

1. **The event and its jobs are saved in one transaction,** before the API answers. There is
   no moment in which one exists without the other.
2. **A worker claims a job for 30 seconds** and keeps renewing that lease. If it dies, the
   lease runs out and any other worker takes the job. River waits an hour by default before
   it treats a job as stuck, and Graphile Worker four hours. This takes seconds, for one
   small write per heartbeat.
3. **Every claim raises the job's fence number.** A worker that was frozen wakes up and
   believes that the job is still its own. Its result carries the old number, so the
   database refuses it.

The queue is about 130 lines of SQL in [one file](relayq/queue/queries.sql).

## Try it

Needs [uv](https://docs.astral.sh/uv/) and Docker.

```
git clone https://github.com/abhishektiwari8626-ctrl/relayq
cd relayq
docker compose up -d --wait
uv run python -m chaos.demo
```

This plays three customers and prints the address of the dashboard, a key to sign in with,
and the command that kills each worker. Press "Send a test" to follow one event until it
arrives, then kill a worker and watch the others finish its jobs.

[Using it](docs/usage.md) explains the API, what receivers get, the settings and the metrics.
[examples/](examples) has a receiver to copy and a guide for sending notifications to Discord.

## What it promises

| | |
|---|---|
| P1 | If the API answered 2xx, the event is stored and will end as `succeeded`, `dead` or `cancelled`. It never disappears. |
| P2 | Delivery is **at least once**. A receiver may get the same webhook twice, always with the same `webhook-id`, so it can ignore the repeat. |
| P3 | At any moment, at most one worker holds a valid lease on a job. |
| P4 | A worker that lost its lease can never change the job's state. |
| P5 | A job that always fails, or always kills its worker, ends as `dead` after 8 attempts. It never loops forever. |
| P6 | A normal deploy does not use up attempts. |

Why not exactly once? A worker can deliver a webhook and die before it writes that down.
Nobody can tell this apart from dying just before the delivery, so the only safe choice is to
send it again.

The promises assume that PostgreSQL's disk survives and that `synchronous_commit` stays on,
which is the default.

## How one forgotten transaction slows everything down

![With one transaction left open, claiming a job takes longer every second and dead rows pile up. With a timeout, both recover after ten seconds.](docs/slowdown.svg)

PostgreSQL does not overwrite a row when it changes. It writes a new version, and `VACUUM`
removes the old one later. It may only do that when no open transaction could still want to
see it. So if someone opens a transaction anywhere in the database and forgets it, the old
versions of every job stay, and each claim has to step over more of them. Nothing fails. The
queue only gets slower, until it cannot keep up.

| 800 jobs per second for one minute, 4 consumers | Median claim, first 10 s | Median claim, last 10 s | Most dead rows | Jobs waiting at the end |
|---|---|---|---|---|
| Healthy | 0.7 ms | 0.5 ms | 6,450 | 3 |
| One transaction left open | 1.4 ms | 13.4 ms | 57,993 | 18,944 |
| Left open, 10 s timeout | 1.0 ms | 0.8 ms | 13,207 | 2 |
| Left open on a replica | 0.6 ms | 0.6 ms | 6,455 | 1 |
| On a replica with feedback | 1.7 ms | 11.6 ms | 61,704 | 16,983 |

Sharing the workers fairly between receivers has a price here. Before that, a claim took 0.3 ms
instead of 0.5 when all was well, and 5.9 ms instead of 13.4 with the forgotten transaction.
What it buys: with one receiver that never answers, 95% of the deliveries to a healthy one
still arrived within 0.54 seconds. Without it, that was 12.6 seconds. (Two workers on one
laptop, three events per second, one run each.)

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

## Known limits

- Nobody uses it for real yet.
- Several receivers that were quick and all begin to hang at the same moment can still fill a
  worker, for up to 15 seconds.
- If one job kills the worker process, the other jobs in that process lose their leases too,
  and each of them uses up one attempt.
- Signing secrets are stored in plain form, because every delivery needs them. Whoever can
  read the database can forge webhooks.
- A customer has one key. There are no user accounts, roles or limits on how much a customer
  may send.
- The dashboard and `/metrics` count all jobs each time, which gets slow with millions of
  them. Events are deleted after 30 days, or sooner if you set `RETENTION_DAYS`.

## Credits

No code was copied, but these projects taught this one a lot:
[LeaseQ](https://github.com/anirudh763/leaseq) (chaos testing a queue),
[queueforge](https://github.com/0xrutabaga/queueforge) (the same core idea, very well
explained), [PgQueuer](https://github.com/janbjorge/pgqueuer) and
[River](https://github.com/riverqueue/river) (how mature queues rescue stuck jobs), and
[Svix](https://github.com/svix/svix-webhooks) (webhook delivery at scale). The slowdown is
described by [Brandur Leach](https://brandur.org/postgres-queues) and
[PlanetScale](https://planetscale.com/blog/keeping-a-postgres-queue-healthy).

The dashboard uses the typeface Archivo, under the
[SIL Open Font License](relayq/api/static/archivo-LICENSE.txt).
