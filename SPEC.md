# Build spec: crash-proof job queue with webhook delivery

Working package name: `relayq` (rename it to anything you like, once, before phase 1).

## 0. How to use this file

**Owner:** put this file in an empty Git repo as `SPEC.md`, open your AI coding agent there, and paste:

> Read SPEC.md completely. Build only Phase 1. Follow the "Rules for the agent" exactly. When its "Done when" checks pass, show me the real command output, explain the three most important decisions in simple words, and stop. Do not start Phase 2 until I say so.

Then say "Phase 2", "Phase 3" and so on. Do not ask for everything in one go: you need to understand each part to defend it in an interview (section 13).

**Rules for the agent**

1. Build one phase at a time, in order. Stop after each one.
2. The SQL in section 5 has been run against PostgreSQL 16 under fault injection. Copy it as written. If you think a line is wrong, write a failing test first, then tell the owner.
3. Test against a real PostgreSQL. Never mock the database and never swap in SQLite.
4. Never claim "exactly-once". The exact promises are in section 3.
5. Never invent a benchmark number, test result or screenshot. Every number in the README must come from a command in this repo.
6. If a test fails, fix the cause. Do not weaken the test, add sleeps to hide a race, or skip it.
7. Do not add Redis, Kafka, Celery, an ORM, Kubernetes or a frontend framework.
8. No secrets in Git. Commit in small steps with messages that say why.

## 1. What we are building

A service that delivers webhooks reliably. An app sends it an event ("order 42 was paid"). The service stores the event and delivers it over HTTP to every subscribed URL, retrying for hours if a receiver is down. If workers are killed, frozen or the database crashes, no accepted event is lost.

Two layers, kept separate in the code:

- **The queue** (`relayq/queue/`): a general job queue on PostgreSQL. It knows nothing about webhooks.
- **The webhook app** (`relayq/webhooks/`): the real product that uses the queue.

**Not building:** multi-tenant accounts, billing, workflows/DAGs, cron, job priorities, strict ordering, exactly-once delivery.

## 2. Closest existing repos

Checked on 31 Dec 2026 by reading their documentation and the relevant parts of their source.

| Repo | Why look at it | Licence |
|---|---|---|
| [anirudh763/leaseq](https://github.com/anirudh763/leaseq) | **Closest match in features.** Python + PostgreSQL + FastAPI, leases, dead jobs, dashboard, and a chaos test (`scripts/chaos.py`) that kills and stalls workers. About 270 files, so read selectively. | MIT |
| [0xrutabaga/queueforge](https://github.com/0xrutabaga/queueforge) | **Best one to learn from.** Same core design in 36 files. Read `queue.py`, `worker.py` and `docs/ENGINEERING_DECISIONS.md` fully. | MIT |
| [janbjorge/pgqueuer](https://github.com/janbjorge/pgqueuer) | Mature Python library. See how a real project handles heartbeats. | MIT |
| [riverqueue/river](https://github.com/riverqueue/river) | Mature Go queue. Read `internal/maintenance/job_rescuer.go`. | MPL-2.0 |
| [svix/svix-webhooks](https://github.com/svix/svix-webhooks) | Production webhook service. Compare its default retry schedule in `config.default.toml`. | MIT |

Read them to learn. Do not copy their code. If a snippet is ever copied, keep its licence notice and say so in the README.

**What makes this project different.** Several small repos already implement "SKIP LOCKED queue with leases". This one must stand out by:

1. Being a usable product (webhook delivery), not only a library.
2. Combining killed workers, truly frozen processes (`SIGSTOP`) and database crashes in one randomised run. LeaseQ already tests kills and stalls well, so matching it is the minimum.
3. Reproducing the best-known PostgreSQL queue failure and showing a graph of it (Phase 7).
4. Having at least one real user or real integration (Phase 8).

A useful comparison for the README: by default River only treats a job as stuck after 1 hour, and Graphile Worker after 4 hours. Leases with heartbeats recover in seconds, at the price of one small extra write per heartbeat.

## 3. Exact promises

| # | Promise |
|---|---|
| P1 | If the API returned 2xx for an event, that event is stored and will end as `succeeded`, `dead` or `cancelled`. It never disappears. |
| P2 | Delivery is **at least once**. A receiver may get the same webhook twice, always with the same `webhook-id`, so it can ignore the repeat. |
| P3 | At any moment at most one worker holds a valid lease on a job. |
| P4 | A worker that lost its lease can never change the job's state. |
| P5 | A job that always fails, or always kills its worker, ends as `dead` after `max_attempts`. It never loops forever. |
| P6 | A normal deploy (SIGTERM) does not use up attempts. |

Why not exactly once: a worker can deliver the webhook and die before recording it. Nobody can tell that apart from dying just before the delivery, so the only safe choice is to send again.

These promises assume PostgreSQL's disk survives and `synchronous_commit` stays on (the default).

## 4. Stack and layout

Python 3.12+, PostgreSQL 16+, psycopg 3 (async, plain SQL), FastAPI, httpx, pytest, ruff, Docker Compose, GitHub Actions. Dashboard: server-rendered HTML with a little plain JavaScript.

PostgreSQL alone, because the event and its jobs can then be saved in one transaction: both exist or neither does. With a separate broker, a crash between the two writes loses jobs.

```
relayq/
  queue/      schema.sql  queries.sql  queue.py  worker.py  backoff.py
  webhooks/   schema.sql  deliver.py  signing.py  ssrf.py
  api/        app.py  dashboard.py  templates/
  cli.py      # migrate | worker | api
tests/        # real PostgreSQL
chaos/        run.py  receiver.py
experiments/  bloat.py
docs/         DECISIONS.md
docker-compose.yml  Dockerfile  .github/workflows/ci.yml  README.md
```

## 5. Queue: schema and SQL (tested, copy as written)

```mermaid
stateDiagram-v2
    [*] --> ready: enqueue
    ready --> running: claim
    running --> succeeded: complete
    running --> ready: failed, or lease expired, attempts left
    running --> ready: released on shutdown
    running --> dead: attempts used up, or permanent error
    dead --> ready: manual replay
    ready --> cancelled: cancel
```

### 5.1 `queue/schema.sql`

```sql
CREATE TABLE jobs (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind          text        NOT NULL,
  payload       jsonb       NOT NULL DEFAULT '{}',
  state         text        NOT NULL DEFAULT 'ready'
                CHECK (state IN ('ready','running','succeeded','dead','cancelled')),
  run_at        timestamptz NOT NULL DEFAULT now(),   -- not claimable before this time
  attempt       int         NOT NULL DEFAULT 0,       -- attempts used; reset by a manual replay
  max_attempts  int         NOT NULL DEFAULT 8 CHECK (max_attempts >= 1),
  fence         bigint      NOT NULL DEFAULT 0,       -- +1 on every claim, NEVER reset
  lease_until   timestamptz,
  locked_by     text,
  dedupe_key    text UNIQUE,
  last_error    text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  finished_at   timestamptz,
  CONSTRAINT lease_iff_running CHECK ((state = 'running') = (lease_until IS NOT NULL)),
  CONSTRAINT finished_iff_terminal
    CHECK ((state IN ('succeeded','dead','cancelled')) = (finished_at IS NOT NULL))
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_cost_delay = 0);

CREATE INDEX jobs_ready   ON jobs (run_at, id) WHERE state = 'ready';
-- Deliberately NOT on lease_until: indexing it would make every heartbeat a non-HOT update.
CREATE INDEX jobs_running ON jobs (id)         WHERE state = 'running';

CREATE TABLE job_attempts (
  job_id      bigint      NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  fence       bigint      NOT NULL,
  worker      text        NOT NULL,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  outcome     text CHECK (outcome IN ('succeeded','failed','lease_expired','released')),
  error       text,
  PRIMARY KEY (job_id, fence)
);
```

### 5.2 `queue/queries.sql`

Each statement is one atomic transaction on an autocommit connection. Parameters use psycopg's `%(name)s` style.

```sql
-- name: enqueue
INSERT INTO jobs (kind, payload, run_at, max_attempts, dedupe_key)
VALUES (%(kind)s, %(payload)s, coalesce(%(run_at)s, now()), %(max_attempts)s, %(dedupe_key)s)
ON CONFLICT (dedupe_key) DO NOTHING
RETURNING id;

-- name: claim
WITH picked AS (
  SELECT id FROM jobs
  WHERE state = 'ready' AND run_at <= now()
  ORDER BY run_at, id
  LIMIT %(limit)s
  FOR UPDATE SKIP LOCKED
), claimed AS (
  UPDATE jobs j
  SET state = 'running', attempt = attempt + 1, fence = fence + 1, locked_by = %(worker)s,
      lease_until = clock_timestamp() + make_interval(secs => %(lease)s)
  FROM picked WHERE j.id = picked.id
  RETURNING j.id, j.kind, j.payload, j.attempt, j.max_attempts, j.fence
), history AS (
  INSERT INTO job_attempts (job_id, fence, worker) SELECT id, fence, %(worker)s FROM claimed
)
SELECT * FROM claimed;

-- name: heartbeat
UPDATE jobs j
SET lease_until = clock_timestamp() + make_interval(secs => %(lease)s)
FROM unnest(%(ids)s::bigint[], %(fences)s::bigint[]) AS h(id, fence)
WHERE j.id = h.id AND j.fence = h.fence AND j.state = 'running' AND j.lease_until > clock_timestamp()
RETURNING j.id;

-- name: complete
WITH done AS (
  UPDATE jobs SET state = 'succeeded', finished_at = now(), lease_until = NULL, locked_by = NULL
  WHERE id = %(id)s AND fence = %(fence)s AND state = 'running' AND lease_until > clock_timestamp()
  RETURNING id, fence
)
UPDATE job_attempts a SET finished_at = now(), outcome = 'succeeded'
FROM done WHERE a.job_id = done.id AND a.fence = done.fence
RETURNING a.job_id;

-- name: fail
WITH failed AS (
  UPDATE jobs SET
    state       = CASE WHEN %(permanent)s OR attempt >= max_attempts THEN 'dead' ELSE 'ready' END,
    finished_at = CASE WHEN %(permanent)s OR attempt >= max_attempts THEN now() END,
    run_at      = now() + make_interval(secs => %(delay)s),
    lease_until = NULL, locked_by = NULL, last_error = left(%(error)s, 2000)
  WHERE id = %(id)s AND fence = %(fence)s AND state = 'running' AND lease_until > clock_timestamp()
  RETURNING id, fence, state
), history AS (
  UPDATE job_attempts a SET finished_at = now(), outcome = 'failed', error = left(%(error)s, 2000)
  FROM failed WHERE a.job_id = failed.id AND a.fence = failed.fence
)
SELECT state FROM failed;

-- name: release
WITH released AS (
  UPDATE jobs SET state = 'ready', run_at = now(), attempt = attempt - 1,
    lease_until = NULL, locked_by = NULL
  WHERE id = %(id)s AND fence = %(fence)s AND state = 'running' AND lease_until > clock_timestamp()
  RETURNING id, fence
)
UPDATE job_attempts a SET finished_at = now(), outcome = 'released'
FROM released r WHERE a.job_id = r.id AND a.fence = r.fence
RETURNING a.job_id;

-- name: reap
WITH expired AS (
  SELECT id FROM jobs
  WHERE state = 'running' AND lease_until <= clock_timestamp()
  LIMIT 100
  FOR UPDATE SKIP LOCKED
), reaped AS (
  UPDATE jobs j SET
    state       = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'ready' END,
    finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
    run_at      = now() + make_interval(secs => random() * least(60, power(2, attempt - 1))),
    lease_until = NULL, last_error = 'lease expired on ' || locked_by, locked_by = NULL
  FROM expired WHERE j.id = expired.id
  RETURNING j.id, j.fence, j.state
), history AS (
  UPDATE job_attempts a SET finished_at = now(), outcome = 'lease_expired'
  FROM reaped r WHERE a.job_id = r.id AND a.fence = r.fence
)
SELECT id, state FROM reaped;

-- name: replay
UPDATE jobs SET state = 'ready', attempt = 0, run_at = now(), finished_at = NULL
WHERE id = %(id)s AND state = 'dead'
RETURNING id;

-- name: cancel
UPDATE jobs SET state = 'cancelled', finished_at = now()
WHERE id = %(id)s AND state = 'ready'
RETURNING id;
```

### 5.3 Why it is written this way

- **`fence` and `attempt` are different.** `attempt` counts tries and is reset by a replay. `fence` goes up on every claim and is never reset, so an old worker can always be recognised.
- **Every write by a worker checks `fence` *and* `lease_until`.** Zero rows returned means "this job is no longer yours": stop, do not retry the write.
- **`clock_timestamp()`, not `now()`, for leases.** `now()` is frozen at transaction start. Only the database's clock decides expiry, never the worker's.
- **`jobs_running` does not index `lease_until`.** That lets PostgreSQL update heartbeats in place (a "HOT" update) without touching indexes. Measured: 4,987 of 5,000 heartbeats were HOT.
- **No priorities.** `ORDER BY run_at, id` matches the index exactly, and a stream of urgent jobs cannot starve the rest.
- **`enqueue` returns no row when `dedupe_key` already exists.** Fetch the existing job in a second query.
- **The CHECK constraints** make impossible states, such as a finished job with a lease, fail loudly.

## 6. Worker behaviour

One process, one asyncio loop, up to `CONCURRENCY` jobs at once.

| Setting | Default | Meaning |
|---|---|---|
| `LEASE_SECONDS` | 30 | How long a claim is valid without a heartbeat |
| heartbeat | lease / 4 | One query renews all running jobs |
| reaper | about lease / 2, with jitter | Every worker runs it; `SKIP LOCKED` makes that safe |
| `CONCURRENCY` | 20 | Jobs in flight per process |
| idle poll | 0.2 to 1 s, with jitter | Only when no job was found |
| `SHUTDOWN_GRACE` | 20 s | Time to finish jobs on SIGTERM |

1. **Claim** only as many jobs as there are free slots. Never claim work you cannot start immediately: its lease is already running.
2. **Track a local deadline per job** with `time.monotonic()`. Read the clock *before* sending the claim or heartbeat query, then set `deadline = that + LEASE_SECONDS`. The worker then always gives up slightly before the database does.
3. **Heartbeat.** If a job is missing from the result, cancel its task. If heartbeats fail (database down), cancel every task whose local deadline has passed.
4. **A cancelled task that lost its lease writes nothing.**
5. **Finish** with `complete` or `fail`. On a connection error, retry until the local deadline, then give up; the reaper will handle it.
6. **SIGTERM:** stop claiming, keep heartbeating, wait `SHUTDOWN_GRACE`, then cancel what is left and call `release` for it. Exit code 0.
7. **Survive a database restart** without crashing: catch connection errors in every loop, wait briefly, reconnect.
8. **Handlers must be async.** A blocking call freezes the heartbeat and loses every lease in that process.

Known trade-off to document: if one job kills the process, its neighbours lose their leases too and each uses one attempt.

## 7. Webhook app

### 7.1 Extra tables

- `endpoints(id, url, secret, enabled, created_at, disabled_reason)`
- `events(id text primary key, type, payload_bytes bytea, idempotency_key text unique, request_hash, created_at)` where `id` looks like `evt_<random>`

Creating an event inserts the event **and one job per enabled endpoint in the same transaction**, with `dedupe_key = "<event_id>:<endpoint_id>"`. Return 2xx only after the commit.

### 7.2 API

All `/v1` routes need `Authorization: Bearer <key>`. Compare keys with `hmac.compare_digest`.

| Route | Behaviour |
|---|---|
| `POST /v1/endpoints` | Register a URL. Returns the signing secret once. Validates the URL (7.4). |
| `POST /v1/events` | Optional `Idempotency-Key` header. New: 202. Same key and same body: the original response. Same key, different body: 409. |
| `GET /v1/events/{id}` | Event, its deliveries and every attempt |
| `GET /v1/jobs?state=dead` | List with cursor pagination |
| `POST /v1/jobs/{id}/replay` | Only for `dead` jobs, otherwise 409 |
| `POST /v1/jobs/{id}/cancel` | Only for `ready` jobs, otherwise 409 |
| `GET /healthz` | 200 only if the database answers |
| `GET /metrics` | Prometheus text (section 9) |

### 7.3 Delivery rules (follows the [Standard Webhooks spec](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md))

- Headers: `webhook-id` (the event id, **identical on every retry**), `webhook-timestamp` (Unix seconds, new per attempt), `webhook-signature`.
- Signature: HMAC-SHA256 over `{webhook-id}.{webhook-timestamp}.{raw body}`. Send `v1,<base64>`. The secret is `whsec_` + base64 of 32 random bytes; sign with the decoded bytes.
- Send exactly the bytes that were signed. Never re-serialise the JSON.
- Timeout 15 s. Do not follow redirects. Read at most 64 KB of the response.

| Result | Action |
|---|---|
| 2xx | `complete` |
| 410 | Disable the endpoint, `fail(permanent=true)` |
| Endpoint already disabled | Do not send; `fail(permanent=true)` with error `endpoint disabled` |
| 429 or 503 with `Retry-After` | `fail`, delay = the larger of `Retry-After` (capped at 1 hour) and the backoff |
| Anything else, timeout, connection error | `fail` with backoff |

Backoff for attempt `n`: a random value between half and all of `min(36000, 5 * 4^(n-1))` seconds, `max_attempts = 8`. The randomness stops thousands of retries hitting a recovering server at the same instant.

### 7.4 Security: do not let users aim the server at itself

Users choose the URL, so without checks someone could register `http://169.254.169.254/` and read cloud credentials (an SSRF attack).

- `https` only, on port 443. Allow `http` and private addresses only when `ALLOW_INSECURE_TARGETS=true`, for local tests.
- On **every attempt**: resolve the host, reject if **any** address is not public, then connect to the exact address you checked. Checking at registration only is not enough, because DNS can change later.
- With httpx, connect by IP while setting the `Host` header and the `sni_hostname` extension to the original hostname. Add a test proving that a certificate for the wrong hostname is refused.

Tested address check (rejects loopback, private, link-local, carrier NAT, multicast and IPv4-mapped IPv6):

```python
import ipaddress

def is_public(addr: str) -> bool:
    ip = ipaddress.ip_address(addr)
    ip = getattr(ip, "ipv4_mapped", None) or ip
    return ip.is_global and not ip.is_multicast
```

## 8. Build phases

Each phase ends with passing tests and a commit.

### Phase 1: skeleton and queue core
Docker Compose with PostgreSQL, `migrate`, schema, `queue.py` with one thin function per query, CI running ruff and pytest.
**Done when** tests T1 to T8 pass locally and in CI.

### Phase 2: worker
Section 6 in full, with a test handler that sleeps.
**Done when** T9 to T12 pass.

### Phase 3: chaos test
Section 10. This is the heart of the project; do not rush it.
**Done when** three runs with different seeds pass every invariant, a short run is in CI, and the sabotage check fails as expected.

### Phase 4: webhook delivery and API
Section 7.
**Done when** T13 to T18 pass, and signatures verify with the official `standardwebhooks` Python package.

### Phase 5: dashboard and metrics
Section 9. Show counts by state, the oldest waiting job, recent attempts, and dead jobs with a Replay button.
**Done when** you can kill a worker by hand and watch its job move to another worker on screen. Record this as a GIF for the README.

### Phase 6: deploy
Section 11.
**Done when** a public HTTPS URL delivers a signed webhook to a test receiver.

### Phase 7: the slowdown experiment
Section 12.
**Done when** the README has your own graph and a paragraph explaining it.

### Phase 8: one real use
Use it for something real: a college club site, a friend's app, your own Discord notifications. Report honest numbers, however small.
**Done when** the README says who uses it and how many deliveries it has made.

**Optional later:** `LISTEN/NOTIFY` for faster pickup, a per-endpoint concurrency limit so one slow receiver cannot fill every slot, deleting old finished jobs.

## 9. Metrics

`jobs_total{state}`, `oldest_ready_age_seconds`, `attempts_total{outcome}`, `claim_duration_seconds`, `delivery_duration_seconds`, `reaped_total`, `stale_writes_rejected_total`, `dead_tuples{table}`.

`oldest_ready_age_seconds` is the one to alert on: it shows trouble even when nothing is throwing errors.

## 10. Tests

| ID | Test |
|---|---|
| T1 | 16 threads claim 3,000 jobs: each is claimed exactly once |
| T2 | An expired lease cannot be renewed |
| T3 | **Zombie:** A claims, the lease expires, the reaper runs, B claims. A's `complete`, `fail` and `release` each change nothing. B's `complete` works |
| T4 | The same `dedupe_key` twice creates one job |
| T5 | Failing `max_attempts` times ends `dead`; a permanent error is `dead` at once |
| T6 | `release` gives the attempt back but `fence` still grows |
| T7 | `replay` resets `attempt` but not `fence` |
| T8 | A rolled-back transaction leaves no job behind |
| T9 | A job longer than the lease finishes once, thanks to heartbeats |
| T10 | SIGTERM with jobs in flight: short ones finish, long ones are released, exit code 0, no attempt lost |
| T11 | A handler calling `os._exit(1)` ends `dead` after `max_attempts` |
| T12 | The worker survives a PostgreSQL restart |
| T13 | Every row of the result table in 7.3 |
| T14 | `webhook-id` is the same across retries; the timestamp changes |
| T15 | Idempotency: same key and body, same key and different body, 20 simultaneous identical requests |
| T16 | Blocked addresses, including `::ffff:169.254.169.254` and a hostname that resolves to a private IP |
| T17 | Redirects are not followed |
| T18 | An event and its jobs are saved together or not at all |

### Chaos test (`python -m chaos.run --jobs 6000 --seed 1`)

Start 6 worker processes and a local receiver that fails 5% of requests at random and records every `webhook-id`. Enqueue 6,000 normal jobs, 20 that always fail, and 3 that kill their worker. Use a 1.5 s lease, and `max_attempts = 25` for normal jobs, because the kills use up attempts too. For 14 seconds, at random:

- `SIGKILL` a worker and start a new one
- `SIGSTOP` a worker for longer than its lease, then `SIGCONT` it (this creates a real zombie)
- twice: crash PostgreSQL with `pg_ctl stop -m immediate`, then start it. With Docker, use `docker kill` and `docker start`

Then wait for the queue to empty and check. Any failure exits non-zero:

| Invariant | Must be |
|---|---|
| Normal jobs not `succeeded` | 0 |
| Normal jobs the receiver never got | 0 |
| Jobs with more than one accepted completion | 0 |
| Jobs `succeeded` without an accepted completion | 0 |
| Attempts left without an outcome | 0 |
| Always-failing and worker-killing jobs that are `dead` | all 23 |
| Webhooks received more than once | **report it; more than 0 is normal** (P2) |

**Reference result** from the prototype behind this spec, 4 seeds, 24,000 normal jobs, 160 kills, 20 freezes, 8 database crashes: every invariant held, and 176 webhooks arrived more than once. Your numbers will differ. Publish yours, not these.

**What the prototype did not cover:** signing, the connect-by-IP step, the API, the dashboard and AWS. Those parts of this spec are design, not tested code, so test them carefully.

**Sabotage check.** Remove `AND fence = %(fence)s` and the lease check from `complete`. T3 must now fail. If it still passes, the test is broken. Put the code back.

## 11. Deployment on AWS

One small EC2 instance running Docker Compose: API, 2 workers, and Caddy for HTTPS. PostgreSQL on a small RDS instance in private subnets, reachable only from the EC2 security group.

- **Before anything else, set an AWS Budget alert.** New accounts get up to $200 in credits that expire after 6 months; older accounts may be billed straight away. Check current prices.
- Require IMDSv2 on the instance, give it a minimal IAM role, and block SSH from the internet (use Session Manager).
- Keep secrets in SSM Parameter Store.
- Describe it all in Terraform, so `terraform destroy` removes every cost.
- GitHub Actions deploys through OIDC, with no stored AWS keys. Deploying sends SIGTERM, which exercises P6.

The agent must ask the owner before creating anything that costs money.

## 12. The slowdown experiment

In PostgreSQL an UPDATE leaves the old row version behind until VACUUM removes it. One forgotten open transaction **anywhere in the database** stops that cleanup, and a queue table slows down. [Brandur Leach](https://brandur.org/postgres-queues) and [PlanetScale](https://planetscale.com/blog/keeping-a-postgres-queue-healthy) describe it happening to real queues.

Reproduce it: enqueue about 800 jobs per second for 60 seconds with 4 consumers. Run it once normally, and once while another connection holds a `REPEATABLE READ` transaction open. Plot claim time and dead rows over time.

Reference result on a small test machine:

| | Median claim, first 10 s | Median claim, last 10 s | Dead rows at the end |
|---|---|---|---|
| Healthy | 0.14 ms | 0.15 ms | 4,717 |
| One transaction left open | 0.52 ms | 4.0 ms | 96,742 |

Then add protection and measure again: `idle_in_transaction_session_timeout`, a metric for the oldest open transaction, and running reports on a replica (without `hot_standby_feedback`, which brings the problem back).

## 13. What the owner must be able to explain

Do not move past a phase until you can answer its questions without looking.

1. What does `FOR UPDATE SKIP LOCKED` do, and what happens without `SKIP LOCKED`?
2. A worker freezes for 60 seconds with a 30-second lease, then wakes up. Walk through everything that happens.
3. Why is a random retry delay better than a fixed one?
4. Why can't you promise exactly-once? What would you tell a payments team?
5. Why PostgreSQL and not Kafka or SQS? At what point would you switch?
6. Why is `fence` separate from `attempt`?
7. What happens if the database is down for 5 minutes?
8. How can one unrelated query slow down your whole queue?
9. How could an attacker abuse a webhook service, and how did you stop it?
10. What is the weakest part of your design?

Keep `docs/DECISIONS.md` with one short entry per decision, **written by you**: the choice, the alternative, and why.

## 14. README checklist

In this order: one-sentence description, GIF of a killed worker's job recovering, live link, your chaos results table, architecture diagram, quick start in at most 3 commands, the promises from section 3, your slowdown graph, known limits, and credits to the repos in section 2.

Resume line, using **your own** measured numbers:

> Built a webhook delivery service on PostgreSQL (Python, AWS). Lost 0 of N events across X worker kills, Y freezes and Z database crashes in automated fault-injection tests.
