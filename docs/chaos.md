# The tests

## Chaos test

```
uv run python -m chaos.run --jobs 6000 --seed 1
```

Six worker processes deliver real, signed webhooks for three customers with two receivers
each. The receivers are slow and refuse 5% of requests. Meanwhile workers are killed
(`SIGKILL`) and frozen past their lease (`SIGSTOP`), receivers are paused and resumed, and
PostgreSQL is crashed twice. Afterwards the script compares the database,
the receiver's list and the workers' own logs. Any broken promise fails the run.

| | Seed 1 | Seed 2 | Seed 3 | Total |
|---|---|---|---|---|
| Events sent | 6,000 | 6,000 | 6,000 | 18,000 |
| Workers killed at random | 40 | 40 | 40 | 120 |
| Workers killed by their own job | 12 | 15 | 12 | 39 |
| Workers frozen longer than their lease | 10 | 10 | 10 | 30 |
| ...that woke up holding lost jobs | 9 | 3 | 7 | 19 |
| Database crashes | 2 | 2 | 2 | 6 |
| Receivers paused for a while | 10 | 10 | 10 | 30 |
| Attempts cut off in the middle | 1,544 | 1,137 | 1,433 | 4,114 |
| **Events lost** (delivery not `succeeded`) | 0 | 0 | 0 | 0 |
| Events the receiver never got | 0 | 0 | 0 | 0 |
| **Webhooks that reached the wrong receiver** | 0 | 0 | 0 | 0 |
| Deliveries started while their receiver was paused | 0 | 0 | 0 | 0 |
| Events stored twice because a request was repeated | 0 | 0 | 0 | 0 |
| Jobs with more than one accepted completion | 0 | 0 | 0 | 0 |
| Jobs `succeeded` without an accepted completion | 0 | 0 | 0 | 0 |
| Completions accepted without holding the lease | 0 | 0 | 0 | 0 |
| Attempts left without an outcome | 0 | 0 | 0 | 0 |
| Harmful jobs that ended `dead` (of 23) | 23 | 23 | 23 | 69 |
| Webhooks received more than once | 1,020 | 798 | 960 | 2,778 |

Measured on Linux (Docker Desktop, Python 3.12, PostgreSQL 16), three runs at the same
time. The seed fixes the plan of faults but not the exact timing, so your numbers will
differ.

**Repeated webhooks are expected.** Delivery is at least once. When a worker dies, the
receiver often still finishes the request, but nobody recorded it, so it is sent again
with the same `webhook-id`. This test makes that common on purpose: a worker dies about
three times per second.

The run also has to be able to fail, so the protections were removed on purpose:

| Removed | Result |
|---|---|
| `FOR UPDATE SKIP LOCKED` when claiming | Fails |
| The choice of event types | Fails |
| Pausing | Fails |
| Both barriers between customers: when an event is stored, and when it is delivered | Fails |
| Only the first of these two | Passes, because the second one holds |
| Both barriers against late results: the database checks the lease, and workers keep to their own deadline | Fails in 4 of 6 runs |
| Only the check in the database | Passes, because the workers' deadline holds |
| `synchronous_commit` | Fails in 2 of 2 runs |
| The `Idempotency-Key` | Passes: this run does not notice it |

So a run that passes is good evidence, not proof. Late results need a worker that wakes up at
the wrong moment, and that does not happen in every run. What a run can miss has tests of
its own, which bring about that one moment every time.

On Windows, workers are frozen by suspending the process, because there is no `SIGSTOP`.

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
