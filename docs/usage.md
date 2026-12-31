# Using relayq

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
[examples/receiver.py](../examples/receiver.py) does both.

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

To check that everything works, press "Send a test". It sends a real event of the type
`relayq.test` to one receiver, through the same database, workers and signatures as any other
event, and its page says "It works" as soon as the receiver has answered with a 2xx. If no
receiver exists yet, add its address on the same page. Its secret is shown once.

`/live` shows what every worker is doing, and so does `/` once you are signed in. Everybody
else gets a page there that says what relayq is, with a simulation in which they can crash
workers. A yellow bar is a running job, and the thin line after
"now" is the time the worker has left to renew its lease. Click a bar to see the event, its
payload and every attempt. Deliveries that gave up have a Replay button.

Sign in with the `API_KEY`. The browser gets a signed cookie that lasts 12 hours, not the
key. With `PUBLIC_DASHBOARD=true` anyone may look without signing in, but sees only host
names and status codes: no full URLs, payloads or answers, and no buttons.

It is server-rendered HTML with a little plain JavaScript and nothing to build. All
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
