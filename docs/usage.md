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

`relayq all` does all three in one process, on the port in `PORT` if that is set. That is enough
for [free hosting](free-hosting.md). To survive a crash without a pause, run two workers.

## API

Every `/v1` route needs the header `Authorization: Bearer <key>`. The key is your `API_KEY`,
or that of one [customer](#customers).

| Route | What it does |
|---|---|
| `POST /v1/endpoints` | Registers `{"url": "https://...", "event_types": ["order.*"]}`. The only answer that shows the signing secret. |
| `GET /v1/endpoints` | All endpoints, newest first. Add `/{id}` for one of them. |
| `PATCH /v1/endpoints/{id}` | Changes `url`, `event_types` or `status` (`"active"` or `"paused"`) |
| `DELETE /v1/endpoints/{id}` | Nothing is sent there any more. Waiting deliveries are cancelled, and the secret is erased. |
| `POST /v1/endpoints/{id}/replay` | Tries everything again that gave up at this endpoint |
| `POST /v1/events` | Accepts a JSON object with a `"type"`, up to 256 KB, and delivers those exact bytes to every endpoint that wants the type. |
| `GET /v1/events/{id}` | The event, its deliveries and every attempt |
| `GET /v1/jobs?state=dead` | Jobs in one state, newest first. Pass `next_cursor` back as `cursor`. |
| `POST /v1/jobs/{id}/replay` | Tries a `dead` job again |
| `POST /v1/jobs/{id}/cancel` | Cancels a waiting job |
| `GET /healthz` | 200 only if the database answers. Needs no key. |
| `GET /metrics` | Numbers for Prometheus. Needs no key, so do not expose it to the internet. Under `relayq all` it needs your `API_KEY`. |

A `202` for an event means that it and its deliveries are committed. If you get no answer,
or a 5xx, send the same request again with the same `Idempotency-Key` header: you get the
original event back, not a second one. The same key with a different body is a `409`. A key
is remembered as long as its event, 30 days unless you change `RETENTION_DAYS`.

### Which events an endpoint gets

Without `event_types`, or with `null`, all of them. Otherwise only the types you list, such as
`order.paid`, or `order.*` for everything that begins with `order.`.

A **paused** endpoint gets nothing, and new events wait for it until you set it to `active`
again. An attempt that is already running is finished.

### Customers

If you deliver webhooks for several customers, give each of them an id. A customer has
endpoints, events and a key of their own, and gets nothing that belongs to somebody else. To
them, other people's events and endpoints do not exist: the answer is the same `404`.

| Route, only with your `API_KEY` | What it does |
|---|---|
| `POST /v1/customers` | Creates `{"id": "acme", "name": "Acme Inc."}`. The answer has the customer's key, once. |
| `GET /v1/customers` | All customers |
| `POST /v1/customers/{id}/key` | Makes a new key. The old one stops working at once. |
| `DELETE /v1/customers/{id}` | Ends the key, deletes the endpoints and cancels what is waiting |

Your application keeps its own key and says in a header for whom it is acting:

```
curl "$RELAYQ/v1/events" -H "Authorization: Bearer $API_KEY" \
  -H "Relayq-Customer: acme" -H "Idempotency-Key: order-42-paid" \
  --json '{"type": "order.paid", "order": 42}'
```

The header works on every `/v1` route. Without it, new endpoints and events belong to
`default`, which is you, and lists show everything. Customers can use their key for the same
API and to sign in to the dashboard, where they see only what is theirs.

### Hear about failures

Register an endpoint for the event type `relayq.deliveries_failed`. It has to be named, `null`
does not include it. When deliveries to another endpoint give up, relayq sends it a signed
webhook with the endpoint, the number of deliveries and the last error, at most once an hour
for each endpoint. A customer hears about their own endpoints, and `default` about all of them.
Use a different server for it than the one it reports about.

## What a receiver gets

Webhooks follow [Standard Webhooks](https://www.standardwebhooks.com/), so its libraries
can verify them. **The same webhook can arrive more than once**, always with the same
`webhook-id`. Remember the ids you have handled and ignore repeats.
[examples/receiver.py](../examples/receiver.py) does both.

| Your answer | What happens |
|---|---|
| 2xx within 15 seconds | Done |
| 410 | The endpoint is disabled and gets nothing more until it is set to `active` again |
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

Click a receiver to pause it, change what it gets, replay everything that gave up, or delete
it. "Customers" is where you add customers and make new keys for them.

`/live` shows what every worker is doing, and so does `/` once you are signed in. Everybody
else gets a page there that says what relayq is, with a simulation in which they can crash
workers. A blue bar is a running job, and the thin line after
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
| `oldest_unserved_age_seconds` | How long the oldest due job has waited at an endpoint that no worker is busy with. **Alert on this one:** it rises if workers are down or too few. |
| `oldest_ready_age_seconds` | The same for all endpoints. One receiver that hangs is enough to make it rise. |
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
| `LANE_LIMIT` | a quarter of `CONCURRENCY` | How many of them may go to the same endpoint, so that a slow one cannot take them all |
| `RETENTION_DAYS` | 30 | Older events are deleted with their deliveries, except those still waiting. `0` keeps everything. |
| `SHUTDOWN_GRACE` | 20 | Seconds that running jobs get to finish after SIGTERM |
| `METRICS_PORT` | off | Serves this worker's metrics on this port |
| `METRICS_HOST` | 127.0.0.1 | The address for it |

Whatever stops the process must wait longer than `SHUTDOWN_GRACE` before it kills
it. `docker stop` waits only 10 seconds unless told otherwise.
