-- name: create_customer
INSERT INTO customers (id, name, key_hash) VALUES (%(id)s, %(name)s, %(key_hash)s)
ON CONFLICT (id) DO NOTHING
RETURNING id;

-- name: change_customer_key
UPDATE customers SET key_hash = %(key_hash)s
WHERE id = %(id)s AND deleted_at IS NULL AND id <> 'default'
RETURNING id;

-- name: delete_customer
UPDATE customers SET deleted_at = now(), key_hash = NULL
WHERE id = %(id)s AND deleted_at IS NULL AND id <> 'default'
RETURNING id;

-- name: customers
SELECT c.id, c.name, c.created_at, c.key_hash IS NOT NULL AS has_key,
       (SELECT count(*) FROM endpoints p WHERE p.customer_id = c.id AND p.deleted_at IS NULL)
         AS endpoints
FROM customers c WHERE c.deleted_at IS NULL
ORDER BY c.id <> 'default', c.id;

-- name: customer_exists
SELECT 1 FROM customers WHERE id = %(id)s AND deleted_at IS NULL;

-- name: customer_by_key
SELECT id FROM customers WHERE key_hash = %(key_hash)s;

-- name: customer_key_hash
SELECT key_hash FROM customers WHERE id = %(id)s;

-- name: create_endpoint
-- The lock makes this wait for a deletion of the customer that is going on.
WITH owner AS (
  SELECT id FROM customers WHERE id = %(customer)s AND deleted_at IS NULL FOR SHARE
)
INSERT INTO endpoints (customer_id, url, secret, event_types)
SELECT id, %(url)s, %(secret)s, %(event_types)s FROM owner
RETURNING id;

-- name: endpoints
SELECT p.id, p.customer_id AS customer, p.url, p.event_types,
       CASE WHEN p.deleted_at IS NOT NULL THEN 'deleted' WHEN NOT p.enabled THEN 'disabled'
            WHEN l.lane IS NOT NULL THEN 'paused' ELSE 'active' END AS status,
       p.disabled_reason, p.created_at
FROM endpoints p LEFT JOIN paused_lanes l ON l.lane = p.id::text
WHERE p.deleted_at IS NULL AND (%(customer)s::text IS NULL OR p.customer_id = %(customer)s)
  AND (%(id)s::bigint IS NULL OR p.id = %(id)s) AND p.id < %(before)s
ORDER BY p.id DESC LIMIT %(limit)s;

-- name: lock_endpoint
SELECT id FROM endpoints
WHERE id = %(id)s AND deleted_at IS NULL AND (%(customer)s::text IS NULL OR customer_id = %(customer)s)
FOR UPDATE;

-- name: change_url
UPDATE endpoints SET url = %(url)s WHERE id = %(id)s;

-- name: change_event_types
UPDATE endpoints SET event_types = %(event_types)s WHERE id = %(id)s;

-- name: enable_endpoint
UPDATE endpoints SET enabled = true, disabled_reason = NULL WHERE id = %(id)s;

-- name: disable_endpoint
UPDATE endpoints SET enabled = false, disabled_reason = %(reason)s
WHERE id = %(id)s AND enabled;

-- name: delete_endpoint
-- The row stays, without its secret, so that old events can still say where they went.
UPDATE endpoints SET deleted_at = now(), enabled = false, disabled_reason = 'deleted', secret = ''
WHERE id = %(id)s;

-- name: wanting_endpoints
-- Who gets an event. Types that start with "relayq." are news from relayq itself, and only
-- go to endpoints that ask for them. With `only`, that one gets it whatever it asked for.
SELECT id FROM endpoints
WHERE customer_id = %(customer)s AND enabled AND CASE
  WHEN %(only)s::bigint IS NOT NULL THEN id = %(only)s
  WHEN event_types IS NULL THEN NOT starts_with(%(type)s, 'relayq.')
  ELSE EXISTS (
    SELECT FROM unnest(event_types) AS wanted
    WHERE wanted = %(type)s
       OR right(wanted, 2) = '.*' AND starts_with(%(type)s, left(wanted, -1))
  ) END
ORDER BY id;

-- name: insert_event
INSERT INTO events (id, customer_id, type, payload_bytes, idempotency_key, request_hash)
VALUES (%(id)s, %(customer)s, %(type)s, %(payload)s, %(key)s, %(hash)s)
ON CONFLICT (customer_id, idempotency_key) DO NOTHING
RETURNING id, customer_id AS customer, type, created_at;

-- name: event_by_idempotency_key
SELECT e.id, e.customer_id AS customer, e.type, e.created_at, e.request_hash,
       (SELECT count(*) FROM endpoints p JOIN jobs j ON j.dedupe_key = e.id || ':' || p.id
        WHERE p.customer_id = e.customer_id) AS deliveries
FROM events e WHERE e.customer_id = %(customer)s AND e.idempotency_key = %(key)s;

-- name: delivery
SELECT e.payload_bytes, p.url, p.secret, p.enabled, p.deleted_at IS NOT NULL AS deleted
FROM events e JOIN endpoints p ON p.customer_id = e.customer_id
WHERE e.id = %(event_id)s AND p.id = %(endpoint_id)s;

-- name: alone
-- Only one worker at a time does the housekeeping. The lock ends with the transaction.
SELECT pg_try_advisory_xact_lock(7265002);

-- name: unreported_failures
-- Deliveries that gave up since the last report about their endpoint, at most once an hour.
-- The last seconds are left for next time: somebody may still be about to commit there.
SELECT p.id, p.customer_id AS customer, p.url, count(*) AS gave_up,
       min(j.finished_at) AS since, max(j.finished_at) AS until,
       (array_agg(j.last_error ORDER BY j.finished_at DESC))[1] AS last_error,
       (array_agg(e.id ORDER BY j.finished_at DESC))[1:10] AS events
FROM endpoints p
JOIN jobs j ON j.lane = p.id::text AND j.state = 'dead' AND j.finished_at > p.reported_until
JOIN events e ON e.id = j.payload->>'event_id'
WHERE p.deleted_at IS NULL AND NOT starts_with(e.type, 'relayq.')
  AND j.finished_at <= now() - make_interval(secs => %(settle)s)
  AND (p.reported_at IS NULL OR p.reported_at <= now() - make_interval(secs => %(pause)s))
GROUP BY p.id ORDER BY p.id LIMIT 100;

-- name: reported
UPDATE endpoints SET reported_until = %(until)s, reported_at = now() WHERE id = %(id)s;

-- name: old_events
-- Old enough to go, with nothing left to deliver.
SELECT e.id, e.created_at FROM events e
WHERE e.created_at < now() - make_interval(days => %(days)s)
  AND (e.created_at, e.id) > (%(after)s, %(after_id)s)
  AND NOT EXISTS (
    SELECT FROM endpoints p JOIN jobs j ON j.dedupe_key = e.id || ':' || p.id
    WHERE p.customer_id = e.customer_id AND j.state IN ('ready', 'running')
  )
ORDER BY e.created_at, e.id LIMIT %(limit)s;

-- name: delete_deliveries
-- Takes their attempts along. A job that was replayed a moment ago is not finished any more.
DELETE FROM jobs j USING events e, endpoints p
WHERE e.id = ANY(%(ids)s) AND p.customer_id = e.customer_id AND j.dedupe_key = e.id || ':' || p.id
  AND j.state IN ('succeeded', 'dead', 'cancelled');

-- name: delete_events
DELETE FROM events e WHERE e.id = ANY(%(ids)s) AND NOT EXISTS (
  SELECT FROM endpoints p JOIN jobs j ON j.dedupe_key = e.id || ':' || p.id
  WHERE p.customer_id = e.customer_id
);
