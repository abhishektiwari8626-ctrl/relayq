-- Where a statement takes %(customer)s, NULL stands for all customers.

-- name: event
SELECT id, customer_id AS customer, type, payload_bytes, created_at FROM events
WHERE id = %(id)s AND (%(customer)s::text IS NULL OR customer_id = %(customer)s);

-- name: deliveries
-- One lookup in the unique index on dedupe_key per endpoint of the customer.
SELECT j.id AS job_id, p.id AS endpoint_id, p.url, j.state, j.attempt, j.max_attempts,
       j.run_at, j.last_error, j.finished_at,
       p.deleted_at IS NOT NULL AS deleted,
       EXISTS (SELECT FROM paused_lanes l WHERE l.lane = j.lane) AS paused,
       EXISTS (SELECT FROM jobs r WHERE r.state = 'running' AND r.lane = j.lane) AS busy
FROM events e JOIN endpoints p ON p.customer_id = e.customer_id
JOIN jobs j ON j.dedupe_key = e.id || ':' || p.id
WHERE e.id = %(id)s
ORDER BY j.id;

-- name: attempts
SELECT job_id, fence, worker, started_at, finished_at, outcome, error
FROM job_attempts WHERE job_id = ANY(%(job_ids)s) ORDER BY job_id, fence;

-- name: jobs
SELECT id, kind, payload, state, attempt, max_attempts, run_at, last_error, created_at, finished_at
FROM jobs WHERE state = %(state)s AND id < %(before)s
ORDER BY id DESC LIMIT %(limit)s;

-- name: customer_jobs
-- The newest of each endpoint, and of those the newest. So it does not matter how many jobs
-- the other customers have.
SELECT j.id, j.kind, j.payload, j.state, j.attempt, j.max_attempts, j.run_at, j.last_error,
       j.created_at, j.finished_at
FROM endpoints p CROSS JOIN LATERAL (
  SELECT * FROM jobs WHERE state = %(state)s AND lane = p.id::text AND id < %(before)s
  ORDER BY id DESC LIMIT %(limit)s
) j
WHERE p.customer_id = %(customer)s
ORDER BY j.id DESC LIMIT %(limit)s;

-- name: job_owner
SELECT p.customer_id AS customer, p.deleted_at IS NOT NULL AS deleted
FROM jobs j LEFT JOIN endpoints p ON p.id::text = j.lane
WHERE j.id = %(id)s;

-- name: job_counts
SELECT state, count(*) AS number FROM jobs GROUP BY state;

-- name: customer_job_counts
SELECT s.state, sum(j.number)::bigint AS number
FROM endpoints p
CROSS JOIN unnest(ARRAY['ready', 'running', 'succeeded', 'dead', 'cancelled']) AS s(state)
CROSS JOIN LATERAL (
  SELECT count(*) AS number FROM jobs WHERE state = s.state AND lane = p.id::text
) j
WHERE p.customer_id = %(customer)s
GROUP BY s.state;

-- name: attempt_counts
SELECT outcome, count(*) AS number FROM job_attempts WHERE outcome IS NOT NULL GROUP BY outcome;

-- name: oldest_ready
-- Seconds. Jobs that wait for their next attempt are not late, and neither are those of a
-- paused endpoint. `unserved` leaves out endpoints that a worker is busy with: their jobs
-- wait for the receiver, not for a worker.
SELECT coalesce(extract(epoch FROM now() - min(oldest.run_at)), 0)::float AS age,
       coalesce(extract(epoch FROM now() - min(oldest.run_at) FILTER (WHERE NOT EXISTS (
         SELECT FROM jobs r WHERE r.state = 'running' AND r.lane = l.lane AND r.lease_until > now()
       ))), 0)::float AS unserved
FROM (
  SELECT id::text AS lane FROM endpoints
  WHERE %(customer)s::text IS NULL OR customer_id = %(customer)s
  UNION ALL SELECT '' WHERE %(customer)s::text IS NULL
) l CROSS JOIN LATERAL (
  SELECT run_at FROM jobs WHERE state = 'ready' AND lane = l.lane ORDER BY run_at, id LIMIT 1
) oldest
WHERE oldest.run_at <= now() AND NOT EXISTS (SELECT FROM paused_lanes p WHERE p.lane = l.lane);

-- name: dead_tuples
SELECT relname AS "table", n_dead_tup AS number FROM pg_stat_user_tables
WHERE relid IN ('jobs'::regclass, 'job_attempts'::regclass, 'events'::regclass);

-- name: oldest_transaction
-- Seconds. While it is open, VACUUM may have to keep every row version newer than it.
-- Sees the transactions of other roles only if this role may read pg_stat_activity.
SELECT coalesce(extract(epoch FROM clock_timestamp() - min(xact_start)), 0)::float AS age
FROM pg_stat_activity
WHERE datname = current_database() AND backend_type = 'client backend'
  AND pid <> pg_backend_pid();

-- name: track
-- What the workers did in the last seconds, and everything they are doing now.
WITH shown AS (
  (SELECT job_id, fence FROM job_attempts
   WHERE started_at > now() - make_interval(secs => %(seconds)s)
   ORDER BY started_at DESC LIMIT 400)
  UNION
  (SELECT id, fence FROM jobs WHERE state = 'running' ORDER BY id LIMIT 400)
)
SELECT a.job_id, a.fence, a.worker, a.started_at, a.finished_at, a.outcome,
       CASE WHEN a.outcome IS NULL THEN j.lease_until END AS lease_until,
       e.id AS event_id, e.type, p.url
FROM shown JOIN job_attempts a USING (job_id, fence) JOIN jobs j ON j.id = a.job_id
LEFT JOIN events e ON e.id = j.payload->>'event_id'
LEFT JOIN endpoints p ON p.id::text = j.lane
WHERE %(customer)s::text IS NULL OR p.customer_id = %(customer)s
ORDER BY a.started_at, a.job_id;

-- name: latest
-- The latest attempts, for the statements below.
SELECT job_id, fence FROM job_attempts ORDER BY started_at DESC LIMIT %(limit)s;

-- name: customer_latest
-- Among the newest jobs of each endpoint, so that other customers' jobs are not read.
SELECT a.job_id, a.fence
FROM endpoints p
CROSS JOIN unnest(ARRAY['ready', 'running', 'succeeded', 'dead']) AS s(state)
CROSS JOIN LATERAL (
  SELECT id FROM jobs WHERE state = s.state AND lane = p.id::text ORDER BY id DESC LIMIT 20
) j
JOIN job_attempts a ON a.job_id = j.id
WHERE p.customer_id = %(customer)s
ORDER BY a.started_at DESC LIMIT %(limit)s;

-- name: recent_attempts
SELECT a.job_id, a.fence, a.worker, a.started_at, a.finished_at, a.outcome, a.error,
       e.id AS event_id, coalesce(e.type, j.kind) AS type, p.url
FROM unnest(%(jobs)s::bigint[], %(fences)s::bigint[]) AS l(job_id, fence)
JOIN job_attempts a USING (job_id, fence) JOIN jobs j ON j.id = a.job_id
LEFT JOIN events e ON e.id = j.payload->>'event_id'
LEFT JOIN endpoints p ON p.id::text = j.lane
ORDER BY a.started_at DESC, a.job_id LIMIT %(limit)s;

-- name: last_delivery
SELECT max(a.finished_at) AS at
FROM unnest(%(jobs)s::bigint[], %(fences)s::bigint[]) AS l(job_id, fence)
JOIN job_attempts a USING (job_id, fence)
WHERE a.outcome = 'succeeded';

-- name: receivers
-- Each endpoint, how its last delivery went, if that is among the latest attempts, and what
-- is left to do there.
WITH shown AS (
  SELECT p.*, l.lane IS NOT NULL AS paused
  FROM endpoints p LEFT JOIN paused_lanes l ON l.lane = p.id::text
  WHERE p.deleted_at IS NULL AND (%(customer)s::text IS NULL OR p.customer_id = %(customer)s)
    AND (%(id)s::bigint IS NULL OR p.id = %(id)s)
  ORDER BY p.enabled DESC, p.id DESC LIMIT %(limit)s
), latest AS (
  SELECT DISTINCT ON (j.lane) j.lane, a.outcome, a.finished_at, a.error
  FROM unnest(%(jobs)s::bigint[], %(fences)s::bigint[]) AS l(job_id, fence)
  JOIN job_attempts a USING (job_id, fence) JOIN jobs j ON j.id = a.job_id
  WHERE a.outcome IN ('succeeded', 'failed')
  ORDER BY j.lane, a.finished_at DESC
)
SELECT p.id, p.customer_id AS customer, p.url, p.event_types, p.enabled, p.paused,
       p.disabled_reason, l.outcome, l.finished_at, l.error,
       (SELECT count(*) FROM jobs WHERE state = 'ready' AND lane = p.id::text) AS waiting,
       (SELECT count(*) FROM jobs WHERE state = 'dead' AND lane = p.id::text) AS gave_up
FROM shown p LEFT JOIN latest l ON l.lane = p.id::text
ORDER BY p.enabled DESC, p.id DESC;

-- name: dead_ids
SELECT id FROM jobs WHERE state = 'dead' ORDER BY id DESC LIMIT %(limit)s;

-- name: customer_dead_ids
SELECT j.id FROM endpoints p CROSS JOIN LATERAL (
  SELECT id FROM jobs WHERE state = 'dead' AND lane = p.id::text ORDER BY id DESC LIMIT %(limit)s
) j
WHERE p.customer_id = %(customer)s AND (%(id)s::bigint IS NULL OR p.id = %(id)s)
ORDER BY j.id DESC LIMIT %(limit)s;

-- name: dead_jobs
SELECT j.id AS job_id, j.attempt, j.max_attempts, j.last_error, j.finished_at,
       e.id AS event_id, coalesce(e.type, j.kind) AS type, p.url,
       coalesce(p.deleted_at IS NOT NULL, false) AS deleted
FROM jobs j
LEFT JOIN events e ON e.id = j.payload->>'event_id'
LEFT JOIN endpoints p ON p.id::text = j.lane
WHERE j.id = ANY(%(ids)s)
ORDER BY j.id DESC;
