-- name: event
SELECT id, type, payload_bytes, created_at FROM events WHERE id = %(id)s;

-- name: deliveries
-- One lookup in the unique index on dedupe_key per endpoint.
SELECT j.id AS job_id, p.id AS endpoint_id, p.url, j.state, j.attempt, j.max_attempts,
       j.run_at, j.last_error, j.finished_at
FROM endpoints p JOIN jobs j ON j.dedupe_key = %(id)s || ':' || p.id
ORDER BY j.id;

-- name: attempts
SELECT job_id, fence, worker, started_at, finished_at, outcome, error
FROM job_attempts WHERE job_id = ANY(%(job_ids)s) ORDER BY job_id, fence;

-- name: jobs
SELECT id, kind, payload, state, attempt, max_attempts, run_at, last_error, created_at, finished_at
FROM jobs WHERE state = %(state)s AND id < %(before)s
ORDER BY id DESC LIMIT %(limit)s;

-- name: job_exists
SELECT 1 FROM jobs WHERE id = %(id)s;

-- name: job_counts
SELECT state, count(*) AS number FROM jobs GROUP BY state;

-- name: attempt_counts
SELECT outcome, count(*) AS number FROM job_attempts WHERE outcome IS NOT NULL GROUP BY outcome;

-- name: oldest_ready
-- Seconds. Jobs that wait for their next attempt are not late, so they do not count.
SELECT coalesce(extract(epoch FROM now() - min(run_at)), 0)::float AS age
FROM jobs WHERE state = 'ready' AND run_at <= now();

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
LEFT JOIN endpoints p ON p.id::text = j.payload->>'endpoint_id'
ORDER BY a.started_at, a.job_id;

-- name: recent_attempts
SELECT a.job_id, a.fence, a.worker, a.started_at, a.finished_at, a.outcome, a.error,
       e.id AS event_id, coalesce(e.type, j.kind) AS type, p.url
FROM (SELECT * FROM job_attempts ORDER BY started_at DESC LIMIT %(limit)s) a
JOIN jobs j ON j.id = a.job_id
LEFT JOIN events e ON e.id = j.payload->>'event_id'
LEFT JOIN endpoints p ON p.id::text = j.payload->>'endpoint_id'
ORDER BY a.started_at DESC, a.job_id;

-- name: last_delivery
-- Among the latest attempts only, because finished_at has no index.
SELECT max(finished_at) AS at FROM (
  SELECT finished_at, outcome FROM job_attempts ORDER BY started_at DESC LIMIT %(attempts)s
) a WHERE outcome = 'succeeded';

-- name: receivers
-- Each endpoint and how its last delivery went, if that is among the latest attempts.
WITH latest AS (
  SELECT DISTINCT ON (j.payload->>'endpoint_id')
         j.payload->>'endpoint_id' AS endpoint_id, a.outcome, a.finished_at, a.error
  FROM (SELECT * FROM job_attempts ORDER BY started_at DESC LIMIT %(attempts)s) a
  JOIN jobs j ON j.id = a.job_id
  WHERE a.outcome IN ('succeeded', 'failed')
  ORDER BY j.payload->>'endpoint_id', a.finished_at DESC
)
SELECT p.id, p.url, p.enabled, p.disabled_reason, l.outcome, l.finished_at, l.error
FROM endpoints p LEFT JOIN latest l ON l.endpoint_id = p.id::text
ORDER BY p.enabled DESC, p.id DESC LIMIT %(limit)s;

-- name: can_receive
SELECT 1 FROM endpoints WHERE id = %(id)s AND enabled;

-- name: dead_jobs
SELECT j.id AS job_id, j.attempt, j.max_attempts, j.last_error, j.finished_at,
       e.id AS event_id, coalesce(e.type, j.kind) AS type, p.url
FROM (SELECT * FROM jobs WHERE state = 'dead' ORDER BY id DESC LIMIT %(limit)s) j
LEFT JOIN events e ON e.id = j.payload->>'event_id'
LEFT JOIN endpoints p ON p.id::text = j.payload->>'endpoint_id'
ORDER BY j.id DESC;
