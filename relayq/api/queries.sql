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
