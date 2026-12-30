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
