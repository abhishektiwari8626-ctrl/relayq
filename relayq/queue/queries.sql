-- name: enqueue
INSERT INTO jobs (kind, payload, run_at, max_attempts, dedupe_key, lane)
VALUES (%(kind)s, %(payload)s, coalesce(%(run_at)s, now()), %(max_attempts)s, %(dedupe_key)s,
        %(lane)s)
ON CONFLICT (dedupe_key) DO NOTHING
RETURNING id;

-- name: claim
-- No lane gets more than `lane_limit` jobs at once, and all lanes that have not proved to
-- be quick get at most `unproven` together. So receivers that hang cannot take every slot.
-- Each step of `lanes` jumps to the next lane in the index: it costs the same however many
-- jobs wait.
WITH RECURSIVE lanes AS (
  (SELECT lane FROM jobs WHERE state = 'ready' ORDER BY lane LIMIT 1)
  UNION ALL
  SELECT (SELECT j.lane FROM jobs j WHERE j.state = 'ready' AND j.lane > l.lane
          ORDER BY j.lane LIMIT 1)
  FROM lanes l WHERE l.lane IS NOT NULL
), waiting AS (
  SELECT l.lane, oldest.run_at, l.lane = '' OR l.lane = ANY(%(quick)s) AS quick,
         CASE l.lane WHEN '' THEN %(limit)s ELSE %(lane_limit)s - coalesce(busy.jobs, 0) END AS room
  FROM lanes l
  CROSS JOIN LATERAL (
    SELECT run_at FROM jobs WHERE state = 'ready' AND lane = l.lane ORDER BY run_at, id LIMIT 1
  ) oldest
  LEFT JOIN unnest(%(busy)s::text[], %(busy_jobs)s::int[]) AS busy(lane, jobs) ON busy.lane = l.lane
  WHERE oldest.run_at <= now() AND NOT EXISTS (SELECT FROM paused_lanes p WHERE p.lane = l.lane)
), picked AS (
  SELECT id FROM (
    -- By lot among those with the fewest running, or old lanes that hang would always win.
    (SELECT due.id FROM (
       SELECT * FROM waiting WHERE NOT quick AND room > 0 ORDER BY room DESC, random()
     ) w CROSS JOIN LATERAL (
       SELECT id FROM jobs WHERE state = 'ready' AND lane = w.lane AND run_at <= now()
       ORDER BY run_at, id LIMIT w.room FOR UPDATE SKIP LOCKED
     ) due LIMIT %(unproven)s)
    UNION ALL
    (SELECT due.id FROM (
       SELECT * FROM waiting WHERE quick AND room > 0 ORDER BY run_at
     ) w CROSS JOIN LATERAL (
       SELECT id FROM jobs WHERE state = 'ready' AND lane = w.lane AND run_at <= now()
       ORDER BY run_at, id LIMIT w.room FOR UPDATE SKIP LOCKED
     ) due LIMIT %(limit)s)
  ) both_kinds LIMIT %(limit)s
), claimed AS (
  UPDATE jobs j
  SET state = 'running', attempt = attempt + 1, fence = fence + 1, locked_by = %(worker)s,
      lease_until = clock_timestamp() + make_interval(secs => %(lease)s)
  FROM picked WHERE j.id = picked.id
  RETURNING j.id, j.kind, j.payload, j.attempt, j.max_attempts, j.fence, j.lane
), history AS (
  INSERT INTO job_attempts (job_id, fence, worker) SELECT id, fence, %(worker)s FROM claimed
)
SELECT * FROM claimed;

-- name: quick_lanes
-- Lanes whose latest finished job, among the last ones of all lanes, worked and was quick.
SELECT lane FROM (
  SELECT DISTINCT ON (j.lane) j.lane, a.outcome, a.finished_at - a.started_at AS took
  FROM (
    SELECT * FROM job_attempts ORDER BY started_at DESC LIMIT %(attempts)s
  ) a JOIN jobs j ON j.id = a.job_id
  WHERE a.outcome IN ('succeeded', 'failed') AND j.lane <> ''
  ORDER BY j.lane, a.finished_at DESC
) latest WHERE outcome = 'succeeded' AND took <= make_interval(secs => %(seconds)s);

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

-- name: pause
INSERT INTO paused_lanes (lane) VALUES (%(lane)s) ON CONFLICT DO NOTHING;

-- name: resume
DELETE FROM paused_lanes WHERE lane = %(lane)s;

-- name: replay_lane
-- Locks in a fixed order, so that two of these at once wait for each other, not forever.
WITH chosen AS (
  SELECT id FROM jobs WHERE lane = %(lane)s AND state = 'dead' ORDER BY id FOR UPDATE
)
UPDATE jobs j SET state = 'ready', attempt = 0, run_at = now(), finished_at = NULL
FROM chosen WHERE j.id = chosen.id;

-- name: cancel_lane
WITH chosen AS (
  SELECT id FROM jobs WHERE lane = %(lane)s AND state = 'ready' ORDER BY id FOR UPDATE
)
UPDATE jobs j SET state = 'cancelled', finished_at = now()
FROM chosen WHERE j.id = chosen.id;
