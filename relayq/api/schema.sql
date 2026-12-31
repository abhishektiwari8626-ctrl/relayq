-- For the dashboard and for lists of dead jobs. Neither index costs the queue a HOT
-- update: started_at never changes, and `state` is already part of the queue's indexes.
CREATE INDEX job_attempts_started ON job_attempts (started_at);
CREATE INDEX jobs_dead            ON jobs (id) WHERE state = 'dead';
