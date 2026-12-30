CREATE TABLE jobs (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind          text        NOT NULL,
  payload       jsonb       NOT NULL DEFAULT '{}',
  state         text        NOT NULL DEFAULT 'ready'
                CHECK (state IN ('ready','running','succeeded','dead','cancelled')),
  run_at        timestamptz NOT NULL DEFAULT now(),   -- not claimable before this time
  attempt       int         NOT NULL DEFAULT 0,       -- attempts used; reset by a manual replay
  max_attempts  int         NOT NULL DEFAULT 8 CHECK (max_attempts >= 1),
  fence         bigint      NOT NULL DEFAULT 0,       -- +1 on every claim, NEVER reset
  lease_until   timestamptz,
  locked_by     text,
  dedupe_key    text UNIQUE,
  last_error    text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  finished_at   timestamptz,
  CONSTRAINT lease_iff_running CHECK ((state = 'running') = (lease_until IS NOT NULL)),
  CONSTRAINT finished_iff_terminal
    CHECK ((state IN ('succeeded','dead','cancelled')) = (finished_at IS NOT NULL))
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_cost_delay = 0);

CREATE INDEX jobs_ready   ON jobs (run_at, id) WHERE state = 'ready';
-- Deliberately NOT on lease_until: indexing it would make every heartbeat a non-HOT update.
CREATE INDEX jobs_running ON jobs (id)         WHERE state = 'running';

CREATE TABLE job_attempts (
  job_id      bigint      NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  fence       bigint      NOT NULL,
  worker      text        NOT NULL,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  outcome     text CHECK (outcome IN ('succeeded','failed','lease_expired','released')),
  error       text,
  PRIMARY KEY (job_id, fence)
);
