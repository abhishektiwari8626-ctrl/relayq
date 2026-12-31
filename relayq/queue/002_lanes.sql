-- A lane groups the jobs that need the same outside thing, such as one receiver. Each lane
-- may use only some of a worker's slots, and a paused lane waits without losing anything.
-- Jobs without a lane ('') have no such limit.
ALTER TABLE jobs ADD COLUMN lane text NOT NULL DEFAULT '';

CREATE TABLE paused_lanes (
  lane      text        PRIMARY KEY,
  paused_at timestamptz NOT NULL DEFAULT now()
);

-- Claiming goes from lane to lane, so a long queue in one lane costs the others nothing.
DROP INDEX jobs_ready;
CREATE INDEX jobs_ready ON jobs (lane, run_at, id) WHERE state = 'ready';
-- For counting, listing, cancelling and replaying one lane.
CREATE INDEX jobs_lane  ON jobs (state, lane, id);
