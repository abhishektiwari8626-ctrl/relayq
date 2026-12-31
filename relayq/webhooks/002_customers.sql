-- Every endpoint and every event belongs to exactly one customer. An event only ever goes
-- to endpoints of its own customer.
CREATE TABLE customers (
  id         text        PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
  name       text        NOT NULL,
  key_hash   bytea       UNIQUE,     -- SHA-256 of the customer's own API key; NULL: has none
  created_at timestamptz NOT NULL DEFAULT now(),
  deleted_at timestamptz,
  CONSTRAINT deleted_has_no_key CHECK (deleted_at IS NULL OR key_hash IS NULL)
);
-- For whoever runs relayq. Used when nobody says for which customer something is.
INSERT INTO customers (id, name) VALUES ('default', 'Default');

ALTER TABLE endpoints
  ADD COLUMN customer_id   text NOT NULL DEFAULT 'default' REFERENCES customers (id),
  ADD COLUMN event_types   text[],   -- such as {order.paid,invoice.*}; NULL: all of them
  ADD COLUMN deleted_at    timestamptz,
  -- Deliveries that gave up before this moment have been reported.
  ADD COLUMN reported_until timestamptz NOT NULL DEFAULT now(),
  ADD COLUMN reported_at    timestamptz;
CREATE INDEX endpoints_customer ON endpoints (customer_id);

ALTER TABLE events
  ADD COLUMN customer_id text NOT NULL DEFAULT 'default' REFERENCES customers (id),
  -- Two customers may choose the same key without ever noticing each other.
  DROP CONSTRAINT events_idempotency_key_key,
  ADD CONSTRAINT events_idempotency_key UNIQUE (customer_id, idempotency_key);
CREATE INDEX events_created ON events (created_at, id);   -- for the cleanup

UPDATE jobs SET lane = payload->>'endpoint_id' WHERE kind = 'webhook';
CREATE INDEX jobs_gave_up ON jobs (lane, finished_at) WHERE state = 'dead';
