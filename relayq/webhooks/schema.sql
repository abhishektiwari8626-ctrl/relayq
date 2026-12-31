CREATE TABLE endpoints (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  url             text        NOT NULL,
  secret          text        NOT NULL,   -- needed in plain form to sign every delivery
  enabled         boolean     NOT NULL DEFAULT true,
  created_at      timestamptz NOT NULL DEFAULT now(),
  disabled_reason text,
  CONSTRAINT reason_iff_disabled CHECK (enabled = (disabled_reason IS NULL))
);

CREATE TABLE events (
  id              text        PRIMARY KEY,
  type            text        NOT NULL,
  payload_bytes   bytea       NOT NULL,   -- exactly what the app sent, delivered unchanged
  idempotency_key text        UNIQUE,
  request_hash    bytea       NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);
