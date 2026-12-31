-- name: create_endpoint
INSERT INTO endpoints (url, secret) VALUES (%(url)s, %(secret)s)
RETURNING id, url, secret, enabled, created_at;

-- name: disable_endpoint
UPDATE endpoints SET enabled = false, disabled_reason = %(reason)s
WHERE id = %(id)s AND enabled;

-- name: enabled_endpoints
SELECT id FROM endpoints WHERE enabled ORDER BY id;

-- name: insert_event
INSERT INTO events (id, type, payload_bytes, idempotency_key, request_hash)
VALUES (%(id)s, %(type)s, %(payload)s, %(key)s, %(hash)s)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id, type, created_at;

-- name: event_by_idempotency_key
SELECT id, type, created_at, request_hash FROM events WHERE idempotency_key = %(key)s;

-- name: delivery
SELECT e.payload_bytes, p.url, p.secret, p.enabled
FROM events e, endpoints p
WHERE e.id = %(event_id)s AND p.id = %(endpoint_id)s;
