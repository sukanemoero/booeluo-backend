-- Durable per-database 256-bit HMAC pepper for credential operation intent
-- fingerprinting so credential idempotency survives Backend restarts and works
-- consistently across API replicas without persisting plaintext secrets.

CREATE TABLE IF NOT EXISTS credential_operation_pepper (
  id         INTEGER PRIMARY KEY CHECK (id = 1),
  pepper     BYTEA NOT NULL CHECK (octet_length(pepper) = 32),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
