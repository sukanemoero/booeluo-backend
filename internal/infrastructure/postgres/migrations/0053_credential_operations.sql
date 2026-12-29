-- Durable idempotency and reconciliation ledger for write-only credential
-- mutations. Stores ONLY keyed HMAC fingerprints (never raw secret bytes or
-- unsalted hashes), exact CAS expectations, and confirmed version receipts.

CREATE TABLE IF NOT EXISTS credential_operations (
  principal          TEXT NOT NULL,
  credential_name    TEXT NOT NULL,
  operation_id       TEXT NOT NULL,
  resource_id        BIGINT NOT NULL DEFAULT 0,
  expected_version   INTEGER NOT NULL,
  replace_bundle     BOOLEAN NOT NULL DEFAULT FALSE,
  intent_fingerprint TEXT NOT NULL,
  state              TEXT NOT NULL CHECK (state IN ('pending', 'committed', 'failed', 'ambiguous')),
  credential_version INTEGER,
  has_api_key        BOOLEAN NOT NULL DEFAULT FALSE,
  has_custom_ca      BOOLEAN NOT NULL DEFAULT FALSE,
  has_client_mtls    BOOLEAN NOT NULL DEFAULT FALSE,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (principal, credential_name, operation_id)
);

CREATE INDEX IF NOT EXISTS idx_credential_operations_state_updated
  ON credential_operations (state, updated_at DESC);
