-- Durable worker-mediated search query inference and rerank task queue.
-- Preserves strict reader/writer OpenBao role separation: the API enqueues
-- tasks referencing an immutable core_execution_snapshots.job_id (NEVER raw
-- bearer tokens or secret bytes), and worker-embedding claims, authorizes,
-- budgets, executes against the provider, and writes back the bounded result.

CREATE TABLE IF NOT EXISTS core_search_tasks (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_principal TEXT NOT NULL,
  snapshot_job_id TEXT NOT NULL REFERENCES core_execution_snapshots(job_id) ON DELETE RESTRICT,
  kind            TEXT NOT NULL CHECK (kind IN ('embed_text', 'embed_image', 'rerank')),
  binding_role    TEXT NOT NULL,
  payload_json    JSONB NOT NULL,
  state           TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'succeeded', 'failed')),
  result_json     JSONB,
  error_code      TEXT NOT NULL DEFAULT '',
  error_message   TEXT NOT NULL DEFAULT '',
  expires_at      TIMESTAMPTZ NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_core_search_tasks_pending
  ON core_search_tasks (created_at ASC)
  WHERE state = 'pending';
