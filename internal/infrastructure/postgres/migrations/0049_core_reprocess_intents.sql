-- Freeze an owner/key-scoped profile-apply intent before redeeming the
-- job-scoped execution grant. A receipt can outlive a failed job admission.
-- This table has no runnable work, tokens, credentials or provider payloads.
CREATE TABLE core_reprocess_intents (
    job_id uuid PRIMARY KEY,
    intent_hash bytea NOT NULL CHECK (octet_length(intent_hash) = 32),
    core_resource_id bigint NOT NULL CHECK (core_resource_id > 0),
    core_revision_id bigint NOT NULL CHECK (core_revision_id > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER core_reprocess_intents_immutable
    BEFORE UPDATE OR DELETE ON core_reprocess_intents
    FOR EACH ROW EXECUTE FUNCTION core_execution_snapshot_immutable();
