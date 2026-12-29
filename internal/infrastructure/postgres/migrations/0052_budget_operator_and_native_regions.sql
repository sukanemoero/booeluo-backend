-- Operator budget governance (daily cap + actor attribution), durable
-- non-secret credential operation receipts, and native Core provenance for
-- region_sets and comparison_runs without fabricating legacy storage rows.

ALTER TABLE budget_accounts
    ADD COLUMN IF NOT EXISTS daily_cap_usd numeric(14,9) NULL
        CHECK (daily_cap_usd IS NULL OR daily_cap_usd >= 0);

ALTER TABLE budget_account_events
    ADD COLUMN IF NOT EXISTS actor_subject text NOT NULL DEFAULT 'system',
    ADD COLUMN IF NOT EXISTS reason text NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS core_credential_operations (
    operation_id text PRIMARY KEY CHECK (length(operation_id) BETWEEN 1 AND 96),
    credential_ref text NOT NULL CHECK (credential_ref ~ '^security:[a-zA-Z0-9_-]{1,96}$'),
    core_resource_id bigint NOT NULL CHECK (core_resource_id >= 1),
    actor_subject text NOT NULL CHECK (length(actor_subject) BETWEEN 1 AND 255),
    status text NOT NULL CHECK (status IN ('pending', 'confirmed', 'unknown')),
    expected_version integer CHECK (expected_version IS NULL OR expected_version >= 0),
    confirmed_version integer CHECK (confirmed_version IS NULL OR confirmed_version >= 1),
    has_api_key boolean NOT NULL DEFAULT false,
    has_custom_ca boolean NOT NULL DEFAULT false,
    has_client_mtls boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_core_credential_operations_ref_created
    ON core_credential_operations (credential_ref, created_at DESC);

-- Helper trigger for tables whose origin columns are named origin_asset_id/origin_revision/origin_sha256.
CREATE OR REPLACE FUNCTION ensure_comparison_source_digest() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind text;
BEGIN
    IF NEW.origin_asset_id IS NULL OR NEW.origin_revision IS NULL OR NEW.origin_sha256 IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT CASE WHEN source_type='core_native' THEN 'core_native' ELSE 'legacy' END
        INTO kind FROM assets WHERE id = NEW.origin_asset_id;
    IF NOT FOUND THEN
        RAISE foreign_key_violation USING MESSAGE='comparison origin asset not found',
            CONSTRAINT='analysis_source_legacy_fkey';
    END IF;
    INSERT INTO analysis_source_digests(asset_id, asset_revision, source_sha256, source_kind)
        VALUES(NEW.origin_asset_id, NEW.origin_revision, NEW.origin_sha256, kind)
        ON CONFLICT DO NOTHING;
    RETURN NEW;
END $$;

DO $$
DECLARE
    fk_name text;
BEGIN
    -- Repoint region_sets(asset_id, asset_revision, source_sha256) to analysis_source_digests.
    SELECT conname INTO fk_name FROM pg_constraint
        WHERE conrelid = 'region_sets'::regclass AND confrelid = 'asset_storage'::regclass
          AND contype = 'f' AND cardinality(conkey) = 3;
    IF fk_name IS NOT NULL THEN
        INSERT INTO analysis_source_digests(asset_id, asset_revision, source_sha256, source_kind)
            SELECT DISTINCT asset_id, asset_revision, source_sha256, 'legacy'
            FROM region_sets
            WHERE asset_id IS NOT NULL AND asset_revision IS NOT NULL AND source_sha256 IS NOT NULL
            ON CONFLICT DO NOTHING;
        EXECUTE format('ALTER TABLE region_sets DROP CONSTRAINT %I', fk_name);
        EXECUTE format('ALTER TABLE region_sets ADD CONSTRAINT %I FOREIGN KEY(asset_id, asset_revision, source_sha256)
            REFERENCES analysis_source_digests(asset_id, asset_revision, source_sha256)', fk_name);
        DROP TRIGGER IF EXISTS analysis_source_digest ON region_sets;
        CREATE TRIGGER analysis_source_digest BEFORE INSERT OR UPDATE OF asset_id, asset_revision, source_sha256
            ON region_sets FOR EACH ROW EXECUTE FUNCTION ensure_analysis_source_digest('asset_revision');
    END IF;

    -- Repoint comparison_runs(origin_asset_id, origin_revision, origin_sha256) to analysis_source_digests.
    SELECT conname INTO fk_name FROM pg_constraint
        WHERE conrelid = 'comparison_runs'::regclass AND confrelid = 'asset_storage'::regclass
          AND contype = 'f' AND cardinality(conkey) = 3;
    IF fk_name IS NOT NULL THEN
        INSERT INTO analysis_source_digests(asset_id, asset_revision, source_sha256, source_kind)
            SELECT DISTINCT origin_asset_id, origin_revision, origin_sha256, 'legacy'
            FROM comparison_runs
            WHERE origin_asset_id IS NOT NULL AND origin_revision IS NOT NULL AND origin_sha256 IS NOT NULL
            ON CONFLICT DO NOTHING;
        EXECUTE format('ALTER TABLE comparison_runs DROP CONSTRAINT %I', fk_name);
        EXECUTE format('ALTER TABLE comparison_runs ADD CONSTRAINT %I FOREIGN KEY(origin_asset_id, origin_revision, origin_sha256)
            REFERENCES analysis_source_digests(asset_id, asset_revision, source_sha256)', fk_name);
        DROP TRIGGER IF EXISTS analysis_source_digest ON comparison_runs;
        CREATE TRIGGER analysis_source_digest BEFORE INSERT OR UPDATE OF origin_asset_id, origin_revision, origin_sha256
            ON comparison_runs FOR EACH ROW EXECUTE FUNCTION ensure_comparison_source_digest();
    END IF;
END $$;
