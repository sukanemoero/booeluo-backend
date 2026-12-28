-- Both native Core and legacy Booru analysis results retain relational
-- provenance. Existing transformed originals keep their stored (not upload)
-- digest. Never manufacture a Booru storage or upload receipt for Core.
ALTER TABLE asset_revisions ADD CONSTRAINT asset_revisions_analysis_digest_key UNIQUE (asset_id, revision, sha256);
ALTER TABLE core_native_media_links ADD CONSTRAINT core_native_media_links_revision_key UNIQUE (asset_id, asset_revision);

CREATE TABLE analysis_source_digests (
    asset_id uuid NOT NULL,
    asset_revision integer NOT NULL,
    source_sha256 bytea NOT NULL CHECK (octet_length(source_sha256)=32),
    source_kind text NOT NULL CHECK (source_kind IN ('legacy','core_native')),
    legacy_sha256 bytea GENERATED ALWAYS AS (CASE WHEN source_kind='legacy' THEN source_sha256 END) STORED,
    native_sha256 bytea GENERATED ALWAYS AS (CASE WHEN source_kind='core_native' THEN source_sha256 END) STORED,
    native_asset_id uuid GENERATED ALWAYS AS (CASE WHEN source_kind='core_native' THEN asset_id END) STORED,
    PRIMARY KEY (asset_id,asset_revision,source_sha256),
    CONSTRAINT analysis_source_legacy_fkey FOREIGN KEY(asset_id,asset_revision,legacy_sha256)
        REFERENCES asset_storage(asset_id,asset_revision,stored_sha256),
    CONSTRAINT analysis_source_native_link_fkey FOREIGN KEY(native_asset_id,asset_revision)
        REFERENCES core_native_media_links(asset_id,asset_revision),
    CONSTRAINT analysis_source_native_digest_fkey FOREIGN KEY(asset_id,asset_revision,native_sha256)
        REFERENCES asset_revisions(asset_id,revision,sha256)
);

-- Only create provenance anchors when a result actually references the
-- digest. This preserves the legacy lifecycle of unreferenced storage rows.
CREATE FUNCTION ensure_analysis_source_digest() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    row_data jsonb := to_jsonb(NEW);
    aid uuid := (row_data->>'asset_id')::uuid;
    rev integer := (row_data->>TG_ARGV[0])::integer;
    digest bytea := (row_data->>'source_sha256')::bytea;
    kind text;
BEGIN
    IF aid IS NULL OR rev IS NULL OR digest IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT CASE WHEN source_type='core_native' THEN 'core_native' ELSE 'legacy' END
        INTO kind FROM assets WHERE id=aid;
    IF NOT FOUND THEN
        RAISE foreign_key_violation USING MESSAGE='analysis asset not found',
            CONSTRAINT='analysis_source_legacy_fkey';
    END IF;
    INSERT INTO analysis_source_digests(asset_id,asset_revision,source_sha256,source_kind)
        VALUES(aid,rev,digest,kind) ON CONFLICT DO NOTHING;
    RETURN NEW;
END $$;

-- Repoint only result types supported by the native execution path.
-- Retain the names of all existing constraints and their domain mappings.
DO $$
DECLARE
    tbl text;
    rev_col text;
    fk_name text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['artifacts','image_measurements','embedding_vectors','observations','semantic_snapshots','image_fingerprints']
    LOOP
        rev_col := CASE WHEN tbl='image_fingerprints' THEN 'revision' ELSE 'asset_revision' END;
        SELECT conname INTO STRICT fk_name FROM pg_constraint
            WHERE conrelid=tbl::regclass AND confrelid='asset_storage'::regclass
                AND contype='f' AND cardinality(conkey)=3;
        EXECUTE format('INSERT INTO analysis_source_digests(asset_id,asset_revision,source_sha256,source_kind)
            SELECT DISTINCT asset_id,%I,source_sha256,''legacy'' FROM %I
            WHERE asset_id IS NOT NULL AND %I IS NOT NULL AND source_sha256 IS NOT NULL ON CONFLICT DO NOTHING',
            rev_col,tbl,rev_col);
        EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I',tbl,fk_name);
        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I FOREIGN KEY(asset_id,%I,source_sha256)
            REFERENCES analysis_source_digests(asset_id,asset_revision,source_sha256)',tbl,fk_name,rev_col);
        EXECUTE format('CREATE TRIGGER analysis_source_digest BEFORE INSERT OR UPDATE OF asset_id,%I,source_sha256
            ON %I FOR EACH ROW EXECUTE FUNCTION ensure_analysis_source_digest(%L)',rev_col,tbl,rev_col);
    END LOOP;
END $$;
