-- Identity only: Core retains original bytes. Never manufacture a
-- staged_upload, upload operation, storage receipt, or runnable job.
ALTER TABLE assets DROP CONSTRAINT assets_source_type_check;
ALTER TABLE assets ADD CONSTRAINT assets_source_type_check
    CHECK (source_type IN ('fixture','staged_mock','staged_upload','core_native'));
ALTER TABLE assets DROP CONSTRAINT assets_owner_principal_check;
ALTER TABLE assets ADD CONSTRAINT assets_owner_principal_check CHECK (
    (source_type <> 'core_native' AND
      (owner_principal IS NULL OR (source_type IN ('staged_mock','staged_upload') AND owner_principal ~ '^[!-~]{1,128}$')))
    OR (source_type = 'core_native' AND owner_principal IS NOT NULL AND owner_principal ~ '^oidc:[0-9a-f]{64}$')
);

CREATE TABLE core_native_media_links (
    post_id bigint PRIMARY KEY CHECK(post_id > 0),
    ingestion_id uuid NOT NULL UNIQUE,
    asset_id uuid NOT NULL UNIQUE,
    asset_revision integer NOT NULL CHECK(asset_revision=1),
    media_revision integer NOT NULL CHECK(media_revision=1),
    md5 text NOT NULL CHECK(md5 ~ '^[0-9a-f]{32}$'),
    content_type text NOT NULL CHECK(content_type IN ('image/jpeg','image/png','image/gif','image/webp')),
    verified_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(asset_id,asset_revision) REFERENCES asset_revisions(asset_id,revision)
);
CREATE TRIGGER core_native_media_links_immutable
    BEFORE UPDATE OR DELETE ON core_native_media_links
    FOR EACH ROW EXECUTE FUNCTION core_execution_snapshot_immutable();
