-- C06 decisions affect only the caller's view of the version they saw.
CREATE TABLE duplicate_group_resolutions (
    principal  text    NOT NULL CHECK (length(principal) BETWEEN 1 AND 128),
    admin_view boolean NOT NULL,
    instance   text    REFERENCES booru_instances(id), -- NULL only for owner-scoped Core links
    group_id   uuid    NOT NULL,
    version    text    NOT NULL CHECK (version ~ '^[0-9a-f]{64}$'),
    resolution text    NOT NULL CHECK (resolution IN ('keep_all', 'versions', 'dismiss')),
    CHECK (instance IS NOT NULL OR NOT admin_view),
    UNIQUE NULLS NOT DISTINCT (principal, admin_view, instance, group_id)
);

CREATE INDEX asset_storage_duplicate_scope_idx
    ON asset_storage (booru_instance_id, asset_id, asset_revision) WHERE state = 'stored';
