-- 0048_core_execution_snapshots: durable, immutable Core execution snapshots,
-- redemption attempt audit ledger, and non-destructive legacy local registry
-- lineage mapping.
--
-- Preserves all historical tables and immutability triggers from 0001..0047.
-- Provider secret bytes must NEVER be persisted in snapshot_json or audit rows.

CREATE TABLE core_execution_snapshots (
    job_id              text        PRIMARY KEY CHECK (job_id ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    core_resource_id    bigint      NOT NULL CHECK (core_resource_id > 0),
    core_revision_id    bigint      NOT NULL CHECK (core_revision_id > 0),
    snapshot_id         text        NOT NULL CHECK (snapshot_id ~ '^sha256:[a-f0-9]{64}$'),
    subject_issuer      text        NOT NULL CHECK (octet_length(subject_issuer) BETWEEN 1 AND 512),
    subject_id          text        NOT NULL CHECK (octet_length(subject_id) BETWEEN 1 AND 256),
    grant_jti           text        NOT NULL UNIQUE CHECK (octet_length(grant_jti) BETWEEN 1 AND 128),
    workload_identity   text        NOT NULL CHECK (octet_length(workload_identity) BETWEEN 1 AND 256),
    snapshot_json       jsonb       NOT NULL CHECK (octet_length(snapshot_json::text) <= 262144),
    created_at          timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX core_execution_snapshots_resource_rev_idx
    ON core_execution_snapshots (core_resource_id, core_revision_id);

CREATE INDEX core_execution_snapshots_subject_idx
    ON core_execution_snapshots (subject_issuer, subject_id, created_at DESC);

CREATE FUNCTION core_execution_snapshot_immutable() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'core execution snapshots are immutable once committed'
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

CREATE TRIGGER core_execution_snapshots_immutable
    BEFORE UPDATE OR DELETE ON core_execution_snapshots
    FOR EACH ROW EXECUTE FUNCTION core_execution_snapshot_immutable();

-- Durable audit ledger of every execution-grant redemption attempt.
-- Records pending, succeeded, ambiguous (timeout/network), replay_409_unverified
-- (409 without local receipt), reconciled_existing, revision_changed, and failed.
CREATE TABLE core_redemption_attempts (
    id                  bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id              text        NOT NULL CHECK (job_id ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    core_resource_id    bigint      NOT NULL CHECK (core_resource_id > 0),
    core_revision_id    bigint      NOT NULL CHECK (core_revision_id > 0),
    grant_jti           text        NOT NULL UNIQUE CHECK (octet_length(grant_jti) BETWEEN 1 AND 128),
    subject_issuer      text        NOT NULL CHECK (octet_length(subject_issuer) BETWEEN 1 AND 512),
    subject_id          text        NOT NULL CHECK (octet_length(subject_id) BETWEEN 1 AND 256),
    state               text        NOT NULL CHECK (state IN (
                            'pending',
                            'succeeded',
                            'ambiguous',
                            'replay_409_unverified',
                            'reconciled_existing',
                            'revision_changed',
                            'failed'
                        )),
    snapshot_id         text        NOT NULL DEFAULT '' CHECK (snapshot_id = '' OR snapshot_id ~ '^sha256:[a-f0-9]{64}$'),
    http_status         integer     NOT NULL DEFAULT 0 CHECK (http_status BETWEEN 0 AND 599),
    error_code          text        NOT NULL DEFAULT '' CHECK (octet_length(error_code) <= 128),
    created_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX core_redemption_attempts_job_idx
    ON core_redemption_attempts (job_id, id DESC);

CREATE FUNCTION core_redemption_attempt_no_delete() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'core redemption attempt audit rows cannot be deleted'
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

CREATE TRIGGER core_redemption_attempts_no_delete
    BEFORE DELETE ON core_redemption_attempts
    FOR EACH ROW EXECUTE FUNCTION core_redemption_attempt_no_delete();

-- Non-destructive migration lineage table mapping historical local Managed AI
-- registry revisions (0037..0047) to their migrated Core resource/revision IDs
-- so historical job pins, vector spaces, and release lineage remain intact.
CREATE TABLE ai_registry_core_migration_map (
    legacy_kind                 text        NOT NULL CHECK (legacy_kind IN ('connections','models','profiles','strategies')),
    legacy_id                   text        NOT NULL,
    legacy_revision             bigint      NOT NULL CHECK (legacy_revision > 0),
    core_kind                   text        NOT NULL CHECK (core_kind IN ('connection','model','profile','strategy')),
    core_resource_id            bigint      NOT NULL CHECK (core_resource_id > 0),
    core_revision_id            bigint      NOT NULL CHECK (core_revision_id > 0),
    legacy_execution_profile_id text        REFERENCES provider_profiles(id),
    migrated_by                 text        NOT NULL CHECK (octet_length(migrated_by) BETWEEN 1 AND 128),
    migrated_at                 timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (legacy_kind, legacy_id, legacy_revision),
    UNIQUE (core_kind, core_resource_id, core_revision_id),
    FOREIGN KEY (legacy_kind, legacy_id, legacy_revision)
        REFERENCES ai_registry_draft_versions (kind, id, revision)
);
