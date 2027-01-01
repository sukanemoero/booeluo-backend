-- Existing proposals start at version 1. Only open proposals may accept
-- refreshed evidence for the same subject; decided evidence stays auditable.
ALTER TABLE review_items ADD COLUMN evidence_version bigint NOT NULL DEFAULT 1;

CREATE OR REPLACE FUNCTION guard_review_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.node_a, NEW.node_b, NEW.asset_id, NEW.asset_revision, NEW.payload, NEW.evidence_version)
        IS DISTINCT FROM
       (OLD.node_a, OLD.node_b, OLD.asset_id, OLD.asset_revision, OLD.payload, OLD.evidence_version)
        AND (OLD.state <> 'open' OR NEW.state <> 'open' OR NEW.evidence_version <> OLD.evidence_version + 1)
    THEN
        RAISE EXCEPTION 'review evidence may only advance while open' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER review_items_evidence_guard
    BEFORE UPDATE ON review_items FOR EACH ROW EXECUTE FUNCTION guard_review_evidence();

CREATE OR REPLACE TRIGGER review_items_identity_no_update
    BEFORE UPDATE ON review_items FOR EACH ROW EXECUTE FUNCTION row_identity_immutable(
        'state', 'decided_by', 'decided_at', 'decision_note',
        'node_a', 'node_b', 'asset_id', 'asset_revision', 'payload', 'evidence_version'
    );

CREATE INDEX review_items_state_created_idx ON review_items (state, created_at, id);
