package postgres

import (
	"context"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// Local descriptors are candidates only: the API must intersect these with
// fresh Core batch reads. Never widen this owner predicate for administrators.
const nativeDuplicateInputs = `
    FROM core_native_media_links l
    JOIN assets a ON a.id = l.asset_id AND a.current_revision = l.asset_revision
    JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = l.asset_revision
    WHERE a.source_type = 'core_native' AND a.lifecycle = 'active' AND r.lifecycle = 'active'
      AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND (i.quarantined OR i.status <> 'active'))
      AND NOT EXISTS (SELECT 1 FROM deletion_intents d WHERE d.asset_id = a.id AND d.state = 'requested')`

func (s *ViewStore) NativeDuplicateSources(ctx context.Context, owner string) (map[int64]federation.NativeMediaLink, error) {
	if !nativeOwner.MatchString(owner) {
		return nil, jobs.ErrInvalidArgument
	}
	rows, err := s.pool.Query(ctx, `SELECT l.asset_id::text, l.asset_revision, l.post_id, l.ingestion_id::text, l.media_revision,
		encode(r.sha256, 'hex'), l.md5, r.size_bytes, l.content_type, l.verified_at `+nativeDuplicateInputs+`
		AND a.owner_principal = $1 ORDER BY l.post_id`, owner)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	return collectNativeSources(rows)
}

// Profile permissions are checked once per distinct pin, never per image.
func (s *ViewStore) DuplicateProfilePins(ctx context.Context, owner string, ids []string) ([][2]int64, error) {
	if !nativeOwner.MatchString(owner) {
		return nil, jobs.ErrInvalidArgument
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT cs.core_resource_id, cs.core_revision_id
		FROM embedding_vectors ev JOIN jobs j ON j.id = ev.job_id
		JOIN core_execution_snapshots cs ON cs.job_id = j.id::text
		WHERE ev.asset_id = ANY($1::uuid[]) AND j.principal = $2 AND ev.lifecycle = 'active'
		AND ev.input_scope = 'full' ORDER BY 1, 2 LIMIT 17`, ids, owner)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var pins [][2]int64
	for rows.Next() {
		var pin [2]int64
		if err := rows.Scan(&pin[0], &pin[1]); err != nil {
			return nil, mapErr(err)
		}
		pins = append(pins, pin)
	}
	return pins, mapErr(rows.Err())
}

// Core links are immutable. Check current lifecycle and digest again inside
// the decision statement. Only compare whole images in the same live space.
const nativeDuplicatesSQL = `WITH visible AS MATERIALIZED (
    SELECT a.id, r.revision, a.generation, r.sha256 AS digest, r.size_bytes AS size ` + nativeDuplicateInputs + `
      AND a.owner_principal = $4 AND a.id = ANY($2::uuid[])
), docs AS MATERIALIZED (
    SELECT DISTINCT ON (v.id, ev.space_id) v.id, ev.space_id, ev.embedding
    FROM visible v
    JOIN embedding_vectors ev ON ev.asset_id=v.id AND ev.asset_revision=v.revision AND ev.source_sha256=v.digest
    JOIN vector_spaces vs ON vs.id=ev.space_id AND vs.metric='cosine'
    JOIN analysis_source_digests d ON d.asset_id=v.id AND d.asset_revision=v.revision AND d.source_sha256=v.digest AND d.source_kind='core_native'
    JOIN artifacts ar ON ar.id=ev.artifact_id AND ar.asset_id=v.id AND ar.asset_revision=v.revision AND ar.source_sha256=v.digest
    JOIN jobs j ON j.id=ev.job_id AND j.asset_id=v.id AND j.asset_revision=v.revision AND j.asset_generation=v.generation AND j.principal=$4
    JOIN core_execution_snapshots cs ON cs.job_id=j.id::text
    JOIN provider_profiles pp ON pp.id=ev.profile_id
    WHERE ev.lifecycle='active' AND ev.space_id=ev.profile_id AND ev.space_id=ANY($3::text[])
      AND pp.params::jsonb->>'core_binding_role'='embedding'
      AND pp.params::jsonb->>'core_root_resource_id'=cs.core_resource_id::text
      AND pp.params::jsonb->>'core_root_revision_id'=cs.core_revision_id::text
      AND ` + nativeWholeVectorPredicate + `
    ORDER BY v.id, ev.space_id, ev.created_at DESC, ev.id DESC
), pairs AS (
    SELECT DISTINCT a.id AS first_id, b.id AS second_id FROM docs a
    JOIN docs b ON a.space_id=b.space_id AND a.id < b.id
    WHERE (a.embedding <=> b.embedding) BETWEEN 0 AND 0.10
)` + duplicateVersionsSQL

func (s *ViewStore) NativeDuplicateGroups(ctx context.Context, owner string, ids, profiles []string, after string, fetch int) ([]views.DuplicateGroup, error) {
	if !nativeOwner.MatchString(owner) || fetch < 1 || fetch > 101 || (after != "" && !corecontent.ValidUUID(after)) {
		return nil, jobs.ErrInvalidArgument
	}
	return s.listGroups(ctx, nativeDuplicatesSQL, "", ids, profiles, owner, false, after, fetch)
}

func (s *ViewStore) ResolveNativeDuplicateGroup(ctx context.Context, owner string, ids, profiles []string, id, version string, resolution views.DuplicateResolution) error {
	if !nativeOwner.MatchString(owner) || !resolution.Valid() || version == "" || !jobs.ValidTraceID(id) {
		return jobs.ErrInvalidArgument
	}
	return s.resolveGroup(ctx, nativeDuplicatesSQL, "", ids, profiles, owner, false, id, version, resolution)
}
