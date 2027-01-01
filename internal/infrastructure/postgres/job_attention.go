package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// attentionInputSQL applies current input and integrity checks on top of
// job ownership. These jobs can include unverified uploads, so requiring a
// stored image (as the graph does) would hide unresolved storage outcomes.
const attentionInputSQL = `
	JOIN assets a ON a.id = j.asset_id AND a.current_revision = j.asset_revision AND a.generation = j.asset_generation
	JOIN asset_revisions r ON r.asset_id = j.asset_id AND r.revision = j.asset_revision
	WHERE a.lifecycle = 'active' AND r.lifecycle = 'active'
	  AND j.cancel_requested_at IS NULL AND j.state NOT IN ('canceled', 'superseded')
	  AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND (i.quarantined OR i.status <> 'active'))
	  AND NOT EXISTS (SELECT 1 FROM deletion_intents d WHERE d.asset_id = a.id AND d.state = 'requested')`

// AttentionNativeSources returns owner-local descriptors solely for
// authorization by Core. They are never part of the HTTP response.
func (s *JobStore) AttentionNativeSources(ctx context.Context, q jobs.AttentionQuery) (map[int64]federation.NativeMediaLink, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		WITH eligible AS (
			SELECT DISTINCT j.asset_id, j.asset_revision FROM jobs j `+attentionInputSQL+`
			  AND a.source_type = 'core_native' AND a.owner_principal = $1 AND j.principal = $1
			  AND EXISTS (SELECT 1 FROM job_steps st WHERE st.job_id = j.id AND st.state IN ('failed', 'retry_wait'))
		)
		SELECT l.asset_id::text, l.asset_revision, l.post_id, l.ingestion_id::text, l.media_revision,
		       encode(r.sha256, 'hex'), l.md5, r.size_bytes, l.content_type, l.verified_at
		FROM core_native_media_links l
		JOIN eligible e ON e.asset_id = l.asset_id AND e.asset_revision = l.asset_revision
		JOIN asset_revisions r ON r.asset_id = l.asset_id AND r.revision = l.asset_revision
		WHERE ($2::bigint = 0 OR l.post_id = $2)
		ORDER BY l.post_id`, q.Principal, q.PostID)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	return collectNativeSources(rows)
}

func collectNativeSources(rows pgx.Rows) (map[int64]federation.NativeMediaLink, error) {
	links := make(map[int64]federation.NativeMediaLink)
	for rows.Next() {
		var link federation.NativeMediaLink
		src := &link.Source
		src.SchemaVersion = 1
		if err := rows.Scan(&link.AssetID, &link.AssetRevision, &src.PostID, &src.IngestionID, &src.MediaRevision,
			&src.SHA256, &src.MD5, &src.FileSize, &src.ContentType, &src.VerifiedAt); err != nil {
			return nil, mapErr(err)
		}
		if src.Validate() == nil {
			links[src.PostID] = link
		}
	}
	return links, mapErr(rows.Err())
}

// JobAttention groups the current attention jobs before applying a cursor.
// One statement keeps the total and the page consistent, including at EOF.
func (s *JobStore) JobAttention(ctx context.Context, q jobs.AttentionQuery) ([]jobs.AttentionImage, int64, error) {
	if err := q.Validate(); err != nil {
		return nil, 0, err
	}
	var after *string
	if q.AfterAssetID != "" {
		after = &q.AfterAssetID
	}
	var items []jobs.AttentionImage
	var total int64
	err := s.pool.QueryRow(ctx, `
		WITH visible AS (
			SELECT j.id, j.asset_id, j.asset_revision, j.state, j.retry_count, j.plan_version,
			       CASE WHEN a.source_type = 'core_native' AND l.post_id <= 9007199254740991 THEN l.post_id
			            WHEN a.source_type <> 'core_native' AND bp.external_post_id <= 9007199254740991 THEN bp.external_post_id
			       END AS post_id,
			       s.state AS storage_state, COALESCE(s.staging_released, false) AS staging_released,
			       COALESCE(o.send_count, 0) AS storage_sends
			FROM jobs j
			LEFT JOIN asset_storage s ON s.asset_id = j.asset_id AND s.asset_revision = j.asset_revision
			LEFT JOIN booru_upload_operations o ON o.asset_id = s.asset_id AND o.asset_revision = s.asset_revision
			                                  AND o.booru_instance_id = s.booru_instance_id
			LEFT JOIN booru_posts bp ON bp.id = s.booru_post_id AND bp.booru_instance_id = $3 AND s.state = 'stored'
			                        AND ($2 OR s.provenance = 'created')
			LEFT JOIN core_native_media_links l ON l.asset_id = j.asset_id AND l.asset_revision = j.asset_revision
			`+attentionInputSQL+`
			  AND (
			    (NOT $5 AND a.source_type <> 'core_native' AND ($2 OR (j.principal = $1 AND (a.owner_principal IS NULL OR a.owner_principal = $1)))
			       AND ($4::bigint = 0 OR bp.external_post_id = $4))
			    OR (a.source_type = 'core_native' AND $5 AND a.owner_principal = $1 AND j.principal = $1
			       AND l.asset_id = ANY($6::uuid[]) AND ($4 = 0 OR l.post_id = $4))
			  )
		), step_states AS (
			SELECT v.*,
			       st.uncertain
			         OR (v.plan_version = ANY($11::text[]) AND
			             (v.storage_state IN ('uncertain', 'unresolved') OR
			              (v.storage_state NOT IN ('stored', 'failed') AND v.storage_sends > 0))) AS uncertain,
			       st.approval AND NOT consent.approved AS approval,
			       v.state = 'failed' AND v.retry_count < $12 AND (st.transient OR consent.approved)
			         AND NOT st.retry_blocked
			         AND NOT (v.staging_released AND (st.resets_ingestion OR v.plan_version = $13)) AS retryable
			FROM visible v
			JOIN LATERAL (
				SELECT coalesce(bool_or(s.state IN ('failed', 'retry_wait') AND (
				           s.failure_class = $14 OR s.error_code IN ('booru_uncertain', 'outcome_uncertain') OR
				           EXISTS (SELECT 1 FROM provider_requests pr WHERE pr.step_id = s.id AND pr.attempt = s.attempt
				                     AND pr.fencing_token = s.fencing_token AND pr.state = 'unknown'))), false) AS uncertain,
				       coalesce(bool_or(s.state = 'failed' AND s.error_code = 'transfer_not_approved'), false) AS approval,
				       coalesce(bool_or(s.state = 'failed' AND s.error_category = 'transient'), false) AS transient,
				       coalesce(bool_or(s.state NOT IN ('pending', 'succeeded', 'failed', 'canceled')), false) AS retry_blocked,
				       coalesce(bool_or(s.state = 'failed' AND s.name = $15), false) AS resets_ingestion
				FROM job_steps s WHERE s.job_id = v.id
			) st ON true
			JOIN LATERAL (
				SELECT st.approval AND EXISTS (SELECT 1 FROM asset_transfer_approvals t
					WHERE t.asset_id = v.asset_id AND t.scope = 'external_model' AND t.revoked_at IS NULL) AS approved
			) consent ON true
		), classified AS (
			SELECT asset_id, asset_revision AS revision, post_id, coalesce(uncertain, false) AS uncertain, approval,
			       retryable AND NOT coalesce(uncertain, false) AND NOT approval AS retryable
			FROM step_states
		), grouped AS (
			SELECT asset_id, revision, max(post_id) AS post_id, count(*) AS job_count,
			       array_remove(ARRAY[
			           CASE WHEN bool_or(uncertain) THEN 'uncertain' END,
			           CASE WHEN bool_or(approval) THEN 'approval' END,
			           CASE WHEN bool_or(retryable) THEN 'retryable' END
			       ], NULL) AS reasons
			FROM classified
			WHERE uncertain OR approval OR retryable
			GROUP BY asset_id, revision
		), filtered AS (
			SELECT * FROM grouped WHERE $7::text = '' OR $7 = ANY(reasons)
		), page AS (
			SELECT * FROM filtered
			WHERE $8::uuid IS NULL OR (asset_id, revision) > ($8, $9)
			ORDER BY asset_id, revision LIMIT $10
		)
		SELECT coalesce((SELECT jsonb_agg(page ORDER BY asset_id, revision) FROM page), '[]'::jsonb),
		       (SELECT count(*) FROM filtered)`,
		q.Principal, q.Admin, q.LegacyInstance, q.PostID, q.Native, q.NativeAssetIDs, q.Reason,
		after, q.AfterRevision, q.Limit+1, jobs.StoragePlanVersions(),
		jobs.MaxJobRetries, jobs.P0PlanVersion, jobs.ClassAmbiguousExternalMutation, jobs.P1IngestionStep,
	).Scan(&items, &total)
	return items, total, mapErr(err)
}
