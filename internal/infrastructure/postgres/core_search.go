package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// CoreSearchRow represents one owner-scoped native candidate vector row retrieved
// from PostgreSQL before live Core authorization filtering.
type CoreSearchRow struct {
	Source                    federation.NativeMediaSource
	Distance                  float64
	ProducerProfileResourceID int64
	ProducerProfileRevisionID int64
	SnapshotSummary           string
}

// CompatKeyFunc derives the vector-space compatibility identity for a producer
// Core execution snapshot and representation. Returning ok=false excludes the
// producer from reuse (never force-relabeling unknown metadata).
type CompatKeyFunc func(representation string, snap federation.ExecutionSnapshot) (string, bool)

// CoreSearchStore executes bounded, owner-scoped native pgvector retrieval
// restricted to verified compatible producer snapshots.
type CoreSearchStore struct {
	pool      *pgxpool.Pool
	compatKey CompatKeyFunc
}

func NewCoreSearchStore(pool *pgxpool.Pool, compatKey CompatKeyFunc) *CoreSearchStore {
	if pool == nil || compatKey == nil {
		return nil
	}
	return &CoreSearchStore{pool: pool, compatKey: compatKey}
}

func (s *CoreSearchStore) compatibleProducerRevisions(ctx context.Context, owner, compatKey, representation string) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT cs.core_revision_id, cs.snapshot_json
		FROM core_execution_snapshots cs
		JOIN jobs j ON j.id::text = cs.job_id
		JOIN assets a ON a.id = j.asset_id
		WHERE a.owner_principal = $1
		  AND a.source_type = 'core_native'
		  AND a.lifecycle = 'active'
		LIMIT 256`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var matched []int64
	for rows.Next() {
		var revID int64
		var raw []byte
		if err := rows.Scan(&revID, &raw); err != nil {
			return nil, err
		}
		var snap federation.ExecutionSnapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			continue
		}
		if key, ok := s.compatKey(representation, snap); ok && key == compatKey {
			matched = append(matched, revID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return matched, nil
}

func pgVectorLiteral(vec []float32) (string, error) {
	if len(vec) == 0 {
		return "", jobs.ErrInvalidVector
	}
	var b strings.Builder
	b.Grow(len(vec)*10 + 2)
	b.WriteByte('[')
	for i, v := range vec {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return "", jobs.ErrInvalidVector
		}
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(v), 'f', -1, 32))
	}
	b.WriteByte(']')
	return b.String(), nil
}

func (s *CoreSearchStore) SearchByStoredPost(ctx context.Context, owner string, origin federation.NativeMediaSource, compatKey, representation string, limit int) ([]CoreSearchRow, bool, error) {
	if !nativeOwner.MatchString(owner) || origin.Validate() != nil || compatKey == "" || limit < 1 {
		return nil, false, jobs.ErrInvalidArgument
	}
	if limit > federation.NativeSimilarityScanLimit {
		limit = federation.NativeSimilarityScanLimit
	}
	revs, err := s.compatibleProducerRevisions(ctx, owner, compatKey, representation)
	if err != nil {
		return nil, false, err
	}
	if len(revs) == 0 {
		return nil, false, federation.ErrNativeVectorMissing
	}

	rows, err := s.pool.Query(ctx, `
		WITH eligible AS (
			SELECT DISTINCT ON (a.id)
				a.id AS asset_id, l.post_id, l.ingestion_id, l.media_revision,
				r.sha256, l.md5, r.size_bytes, l.content_type, l.verified_at,
				ev.embedding, cs.core_resource_id, cs.core_revision_id,
				COALESCE((SELECT sn.content->>'caption' FROM semantic_snapshots sn
				          WHERE sn.asset_id = a.id AND sn.asset_revision = r.revision
				          ORDER BY sn.snapshot_version DESC LIMIT 1), '') AS summary
			FROM embedding_vectors ev
			JOIN assets a ON a.id = ev.asset_id
			JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = ev.asset_revision
			JOIN core_native_media_links l ON l.asset_id = a.id AND l.asset_revision = r.revision
			JOIN analysis_source_digests d ON d.asset_id = a.id AND d.asset_revision = r.revision AND d.source_sha256 = r.sha256
			LEFT JOIN semantic_snapshots ss ON ss.id = ev.semantic_snapshot_id AND ss.asset_id = a.id AND ss.asset_revision = r.revision AND ss.source_sha256 = r.sha256
			LEFT JOIN artifacts ar ON ar.id = ev.artifact_id AND ar.asset_id = a.id AND ar.asset_revision = r.revision AND ar.source_sha256 = r.sha256
			JOIN jobs j ON j.id = ev.job_id AND j.asset_id = a.id AND j.asset_revision = r.revision AND j.asset_generation = a.generation AND j.principal = a.owner_principal
			JOIN core_execution_snapshots cs ON cs.job_id = j.id::text AND cs.core_revision_id = ANY($3::bigint[])
			WHERE ev.lifecycle = 'active'
			  AND (($4::text = 'embedding' AND `+nativeWholeVectorPredicate+`)
			    OR ($4::text IN ('semantic', 'affective') AND ev.input_scope = 'text'
			        AND ev.text_kind = 'snapshot' AND ev.artifact_id IS NULL AND ss.id IS NOT NULL
			        AND ss.id = (SELECT sn.id FROM semantic_snapshots sn WHERE sn.asset_id = a.id AND sn.asset_revision = r.revision ORDER BY sn.snapshot_version DESC LIMIT 1))
			    OR ($4::text = 'region_embedding' AND ev.artifact_id IS NOT NULL AND ar.id IS NOT NULL))
			  AND a.owner_principal = $1 AND a.source_type = 'core_native' AND a.lifecycle = 'active'
			  AND r.lifecycle = 'active' AND a.current_revision = r.revision AND ev.source_sha256 = r.sha256 AND d.source_kind = 'core_native'
			  AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND (i.quarantined OR i.status <> 'active'))
			  AND NOT EXISTS (SELECT 1 FROM deletion_intents di WHERE di.asset_id = a.id AND di.state = 'requested')
			ORDER BY a.id, ev.created_at DESC, ev.id DESC
		), origin AS (
			SELECT * FROM eligible WHERE post_id = $2 AND sha256 = $5
		)
		SELECT e.post_id = origin.post_id AS self,
		       e.post_id, e.ingestion_id::text, e.media_revision, e.sha256,
		       e.md5, e.size_bytes, e.content_type, e.verified_at,
		       CASE WHEN e.post_id = origin.post_id THEN 0::float8 ELSE (e.embedding <=> origin.embedding)::float8 END AS distance,
		       e.core_resource_id, e.core_revision_id, e.summary
		FROM eligible e CROSS JOIN origin
		ORDER BY self DESC, distance, e.post_id
		LIMIT $6`,
		owner, origin.PostID, revs, representation, mustNativeDigest(origin.SHA256), limit+2,
	)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	foundOrigin := false
	out := make([]CoreSearchRow, 0, limit+1)
	for rows.Next() {
		var self bool
		var digest []byte
		row := CoreSearchRow{Source: federation.NativeMediaSource{SchemaVersion: 1}}
		x := &row.Source
		if err := rows.Scan(
			&self, &x.PostID, &x.IngestionID, &x.MediaRevision, &digest,
			&x.MD5, &x.FileSize, &x.ContentType, &x.VerifiedAt,
			&row.Distance, &row.ProducerProfileResourceID, &row.ProducerProfileRevisionID, &row.SnapshotSummary,
		); err != nil {
			return nil, false, err
		}
		x.SHA256 = hex.EncodeToString(digest)
		if x.Validate() != nil {
			return nil, false, jobs.ErrConflict
		}
		if self {
			if foundOrigin || !x.Same(origin) {
				return nil, false, jobs.ErrInputInvalidated
			}
			foundOrigin = true
			continue
		}
		if math.IsNaN(row.Distance) || math.IsInf(row.Distance, 0) {
			return nil, false, jobs.ErrInvalidVector
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if !foundOrigin {
		return nil, false, federation.ErrNativeVectorMissing
	}
	more := len(out) > limit
	if more {
		out = out[:limit]
	}
	return out, more, nil
}

func (s *CoreSearchStore) SearchByQueryVector(ctx context.Context, owner string, queryVec []float32, compatKey, representation string, limit int) ([]CoreSearchRow, bool, error) {
	if !nativeOwner.MatchString(owner) || compatKey == "" || limit < 1 {
		return nil, false, jobs.ErrInvalidArgument
	}
	if limit > federation.NativeSimilarityScanLimit {
		limit = federation.NativeSimilarityScanLimit
	}
	vecLit, err := pgVectorLiteral(queryVec)
	if err != nil {
		return nil, false, err
	}
	revs, err := s.compatibleProducerRevisions(ctx, owner, compatKey, representation)
	if err != nil {
		return nil, false, err
	}
	if len(revs) == 0 {
		return []CoreSearchRow{}, false, nil
	}

	rows, err := s.pool.Query(ctx, `
		WITH eligible AS (
			SELECT DISTINCT ON (a.id)
				a.id AS asset_id, l.post_id, l.ingestion_id, l.media_revision,
				r.sha256, l.md5, r.size_bytes, l.content_type, l.verified_at,
				ev.embedding, cs.core_resource_id, cs.core_revision_id,
				COALESCE((SELECT sn.content->>'caption' FROM semantic_snapshots sn
				          WHERE sn.asset_id = a.id AND sn.asset_revision = r.revision
				          ORDER BY sn.snapshot_version DESC LIMIT 1), '') AS summary
			FROM embedding_vectors ev
			JOIN assets a ON a.id = ev.asset_id
			JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = ev.asset_revision
			JOIN core_native_media_links l ON l.asset_id = a.id AND l.asset_revision = r.revision
			JOIN analysis_source_digests d ON d.asset_id = a.id AND d.asset_revision = r.revision AND d.source_sha256 = r.sha256
			LEFT JOIN semantic_snapshots ss ON ss.id = ev.semantic_snapshot_id AND ss.asset_id = a.id AND ss.asset_revision = r.revision AND ss.source_sha256 = r.sha256
			LEFT JOIN artifacts ar ON ar.id = ev.artifact_id AND ar.asset_id = a.id AND ar.asset_revision = r.revision AND ar.source_sha256 = r.sha256
			JOIN jobs j ON j.id = ev.job_id AND j.asset_id = a.id AND j.asset_revision = r.revision AND j.asset_generation = a.generation AND j.principal = a.owner_principal
			JOIN core_execution_snapshots cs ON cs.job_id = j.id::text AND cs.core_revision_id = ANY($2::bigint[])
			WHERE ev.lifecycle = 'active'
			  AND (($3::text = 'embedding' AND `+nativeWholeVectorPredicate+`)
			    OR ($3::text IN ('semantic', 'affective') AND ev.input_scope = 'text'
			        AND ev.text_kind = 'snapshot' AND ev.artifact_id IS NULL AND ss.id IS NOT NULL
			        AND ss.id = (SELECT sn.id FROM semantic_snapshots sn WHERE sn.asset_id = a.id AND sn.asset_revision = r.revision ORDER BY sn.snapshot_version DESC LIMIT 1))
			    OR ($3::text = 'region_embedding' AND ev.artifact_id IS NOT NULL AND ar.id IS NOT NULL))
			  AND a.owner_principal = $1 AND a.source_type = 'core_native' AND a.lifecycle = 'active'
			  AND r.lifecycle = 'active' AND a.current_revision = r.revision AND ev.source_sha256 = r.sha256 AND d.source_kind = 'core_native'
			  AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND (i.quarantined OR i.status <> 'active'))
			  AND NOT EXISTS (SELECT 1 FROM deletion_intents di WHERE di.asset_id = a.id AND di.state = 'requested')
			ORDER BY a.id, ev.created_at DESC, ev.id DESC
		)
		SELECT e.post_id, e.ingestion_id::text, e.media_revision, e.sha256,
		       e.md5, e.size_bytes, e.content_type, e.verified_at,
		       (e.embedding <=> $4::vector)::float8 AS distance,
		       e.core_resource_id, e.core_revision_id, e.summary
		FROM eligible e
		ORDER BY distance, e.post_id
		LIMIT $5`,
		owner, revs, representation, vecLit, limit+1,
	)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	out := make([]CoreSearchRow, 0, limit+1)
	for rows.Next() {
		var digest []byte
		row := CoreSearchRow{Source: federation.NativeMediaSource{SchemaVersion: 1}}
		x := &row.Source
		if err := rows.Scan(
			&x.PostID, &x.IngestionID, &x.MediaRevision, &digest,
			&x.MD5, &x.FileSize, &x.ContentType, &x.VerifiedAt,
			&row.Distance, &row.ProducerProfileResourceID, &row.ProducerProfileRevisionID, &row.SnapshotSummary,
		); err != nil {
			return nil, false, err
		}
		x.SHA256 = hex.EncodeToString(digest)
		if x.Validate() != nil {
			return nil, false, jobs.ErrConflict
		}
		if math.IsNaN(row.Distance) || math.IsInf(row.Distance, 0) {
			return nil, false, jobs.ErrInvalidVector
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	more := len(out) > limit
	if more {
		out = out[:limit]
	}
	return out, more, nil
}

// CoreSearchTask represents one durable worker-mediated search inference task.
type CoreSearchTask struct {
	ID            string
	Owner         string
	SnapshotJobID string
	Kind          string // embed_text | embed_image | rerank
	BindingRole   string
	PayloadJSON   []byte
	State         string
	ResultJSON    []byte
	ErrorCode     string
	ErrorMessage  string
	ExpiresAt     time.Time
}

// CoreSearchTaskStore coordinates durable search inference tasks between the
// writer-only API process and the reader-only worker-embedding process.
type CoreSearchTaskStore struct {
	pool *pgxpool.Pool
}

func NewCoreSearchTaskStore(pool *pgxpool.Pool) *CoreSearchTaskStore {
	if pool == nil {
		return nil
	}
	return &CoreSearchTaskStore{pool: pool}
}

func (s *CoreSearchTaskStore) Enqueue(ctx context.Context, owner, snapshotJobID, kind, bindingRole string, payload []byte, ttl time.Duration) (string, error) {
	if ttl <= 0 {
		ttl = 20 * time.Second
	}
	var id string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO core_search_tasks (owner_principal, snapshot_job_id, kind, binding_role, payload_json, expires_at)
		VALUES ($1, $2, $3, $4, $5::jsonb, now() + ($6::double precision * interval '1 second'))
		RETURNING id::text`,
		owner, snapshotJobID, kind, bindingRole, string(payload), ttl.Seconds(),
	).Scan(&id)
	return id, err
}

func (s *CoreSearchTaskStore) Get(ctx context.Context, id string) (CoreSearchTask, error) {
	var t CoreSearchTask
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, owner_principal, snapshot_job_id, kind, binding_role,
		       payload_json, state, result_json, error_code, error_message, expires_at
		FROM core_search_tasks
		WHERE id = $1::uuid`, id,
	).Scan(
		&t.ID, &t.Owner, &t.SnapshotJobID, &t.Kind, &t.BindingRole,
		&t.PayloadJSON, &t.State, &t.ResultJSON, &t.ErrorCode, &t.ErrorMessage, &t.ExpiresAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return CoreSearchTask{}, jobs.ErrNotFound
	}
	return t, err
}

// ClaimNext atomically claims one non-expired pending search task and releases
// the DB lock immediately before any provider HTTP call occurs.
func (s *CoreSearchTaskStore) ClaimNext(ctx context.Context) (CoreSearchTask, bool, error) {
	var t CoreSearchTask
	err := s.pool.QueryRow(ctx, `
		WITH next_task AS (
			SELECT id FROM core_search_tasks
			WHERE state = 'pending' AND expires_at > now()
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE core_search_tasks c
		SET state = 'running', updated_at = now()
		FROM next_task
		WHERE c.id = next_task.id
		RETURNING c.id::text, c.owner_principal, c.snapshot_job_id, c.kind, c.binding_role,
		          c.payload_json, c.state, c.result_json, c.error_code, c.error_message, c.expires_at`,
	).Scan(
		&t.ID, &t.Owner, &t.SnapshotJobID, &t.Kind, &t.BindingRole,
		&t.PayloadJSON, &t.State, &t.ResultJSON, &t.ErrorCode, &t.ErrorMessage, &t.ExpiresAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return CoreSearchTask{}, false, nil
	}
	if err != nil {
		return CoreSearchTask{}, false, err
	}
	return t, true, nil
}

func (s *CoreSearchTaskStore) Complete(ctx context.Context, id string, resultJSON []byte) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE core_search_tasks
		SET state = 'succeeded', result_json = $2::jsonb, updated_at = now()
		WHERE id = $1::uuid AND state = 'running'`, id, string(resultJSON))
	return err
}

func (s *CoreSearchTaskStore) Fail(ctx context.Context, id, code, message string) error {
	if len(message) > 512 {
		message = message[:512]
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE core_search_tasks
		SET state = 'failed', error_code = $2, error_message = $3, updated_at = now()
		WHERE id = $1::uuid AND state IN ('pending', 'running')`, id, code, message)
	return err
}

// Wait polls for task completion without holding any DB transaction or lock.
func (s *CoreSearchTaskStore) Wait(ctx context.Context, id string, pollInterval time.Duration) (CoreSearchTask, error) {
	if pollInterval <= 0 {
		pollInterval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		t, err := s.Get(ctx, id)
		if err != nil {
			return CoreSearchTask{}, err
		}
		if t.State == "succeeded" || t.State == "failed" {
			return t, nil
		}
		if time.Now().After(t.ExpiresAt) {
			return CoreSearchTask{}, fmt.Errorf("%w: search worker task timed out", federation.ErrCoreUnavailable)
		}
		select {
		case <-ctx.Done():
			return CoreSearchTask{}, ctx.Err()
		case <-ticker.C:
		}
	}
}
