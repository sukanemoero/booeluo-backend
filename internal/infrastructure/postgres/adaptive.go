package postgres

// Adaptive retrieval reuses the same visibility predicates as exact search.
// It reads Processing-owned observations/snapshots only, not Moebooru DB
// tables. SQL is confined to the infrastructure adapter.
import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

type adaptiveRowKey struct {
	AssetID     string   `json:"asset_id"`
	Revision    int      `json:"revision"`
	SubjectRefs []string `json:"subject_refs,omitempty"`
}

func adaptiveOwner(v knowledge.Viewer) *string {
	if v.Admin {
		return nil
	}
	return &v.Principal
}
func adaptiveKeys(keys []knowledge.AdaptiveInput) (string, error) {
	if len(keys) > knowledge.MaxAdaptiveUnion {
		return "", fmt.Errorf("%w: adaptive union too large", jobs.ErrInvalidArgument)
	}
	rows := make([]adaptiveRowKey, 0, len(keys))
	seen := map[knowledge.RevisionKey]bool{}
	for _, in := range keys {
		if !corecontent.ValidUUID(in.Key.AssetID) || in.Key.Revision < 1 || seen[in.Key] || len(in.SubjectRefs) > 8 {
			return "", fmt.Errorf("%w: invalid adaptive revision key", jobs.ErrInvalidArgument)
		}
		seen[in.Key] = true
		rows = append(rows, adaptiveRowKey{in.Key.AssetID, in.Key.Revision, in.SubjectRefs})
	}
	raw, e := json.Marshal(rows)
	return string(raw), e
}

// adaptiveBestSQL takes one best current document per asset/revision. The
// original exact SQL's metric operator and visibility logic are shared;
// a crowded image cannot consume the whole recall window via its crops.
const adaptiveHitColumns = "embedding_id, input_scope, asset_id, revision, artifact_id, distance, subject_ref, snapshot_id"

func adaptiveBestSQL(base string) string {
	return `SELECT ` + adaptiveHitColumns + ` FROM (SELECT DISTINCT ON (asset_id, revision) ` + adaptiveHitColumns + ` FROM (` + base + `) AS hits (` + adaptiveHitColumns + `) ORDER BY asset_id, revision, distance, embedding_id) best ORDER BY distance, embedding_id`
}
func (s *VectorStore) adaptiveQuery(ctx context.Context, q vectors.Query, v knowledge.Viewer) (string, []any, error) {
	sp, fp, e := s.Space(ctx, q.SpaceID)
	if e != nil {
		return "", nil, e
	}
	if sp.Fingerprint() != fp {
		return "", nil, knowledge.ErrIncompatibleSpace
	}
	if e = q.Validate(sp); e != nil {
		return "", nil, e
	}
	if len(q.Scopes) == 0 {
		return "", nil, fmt.Errorf("%w: adaptive query requires explicit document scope", jobs.ErrInvalidArgument)
	}
	scopes := make([]string, len(q.Scopes))
	for i, sc := range q.Scopes {
		scopes[i] = string(sc)
	}
	var exclude *string
	if q.ExcludeAssetID != "" {
		exclude = &q.ExcludeAssetID
	}
	base := strings.Replace(nearestBaseSQL, "{op}", metricOp[sp.Metric], 1)
	return base, []any{FormatVector(q.Vector), q.SpaceID, scopes, exclude, adaptiveOwner(v)}, nil
}
func collectAdaptiveHits(rows pgx.Rows) ([]vectors.Hit, error) {
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (vectors.Hit, error) {
		var h vectors.Hit
		e := r.Scan(&h.EmbeddingID, &h.Scope, &h.AssetID, &h.Revision, &h.ArtifactID, &h.Distance, &h.SubjectRef, &h.SnapshotID)
		return h, e
	})
}
func (s *VectorStore) AdaptiveNearest(ctx context.Context, q vectors.Query, v knowledge.Viewer, fetch int) ([]vectors.Hit, error) {
	if fetch < 1 || fetch > knowledge.MaxAdaptiveWindow {
		return nil, fmt.Errorf("%w: adaptive recall window", jobs.ErrInvalidArgument)
	}
	base, args, e := s.adaptiveQuery(ctx, q, v)
	if e != nil {
		return nil, e
	}
	rows, e := s.pool.Query(ctx, adaptiveBestSQL(base)+" LIMIT $6", append(args, fetch)...)
	if e != nil {
		return nil, mapVectorErr(e)
	}
	return collectAdaptiveHits(rows)
}
func (s *VectorStore) AdaptiveDistances(ctx context.Context, q vectors.Query, v knowledge.Viewer, keys []knowledge.AdaptiveInput, restrictSubjects bool) ([]vectors.Hit, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	raw, e := adaptiveKeys(keys)
	if e != nil {
		return nil, e
	}
	base, args, e := s.adaptiveQuery(ctx, q, v)
	if e != nil {
		return nil, e
	}
	// A subject constraint restricts this channel's vector to the precise
	// matched subject ref, not the nearest unrelated person in the image.
	base += ` AND EXISTS (SELECT 1 FROM wanted w WHERE w.asset_id=ev.asset_id AND w.revision=ev.asset_revision
	    AND (NOT $7::boolean OR ev.subject_ref = ANY(w.subject_refs)))`
	sql := `WITH wanted AS (SELECT * FROM jsonb_to_recordset($6::jsonb) AS w(asset_id uuid,revision int,subject_refs text[])) ` + adaptiveBestSQL(base)
	rows, e := s.pool.Query(ctx, sql, append(args, raw, restrictSubjects)...)
	if e != nil {
		return nil, mapVectorErr(e)
	}
	return collectAdaptiveHits(rows)
}

// This base is shared by the local evidence and source-tag/subject recall
// branches. The lateral lookup finds the newest snapshot of the exact
// stored content. No snapshot is itself an explicit unknown state.
const adaptiveEvidenceFrom = ` FROM assets a
 JOIN asset_revisions r ON r.asset_id=a.id AND r.revision=a.current_revision
 JOIN asset_storage st ON st.asset_id=a.id AND st.asset_revision=r.revision
 LEFT JOIN LATERAL (SELECT ss.id, ss.content FROM semantic_snapshots ss
   WHERE ss.asset_id=a.id AND ss.asset_revision=r.revision AND ss.source_sha256=st.stored_sha256
   ORDER BY ss.snapshot_version DESC LIMIT 1) snap ON true `
const adaptiveEvidenceVisible = ` WHERE a.lifecycle='active' AND r.lifecycle='active' AND st.state='stored'
 AND ($1::text IS NULL OR a.owner_principal=$1::text)
 AND NOT EXISTS(SELECT 1 FROM asset_integrity qi WHERE qi.asset_id=a.id AND qi.quarantined) `

func (s *RetrievalStore) AdaptiveEvidence(ctx context.Context, v knowledge.Viewer, keys []knowledge.RevisionKey) ([]knowledge.AdaptiveEvidence, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	in := make([]knowledge.AdaptiveInput, len(keys))
	for i, key := range keys {
		in[i].Key = key
	}
	raw, e := adaptiveKeys(in)
	if e != nil {
		return nil, e
	}
	sql := `WITH wanted AS (SELECT * FROM jsonb_to_recordset($2::jsonb) AS w(asset_id uuid,revision int))
 SELECT a.id::text,r.revision,coalesce(snap.id::text,''),coalesce(snap.content::text,'')` + adaptiveEvidenceFrom + ` JOIN wanted w ON w.asset_id=a.id AND w.revision=r.revision ` + adaptiveEvidenceVisible + ` ORDER BY a.id,r.revision`
	rows, e := s.pool.Query(ctx, sql, adaptiveOwner(v), raw)
	if e != nil {
		return nil, mapErr(e)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.AdaptiveEvidence, error) {
		var m knowledge.AdaptiveEvidence
		var raw string
		e := r.Scan(&m.Key.AssetID, &m.Key.Revision, &m.SnapshotID, &raw)
		m.Content = []byte(raw)
		return m, e
	})
}
func collectRevisionKeys(rows pgx.Rows) ([]knowledge.RevisionKey, error) {
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.RevisionKey, error) {
		var k knowledge.RevisionKey
		e := r.Scan(&k.AssetID, &k.Revision)
		return k, e
	})
}
func (s *RetrievalStore) AdaptiveRecallTags(ctx context.Context, v knowledge.Viewer, tags []string, fetch int) ([]knowledge.RevisionKey, error) {
	if len(tags) < 1 || len(tags) > knowledge.MaxAdaptiveTerms || fetch < 1 || fetch > knowledge.MaxAdaptiveWindow {
		return nil, fmt.Errorf("%w: adaptive tag recall bounds", jobs.ErrInvalidArgument)
	}
	// Exact general tag names from Booru-source/human-confirmed snapshots,
	// never model-generated candidates or native SQL against Moebooru.
	sql := `SELECT a.id::text,r.revision` + adaptiveEvidenceFrom + ` CROSS JOIN LATERAL (
 SELECT count(DISTINCT t->>'tag') AS matches FROM jsonb_array_elements(coalesce(snap.content->'tags','[]'::jsonb)) t
 WHERE t->>'namespace'='general' AND t->>'state' IN ('booru_source','human_confirmed') AND t->>'tag'=ANY($2::text[])
 ) score ` + adaptiveEvidenceVisible + ` AND score.matches>0 ORDER BY score.matches DESC,a.id LIMIT $3`
	rows, e := s.pool.Query(ctx, sql, adaptiveOwner(v), tags, fetch)
	if e != nil {
		return nil, mapErr(e)
	}
	return collectRevisionKeys(rows)
}
func (s *RetrievalStore) AdaptiveRecallSubjects(ctx context.Context, v knowledge.Viewer, p knowledge.SubjectRequirement, fetch int) ([]knowledge.RevisionKey, error) {
	if len(p.Features) > knowledge.MaxAdaptiveTerms || fetch < 1 || fetch > knowledge.MaxAdaptiveWindow {
		return nil, fmt.Errorf("%w: adaptive subject recall bounds", jobs.ErrInvalidArgument)
	}
	primary, e := json.Marshal(append([]knowledge.FeatureRequirement{}, p.Features...))
	if e != nil {
		return nil, e
	}
	relation, toKind := "", ""
	toFeatures := []knowledge.FeatureRequirement{}
	if p.Relation != nil {
		relation = p.Relation.Kind
		toKind = p.Relation.To.Kind
		toFeatures = append(toFeatures, p.Relation.To.Features...)
	}
	if len(toFeatures) > knowledge.MaxAdaptiveTerms {
		return nil, fmt.Errorf("%w: adaptive relationship recall bounds", jobs.ErrInvalidArgument)
	}
	other, e := json.Marshal(toFeatures)
	if e != nil {
		return nil, e
	}
	// Coarse same-observation/same-subject recall. Required features must
	// coexist on that subject. The Go constraint branch revalidates source
	// identity, normalization, ambiguity, rejected tags and relations.
	sql := `SELECT a.id::text,r.revision` + adaptiveEvidenceFrom + adaptiveEvidenceVisible + ` AND EXISTS (
 SELECT 1 FROM jsonb_array_elements(coalesce(snap.content->'classifications','[]'::jsonb)) cl
 CROSS JOIN LATERAL jsonb_array_elements(coalesce(cl->'value'->'subject_analysis'->'subjects','[]'::jsonb)) sub
 WHERE cl->>'source_kind'='model' AND cl->'value'->>'subject_taxonomy'='subject-analysis.v1'
 AND ($2::text='' OR cl->>'source_ref'=$2) AND ($3::text='' OR sub->>'kind'=$3)
 AND NOT EXISTS(SELECT 1 FROM jsonb_to_recordset($4::jsonb) AS need(dimension text,tag text)
   WHERE NOT EXISTS(SELECT 1 FROM jsonb_array_elements(coalesce(sub->'facets','[]'::jsonb)) f
   WHERE f->>'dimension'=need.dimension AND f->>'state'='present' AND (f->'tags') ? need.tag))
 AND ($5::text='' OR EXISTS(
   SELECT 1 FROM jsonb_array_elements(coalesce(cl->'value'->'subject_analysis'->'relations','[]'::jsonb)) rel
   CROSS JOIN LATERAL jsonb_array_elements(coalesce(cl->'value'->'subject_analysis'->'subjects','[]'::jsonb)) other
   WHERE rel->>'from'=sub->>'id' AND rel->>'kind'=$5 AND rel->>'to'=other->>'id' AND other->>'id'<>sub->>'id'
   AND ($6::text='' OR other->>'kind'=$6)
   AND NOT EXISTS(SELECT 1 FROM jsonb_to_recordset($7::jsonb) AS need(dimension text,tag text)
     WHERE NOT EXISTS(SELECT 1 FROM jsonb_array_elements(coalesce(other->'facets','[]'::jsonb)) f
     WHERE f->>'dimension'=need.dimension AND f->>'state'='present' AND (f->'tags') ? need.tag))))
 ) ORDER BY a.id LIMIT $8`
	rows, e := s.pool.Query(ctx, sql, adaptiveOwner(v), p.ProfileID, p.Kind, string(primary), relation, toKind, string(other), fetch)
	if e != nil {
		return nil, mapErr(e)
	}
	return collectRevisionKeys(rows)
}

// ExternalTransferApproved lets adaptive retrieval reuse the existing
// authorization port rather than inventing another approval mechanism.
func (s *RetrievalStore) ExternalTransferApproved(ctx context.Context, assetID string) (bool, error) {
	return NewTransferStore(s.pool).ExternalTransferApproved(ctx, assetID)
}
