package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// VectorStore persists vector spaces, members and scoped embeddings
// (migration 0012) and runs exact pgvector searches over them.
//
// Exact search scans one space's active rows with the metric operator of
// the space (<=> cosine, <-> l2, <#> negative inner product). Documents
// are restricted to members with role document or both and to the scopes
// the member is allowed to embed; the source revision must be the asset's
// current, active, stored revision (stored digest equal), its artifact (if
// any) active, an enriched vector's snapshot the revision's latest, and the
// asset owned by the viewer unless the viewer is an administrator.
type VectorStore struct {
	pool *pgxpool.Pool
}

// NewVectorStore returns a VectorStore using pool.
func NewVectorStore(pool *pgxpool.Pool) *VectorStore { return &VectorStore{pool: pool} }

// MaxSearchFetch bounds the raw hits fetched for one ranking (several
// vectors of one image are grouped into a single candidate).
const MaxSearchFetch = 4 * vectors.MaxTopK

// CreateSpace registers an immutable space. Re-registering the same
// identity is a no-op; a different definition under the same ID is
// jobs.ErrConflict.
func (s *VectorStore) CreateSpace(ctx context.Context, sp vectors.Space) (created bool, err error) {
	return createVectorSpace(ctx,s.pool,sp)
}
func createVectorSpace(ctx context.Context,q profileRegistrar,sp vectors.Space)(created bool,err error){
	if err := sp.Validate(); err != nil {
		return false, err
	}
	fp := sp.Fingerprint()
	tag, err := q.Exec(ctx, `
		INSERT INTO vector_spaces (id, dimension, metric, normalization, description, fingerprint)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING`,
		sp.ID, sp.Dimension, sp.Metric, sp.Normalization, sp.Description, fp[:])
	if err != nil {
		return false, mapErr(err)
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	_, existing, err := readVectorSpace(ctx,q,sp.ID)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(existing[:], fp[:]) {
		return false, fmt.Errorf("%w: space %q exists with a different definition", jobs.ErrConflict, sp.ID)
	}
	return false, nil
}

// AddMember binds an embedding profile into a space (immutable).
func (s *VectorStore) AddMember(ctx context.Context, m vectors.Member) (created bool, err error) {
	return addVectorMember(ctx,s.pool,m)
}
func addVectorMember(ctx context.Context,q profileRegistrar,m vectors.Member)(created bool,err error){
	if err := m.Validate(); err != nil {
		return false, err
	}
	scopes := make([]string, len(m.Scopes))
	for i, sc := range m.Scopes {
		scopes[i] = string(sc)
	}
	tag, err := q.Exec(ctx, `
		INSERT INTO vector_space_members (space_id, dimension, profile_id, role, input_scopes)
		SELECT $1, sp.dimension, $2, $3, $4 FROM vector_spaces sp WHERE sp.id = $1
		ON CONFLICT (space_id, profile_id) DO NOTHING`, m.SpaceID, m.ProfileID, m.Role, scopes)
	if err != nil {
		return false, mapErr(err)
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	got, err := readVectorMember(ctx,q,m.SpaceID,m.ProfileID)
	if err != nil {
		return false, err
	}
	if got.Role != m.Role || !sameScopes(got.Scopes, m.Scopes) {
		return false, fmt.Errorf("%w: member %s/%s exists with a different definition", jobs.ErrConflict, m.SpaceID, m.ProfileID)
	}
	return false, nil
}

func sameScopes(a, b []vectors.InputScope) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// Space returns a space and its stored fingerprint.
func (s *VectorStore) Space(ctx context.Context, id string) (vectors.Space, [32]byte, error) {
	return readVectorSpace(ctx,s.pool,id)
}
func readVectorSpace(ctx context.Context,q queryRower,id string)(vectors.Space,[32]byte,error){
	var sp vectors.Space
	var fp []byte
	var fp32 [32]byte
	err := q.QueryRow(ctx, `
		SELECT id, dimension, metric, normalization, description, fingerprint FROM vector_spaces WHERE id = $1`, id).
		Scan(&sp.ID, &sp.Dimension, &sp.Metric, &sp.Normalization, &sp.Description, &fp)
	if err != nil {
		return vectors.Space{}, fp32, wrapNotFound(err, "vector space")
	}
	copy(fp32[:], fp)
	return sp, fp32, nil
}

// Member returns one space member, jobs.ErrNotFound when absent.
func (s *VectorStore) Member(ctx context.Context, spaceID, profileID string) (vectors.Member, error) {
	return readVectorMember(ctx,s.pool,spaceID,profileID)
}
func readVectorMember(ctx context.Context,q queryRower,spaceID,profileID string)(vectors.Member,error){
	m := vectors.Member{SpaceID: spaceID, ProfileID: profileID}
	var scopes []string
	err := q.QueryRow(ctx, `SELECT role, input_scopes FROM vector_space_members WHERE space_id = $1 AND profile_id = $2`,
		spaceID, profileID).Scan(&m.Role, &scopes)
	if err != nil {
		return vectors.Member{}, wrapNotFound(err, "vector space member")
	}
	for _, sc := range scopes {
		m.Scopes = append(m.Scopes, vectors.InputScope(sc))
	}
	return m, nil
}

// PutEmbedding commits an embedding fenced by the producing attempt
// (vectors.Writer). Idempotent on (space, profile, input key): a repeat
// returns the existing row with created=false; a different vector under
// the same key is jobs.ErrConflict.
func (s *VectorStore) PutEmbedding(ctx context.Context, l jobs.Lease, e vectors.Embedding) (string, bool, error) {
	return s.putEmbedding(ctx, &l, e)
}

// ImportEmbedding commits an embedding without job provenance (operator
// import and seeded fixtures). The same source checks apply.
func (s *VectorStore) ImportEmbedding(ctx context.Context, e vectors.Embedding) (string, bool, error) {
	return s.putEmbedding(ctx, nil, e)
}

func (s *VectorStore) putEmbedding(ctx context.Context, l *jobs.Lease, e vectors.Embedding) (id string, created bool, err error) {
	sp, err := s.prepareEmbedding(ctx, e)
	if err != nil {
		return "", false, err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if l != nil {
			if _, err := checkLease(ctx, tx, *l); err != nil {
				return err
			}
		}
		id, created, err = insertEmbedding(ctx, tx, l, sp, e)
		return err
	})
	return id, created, mapErr(err)
}

// prepareEmbedding verifies the space fingerprint, the embedding against
// the space and the profile's membership and scope.
func (s *VectorStore) prepareEmbedding(ctx context.Context, e vectors.Embedding) (vectors.Space, error) {
	sp, fp, err := s.Space(ctx, e.SpaceID)
	if err != nil {
		return vectors.Space{}, err
	}
	if sp.Fingerprint() != fp {
		return vectors.Space{}, fmt.Errorf("%w: stored fingerprint of space %q does not verify", jobs.ErrConflict, sp.ID)
	}
	if err := e.Validate(sp); err != nil {
		return vectors.Space{}, err
	}
	m, err := s.Member(ctx, e.SpaceID, e.ProfileID)
	if err != nil {
		return vectors.Space{}, err
	}
	if !slices.Contains(m.Scopes, e.Input.Scope) {
		return vectors.Space{}, fmt.Errorf("%w: profile %q may not embed scope %s in space %q", knowledge.ErrIncompatibleSpace,
			e.ProfileID, e.Input.Scope, e.SpaceID)
	}
	return sp, nil
}

// insertEmbedding writes e in tx (the caller checked the lease when l is
// set). Idempotent on (space, profile, input key).
func insertEmbedding(ctx context.Context, tx pgx.Tx, l *jobs.Lease, sp vectors.Space, e vectors.Embedding) (id string, created bool, err error) {
	key := e.Input.Key()
	vec := FormatVector(e.Vector)
	var job, step *string
	var attempt *int
	var token *int64
	if l != nil {
		job, step, attempt, token = &l.JobID, &l.StepID, &l.Attempt, &l.FencingToken
	}
	var asset *string
	var rev *int
	var sum, text []byte
	if src := e.Input.Source; src != nil {
		if err := lockStoredRevision(ctx, tx, *src); err != nil {
			return "", false, err
		}
		asset, rev, sum = &src.AssetID, &src.Revision, src.StoredSHA256[:]
		if e.Input.TextKind == vectors.TextSnapshot && e.Input.SnapshotID != "" {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('semantic_snapshot:' || $1::text || ':' || $2::int, 0))`, src.AssetID, src.Revision); err != nil {
				return "", false, mapErr(err)
			}
			var latest string
			err := tx.QueryRow(ctx, `SELECT id::text FROM semantic_snapshots WHERE asset_id = $1 AND asset_revision = $2 AND source_sha256 = $3 ORDER BY snapshot_version DESC LIMIT 1`, src.AssetID, src.Revision, src.StoredSHA256[:]).Scan(&latest)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && latest != e.Input.SnapshotID {
				return "", false, fmt.Errorf("%w: semantic snapshot is no longer current", jobs.ErrInputInvalidated)
			}
			if err != nil {
				return "", false, mapErr(err)
			}
			if e.Input.SubjectRef != "" {
				var exists bool
				err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM semantic_snapshots sn,
				    jsonb_array_elements(coalesce(sn.content->'classifications','[]'::jsonb)) c,
				    jsonb_array_elements(coalesce(c->'value'->'subject_analysis'->'subjects','[]'::jsonb)) sub
				    WHERE sn.id=$1 AND c->>'source_kind'='model' AND c->'value'->>'subject_taxonomy'='subject-analysis.v1'
				      AND (c->>'observation_id') || '/' || (sub->>'id') = $2)`, latest, e.Input.SubjectRef).Scan(&exists)
				if err != nil {
					return "", false, mapErr(err)
				}
				if !exists {
					return "", false, fmt.Errorf("%w: subject is not in the bound snapshot", jobs.ErrInputInvalidated)
				}
			}
		}
	}
	if e.Input.TextDigest != ([32]byte{}) {
		text = e.Input.TextDigest[:]
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO embedding_vectors (space_id, profile_id, dimension, input_scope, input_key, asset_id, asset_revision,
		    source_sha256, artifact_id, semantic_snapshot_id, text_digest, text_kind, embedding,
		    job_id, step_id, attempt, fencing_token, subject_ref)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, '')::uuid, NULLIF($10, '')::uuid, $11, NULLIF($12, ''),
		    $13::text::public.vector, $14, $15, $16, $17, NULLIF($18,''))
		ON CONFLICT (space_id, profile_id, input_key) DO NOTHING
		RETURNING id::text`,
		e.SpaceID, e.ProfileID, sp.Dimension, e.Input.Scope, key[:], asset, rev, sum, e.Input.ArtifactID,
		e.Input.SnapshotID, text, string(e.Input.TextKind), vec, job, step, attempt, token, e.Input.SubjectRef).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", false, mapVectorErr(err)
	}
	var same bool
	if err := tx.QueryRow(ctx, `
		SELECT id::text, embedding = $4::text::public.vector FROM embedding_vectors
		WHERE space_id = $1 AND profile_id = $2 AND input_key = $3`, e.SpaceID, e.ProfileID, key[:], vec).
		Scan(&id, &same); err != nil {
		return "", false, mapErr(err)
	}
	if e.Input.TextKind == vectors.TextSnapshot && e.Input.SnapshotID != "" {
		var active bool
		if err := tx.QueryRow(ctx, `SELECT lifecycle = 'active' FROM embedding_vectors WHERE id=$1`, id).Scan(&active); err != nil {
			return "", false, mapErr(err)
		}
		if !active {
			return "", false, fmt.Errorf("%w: representation vector is invalidated", jobs.ErrInputInvalidated)
		}
		return id, false, nil
	}
	if !same {
		return "", false, fmt.Errorf("%w: a different vector exists for this input", jobs.ErrConflict)
	}
	return id, false, nil
}

// lockStoredRevision verifies, under a share lock on the asset row, that
// the asset is active at the referenced generation and that the revision
// is stored with the referenced digest.
func lockStoredRevision(ctx context.Context, tx pgx.Tx, ref corecontent.RevisionRef) error {
	var lifecycle string
	var gen int64
	if err := tx.QueryRow(ctx, `SELECT lifecycle, generation FROM assets WHERE id = $1 FOR SHARE`, ref.AssetID).
		Scan(&lifecycle, &gen); err != nil {
		return mapErr(wrapNotFound(err, "asset"))
	}
	if lifecycle != "active" || gen != ref.Generation {
		return fmt.Errorf("%w: asset is %s at generation %d", jobs.ErrInputInvalidated, lifecycle, gen)
	}
	src,current,err:=nativeSourceForAsset(ctx,tx,ref.AssetID,ref.Revision)
	if err!=nil{return err}
	if src!=nil{
		if current!=ref.Generation||src.SHA256!=hex.EncodeToString(ref.StoredSHA256[:]){return jobs.ErrInputInvalidated}
		return nil
	}
	var ok bool
	err = tx.QueryRow(ctx, `
		SELECT s.state = 'stored' AND s.stored_sha256 = $3 AND r.lifecycle = 'active'
		FROM asset_storage s JOIN asset_revisions r ON r.asset_id = s.asset_id AND r.revision = s.asset_revision
		WHERE s.asset_id = $1 AND s.asset_revision = $2`, ref.AssetID, ref.Revision, ref.StoredSHA256[:]).Scan(&ok)
	if err != nil {
		return mapErr(wrapNotFound(err, "stored revision"))
	}
	if !ok {
		return fmt.Errorf("%w: revision is not stored with the referenced digest", jobs.ErrInputInvalidated)
	}
	return nil
}

// Nearest implements vectors.Searcher for an administrator view (every
// owner).
func (s *VectorStore) Nearest(ctx context.Context, q vectors.Query) ([]vectors.Hit, error) {
	return s.NearestVisible(ctx, q, knowledge.Viewer{Admin: true}, MaxSearchFetch)
}

var metricOp = map[vectors.Metric]string{vectors.Cosine: "<=>", vectors.L2: "<->", vectors.InnerProduct: "<#>"}

// NearestVisible runs an exact search within one space for the viewer,
// returning at most min(fetch, MaxSearchFetch) raw hits ordered by distance
// (ties by embedding ID). The query must have been validated against the
// space by the caller (vectors.Query.Validate); the query-side member
// role is checked by the retrieval module.
func (s *VectorStore) NearestVisible(ctx context.Context, q vectors.Query, v knowledge.Viewer, fetch int) ([]vectors.Hit, error) {
	sp, fp, err := s.Space(ctx, q.SpaceID)
	if err != nil {
		return nil, err
	}
	if sp.Fingerprint() != fp {
		return nil, fmt.Errorf("%w: stored fingerprint of space %q does not verify", knowledge.ErrIncompatibleSpace, sp.ID)
	}
	if err := q.Validate(sp); err != nil {
		return nil, err
	}
	if fetch < 1 || fetch > MaxSearchFetch {
		fetch = MaxSearchFetch
	}
	scopes := []string{"full", "region", "text", "enriched"}
	if len(q.Scopes) > 0 {
		scopes = scopes[:0]
		for _, sc := range q.Scopes {
			scopes = append(scopes, string(sc))
		}
	}
	var owner *string
	if !v.Admin {
		owner = &v.Principal
	}
	var exclude *string
	if q.ExcludeAssetID != "" {
		exclude = &q.ExcludeAssetID
	}
	sql := strings.Replace(nearestSQL, "{op}", metricOp[sp.Metric], 1)
	rows, err := s.pool.Query(ctx, sql, FormatVector(q.Vector), q.SpaceID, scopes, exclude, owner, fetch)
	if err != nil {
		return nil, mapVectorErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (vectors.Hit, error) {
		var h vectors.Hit
		err := r.Scan(&h.EmbeddingID, &h.Scope, &h.AssetID, &h.Revision, &h.ArtifactID, &h.Distance, &h.SubjectRef, &h.SnapshotID)
		return h, err
	})
}

const nearestBaseSQL = `
	SELECT ev.id::text, ev.input_scope, ev.asset_id::text, ev.asset_revision, coalesce(ev.artifact_id::text, ''),
	       (ev.embedding {op} $1::text::public.vector)::float8 AS distance, coalesce(ev.subject_ref, ''), coalesce(ev.semantic_snapshot_id::text, '')
	FROM embedding_vectors ev
	JOIN vector_space_members m ON m.space_id = ev.space_id AND m.profile_id = ev.profile_id
	JOIN assets a ON a.id = ev.asset_id
	JOIN asset_revisions r ON r.asset_id = ev.asset_id AND r.revision = ev.asset_revision
	JOIN asset_storage st ON st.asset_id = ev.asset_id AND st.asset_revision = ev.asset_revision
	LEFT JOIN artifacts ar ON ar.id = ev.artifact_id
	WHERE ev.space_id = $2 AND ev.lifecycle = 'active' AND ev.asset_id IS NOT NULL
	  AND m.role IN ('document', 'both') AND ev.input_scope = ANY (m.input_scopes)
	  AND ev.input_scope = ANY ($3::text[])
	  AND a.lifecycle = 'active' AND a.current_revision = ev.asset_revision
	  AND r.lifecycle = 'active'
	  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
	  AND st.state = 'stored' AND st.stored_sha256 = ev.source_sha256
	  AND (ev.artifact_id IS NULL OR ar.lifecycle = 'active')
	  AND (ev.semantic_snapshot_id IS NULL OR ev.semantic_snapshot_id = (
	      SELECT ss.id FROM semantic_snapshots ss
	      WHERE ss.asset_id = ev.asset_id AND ss.asset_revision = ev.asset_revision
	      ORDER BY ss.snapshot_version DESC LIMIT 1))
	  AND ($4::uuid IS NULL OR ev.asset_id <> $4::uuid)
	  AND ($5::text IS NULL OR a.owner_principal = $5::text)`

const nearestSQL = nearestBaseSQL + `
	ORDER BY distance, ev.id
	LIMIT $6`

// OriginVector returns the active vector of a visible asset revision in a
// space for an image-origin query, with the profile that produced it.
// revision 0 selects the current revision.
func (s *VectorStore) OriginVector(ctx context.Context, v knowledge.Viewer, spaceID, assetID string, revision int,
	scope vectors.InputScope) (vec []float32, profileID string, rev int, err error) {
	var owner *string
	if !v.Admin {
		owner = &v.Principal
	}
	var text string
	err = s.pool.QueryRow(ctx, `
		SELECT ev.embedding::text, ev.profile_id, ev.asset_revision
		FROM embedding_vectors ev
		JOIN assets a ON a.id = ev.asset_id
		JOIN asset_storage st ON st.asset_id = ev.asset_id AND st.asset_revision = ev.asset_revision
		WHERE ev.space_id = $1 AND ev.asset_id = $2 AND ev.input_scope = $3 AND ev.lifecycle = 'active'
		  AND ev.asset_revision = CASE WHEN $4 = 0 THEN a.current_revision ELSE $4 END
		  AND a.lifecycle = 'active' AND st.state = 'stored' AND st.stored_sha256 = ev.source_sha256
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
		  AND (ev.artifact_id IS NULL OR EXISTS(SELECT 1 FROM artifacts ar WHERE ar.id=ev.artifact_id AND ar.lifecycle='active'))
		  AND (ev.semantic_snapshot_id IS NULL OR ev.semantic_snapshot_id=(SELECT ss.id FROM semantic_snapshots ss WHERE ss.asset_id=ev.asset_id AND ss.asset_revision=ev.asset_revision ORDER BY ss.snapshot_version DESC LIMIT 1))
		  AND ($5::text IS NULL OR a.owner_principal = $5::text)
		ORDER BY ev.created_at, ev.id LIMIT 1`, spaceID, assetID, scope, revision, owner).Scan(&text, &profileID, &rev)
	if err != nil {
		return nil, "", 0, wrapNotFound(err, "origin vector")
	}
	vec, err = ParseVector(text)
	return vec, profileID, rev, err
}

// FindReusableVector reads an exact active snapshot document. The fenced
// commit independently rechecks the current snapshot under its advisory lock.
func (s *VectorStore) FindReusableVector(ctx context.Context, spaceID, profileID string, in vectors.Input) ([]float32, bool, error) {
	if err := in.Validate(); err != nil {
		return nil, false, err
	}
	if in.Scope != vectors.ScopeRegion && (in.TextKind != vectors.TextSnapshot || in.SnapshotID == "") {
		return nil, false, nil
	}
	key := in.Key()
	var raw string
	err := s.pool.QueryRow(ctx, `SELECT embedding::text FROM embedding_vectors WHERE space_id=$1 AND profile_id=$2 AND input_key=$3 AND lifecycle='active'`, spaceID, profileID, key[:]).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, mapErr(err)
	}
	v, err := ParseVector(raw)
	return v, err == nil, err
}

// ParseVector parses pgvector text output "[1,2,3]".
func ParseVector(s string) ([]float32, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return nil, fmt.Errorf("postgres: malformed vector")
	}
	parts := strings.Split(s[1:len(s)-1], ",")
	out := make([]float32, len(parts))
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 32)
		if err != nil {
			return nil, fmt.Errorf("postgres: malformed vector component")
		}
		out[i] = float32(f)
	}
	return out, nil
}

// InvalidateEmbeddings marks active vectors of a revision invalidated
// (lifecycle change only) and returns their IDs.
func (s *VectorStore) InvalidateEmbeddings(ctx context.Context, assetID string, revision int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE embedding_vectors SET lifecycle = 'invalidated'
		WHERE asset_id = $1 AND asset_revision = $2 AND lifecycle = 'active' RETURNING id::text`, assetID, revision)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
