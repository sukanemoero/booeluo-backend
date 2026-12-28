package postgres

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

// SemanticStore persists observations, evidence links and semantic
// snapshots (migration 0013) and the entity/review records of migration
// 0019. It implements evidence.Store (lease-fenced worker writes) and the
// semantic module's Store.
type SemanticStore struct {
	pool *pgxpool.Pool
}

// NewSemanticStore returns a SemanticStore using pool.
func NewSemanticStore(pool *pgxpool.Pool) *SemanticStore { return &SemanticStore{pool: pool} }

// Evidence returns the evidence.Store view of the store (lease-fenced
// worker writes; CurrentSnapshot is an administrator read).
func (s *SemanticStore) Evidence() evidence.Store { return evidenceStore{s} }

type evidenceStore struct{ s *SemanticStore }

func (e evidenceStore) PutObservation(ctx context.Context, l jobs.Lease, o evidence.Observation, links []evidence.Link) (string, error) {
	return e.s.PutObservation(ctx, l, o, links)
}

func (e evidenceStore) PutSnapshot(ctx context.Context, l jobs.Lease, sn evidence.Snapshot) (string, bool, error) {
	return e.s.PutSnapshot(ctx, l, sn)
}

func (e evidenceStore) CurrentSnapshot(ctx context.Context, assetID string, revision int) (evidence.Snapshot, error) {
	sv, err := e.s.latestSnapshot(ctx, e.s.pool, assetID, revision)
	if err != nil {
		return evidence.Snapshot{}, err
	}
	var sum []byte
	var gen int64
	if err := e.s.pool.QueryRow(ctx, `SELECT ss.source_sha256, a.generation FROM semantic_snapshots ss JOIN assets a ON a.id = ss.asset_id
		WHERE ss.id = $1`, sv.ID).Scan(&sum, &gen); err != nil {
		return evidence.Snapshot{}, err
	}
	sn := evidence.Snapshot{ID: sv.ID, Version: sv.Version, PolicyVersion: sv.PolicyVersion, ObservationIDs: sv.ObservationIDs,
		Content: sv.Content, PreviousID: sv.PreviousID,
		Subject: corecontent.RevisionRef{AssetID: sv.AssetID, Revision: sv.Revision, Generation: gen}}
	copy(sn.Subject.StoredSHA256[:], sum)
	return sn, nil
}

func ownerArg(v knowledge.Viewer) *string {
	if v.Admin {
		return nil
	}
	p := v.Principal
	return &p
}

// StoredRevision returns the verified stored reference of a revision
// visible to the viewer (revision 0: the current one). An asset that is
// not active, not visible or whose revision is not stored is
// jobs.ErrNotFound.
func (s *SemanticStore) StoredRevision(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (corecontent.RevisionRef, error) {
	if !corecontent.ValidUUID(assetID) || revision < 0 {
		return corecontent.RevisionRef{}, fmt.Errorf("%w: asset revision", jobs.ErrNotFound)
	}
	ref := corecontent.RevisionRef{AssetID: assetID}
	var sum []byte
	err := s.pool.QueryRow(ctx, `
		SELECT st.asset_revision, a.generation, st.stored_sha256
		FROM assets a
		JOIN asset_storage st ON st.asset_id = a.id
		    AND st.asset_revision = CASE WHEN $2 = 0 THEN a.current_revision ELSE $2 END
		JOIN asset_revisions r ON r.asset_id = st.asset_id AND r.revision = st.asset_revision
		WHERE a.id = $1 AND a.lifecycle = 'active' AND r.lifecycle = 'active' AND st.state = 'stored'
		  AND ($3::text IS NULL OR a.owner_principal = $3::text)
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)`, assetID, revision, ownerArg(v)).
		Scan(&ref.Revision, &ref.Generation, &sum)
	if err != nil {
		return corecontent.RevisionRef{}, wrapNotFound(err, "stored asset revision")
	}
	copy(ref.StoredSHA256[:], sum)
	return ref, nil
}

// PutObservation stores a worker observation fenced by its lease.
func (s *SemanticStore) PutObservation(ctx context.Context, l jobs.Lease, o evidence.Observation, links []evidence.Link) (string, error) {
	return s.putObservation(ctx, &l, o, links)
}

// PutHumanObservation stores a human correction (source kind human).
func (s *SemanticStore) PutHumanObservation(ctx context.Context, principal string, o evidence.Observation, links []evidence.Link) (string, error) {
	if o.SourceKind != evidence.SourceHuman {
		return "", fmt.Errorf("%w: human path takes human observations only", jobs.ErrInvalidArgument)
	}
	return s.putObservation(ctx, nil, o, links)
}

// ImportObservation stores an observation without job provenance
// (operator import, Booru source tags, seeded fixtures).
func (s *SemanticStore) ImportObservation(ctx context.Context, o evidence.Observation, links []evidence.Link) (string, error) {
	return s.putObservation(ctx, nil, o, links)
}

func (s *SemanticStore) putObservation(ctx context.Context, l *jobs.Lease, o evidence.Observation, links []evidence.Link) (id string, err error) {
	if err := validateObservation(o, links); err != nil {
		return "", err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if l != nil {
			if _, err := checkLease(ctx, tx, *l); err != nil {
				return err
			}
		}
		if err := lockStoredRevision(ctx, tx, o.Subject); err != nil {
			return err
		}
		id, err = insertObservation(ctx, tx, l, o, links)
		return err
	})
	return id, mapErr(err)
}

func validateObservation(o evidence.Observation, links []evidence.Link) error {
	if err := o.Validate(); err != nil {
		return err
	}
	for _, k := range links {
		if err := k.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// insertObservation writes o and its links in tx (the caller checked the
// lease and locked the stored revision).
func insertObservation(ctx context.Context, tx pgx.Tx, l *jobs.Lease, o evidence.Observation, links []evidence.Link) (id string, err error) {
	var job, step *string
	var attempt *int
	var token *int64
	if l != nil {
		job, step, attempt, token = &l.JobID, &l.StepID, &l.Attempt, &l.FencingToken
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO observations (id, asset_id, asset_revision, source_sha256, artifact_id, kind, source_kind, source_ref,
		    request_ref, value, score_kind, raw_score, job_id, step_id, attempt, fencing_token)
		VALUES (coalesce(NULLIF($1, '')::uuid, gen_random_uuid()), $2, $3, $4, NULLIF($5, '')::uuid, $6, $7, $8,
		    NULLIF($9, ''), $10, $11, $12, $13, $14, $15, $16)
		RETURNING id::text`,
		o.ID, o.Subject.AssetID, o.Subject.Revision, o.Subject.StoredSHA256[:], o.ArtifactID, o.Kind, o.SourceKind,
		o.SourceRef, o.RequestRef, []byte(o.Value), o.ScoreKind, o.RawScore, job, step, attempt, token).Scan(&id); err != nil {
		return "", err
	}
	for _, k := range links {
		if _, err := tx.Exec(ctx, `
			INSERT INTO observation_evidence (observation_id, relation, ref_kind, ref_id, note)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, id, k.Relation, k.RefKind, k.RefID, k.Note); err != nil {
			return "", err
		}
	}
	return id, nil
}

// ActiveObservations returns every active observation of a revision.
func (s *SemanticStore) ActiveObservations(ctx context.Context, assetID string, revision int) ([]knowledge.Obs, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.id::text, o.asset_id::text, o.asset_revision, a.generation, o.source_sha256, coalesce(o.artifact_id::text, ''),
		       o.kind, o.source_kind, o.source_ref, coalesce(o.request_ref, ''), o.value, o.score_kind, o.raw_score, o.created_at
		FROM observations o JOIN assets a ON a.id = o.asset_id
		WHERE o.asset_id = $1 AND o.asset_revision = $2 AND o.lifecycle = 'active'
		ORDER BY o.created_at, o.id LIMIT 5000`, assetID, revision)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.Obs, error) {
		var o knowledge.Obs
		var sum, val []byte
		err := r.Scan(&o.ID, &o.Subject.AssetID, &o.Subject.Revision, &o.Subject.Generation, &sum, &o.ArtifactID, &o.Kind,
			&o.SourceKind, &o.SourceRef, &o.RequestRef, &val, &o.ScoreKind, &o.RawScore, &o.CreatedAt)
		copy(o.Subject.StoredSHA256[:], sum)
		o.Value = val
		return o, err
	})
}

// Observations lists observations (any lifecycle) of a visible revision,
// newest first.
func (s *SemanticStore) Observations(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]knowledge.ObservationView, error) {
	ref, err := s.StoredRevision(ctx, v, assetID, revision)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, asset_id::text, asset_revision, coalesce(artifact_id::text, ''), kind, source_kind, source_ref, value,
		       score_kind, raw_score, lifecycle, created_at
		FROM observations WHERE asset_id = $1 AND asset_revision = $2
		ORDER BY created_at DESC, id DESC LIMIT $3`, ref.AssetID, ref.Revision, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.ObservationView, error) {
		var o knowledge.ObservationView
		err := r.Scan(&o.ID, &o.AssetID, &o.Revision, &o.ArtifactID, &o.Kind, &o.SourceKind, &o.SourceRef, &o.Value,
			&o.ScoreKind, &o.RawScore, &o.Lifecycle, &o.CreatedAt)
		return o, err
	})
}

const snapshotSelect = `
	SELECT ss.id::text, ss.asset_id::text, ss.asset_revision, ss.snapshot_version, ss.policy_version, ss.input_digest,
	       ss.content, coalesce(ss.previous_snapshot_id::text, ''), ss.created_at,
	       coalesce((SELECT array_agg(so.observation_id::text ORDER BY so.observation_id)
	                 FROM semantic_snapshot_observations so WHERE so.snapshot_id = ss.id), '{}')
	FROM semantic_snapshots ss`

func scanSnapshot(row pgx.Row) (knowledge.SnapshotView, error) {
	var v knowledge.SnapshotView
	var digest []byte
	err := row.Scan(&v.ID, &v.AssetID, &v.Revision, &v.Version, &v.PolicyVersion, &digest, &v.Content, &v.PreviousID,
		&v.CreatedAt, &v.ObservationIDs)
	v.InputDigest = hex.EncodeToString(digest)
	return v, err
}

// CurrentSnapshot returns the latest snapshot of a visible revision.
func (s *SemanticStore) CurrentSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.SnapshotView, error) {
	ref, err := s.StoredRevision(ctx, v, assetID, revision)
	if err != nil {
		return knowledge.SnapshotView{}, err
	}
	sv, err := scanSnapshot(s.pool.QueryRow(ctx, snapshotSelect+`
		WHERE ss.asset_id = $1 AND ss.asset_revision = $2 ORDER BY ss.snapshot_version DESC LIMIT 1`, ref.AssetID, ref.Revision))
	return sv, wrapNotFound(err, "semantic snapshot")
}

// latestSnapshot implements evidence.Store.CurrentSnapshot shape.
func (s *SemanticStore) latestSnapshot(ctx context.Context, q queryRower, assetID string, revision int) (knowledge.SnapshotView, error) {
	sv, err := scanSnapshot(q.QueryRow(ctx, snapshotSelect+`
		WHERE ss.asset_id = $1 AND ss.asset_revision = $2 ORDER BY ss.snapshot_version DESC LIMIT 1`, assetID, revision))
	return sv, wrapNotFound(err, "semantic snapshot")
}

// PutSnapshot implements evidence.Store: a lease-fenced insert of a fully
// formed snapshot (no graph projection). Prefer CommitSnapshot.
func (s *SemanticStore) PutSnapshot(ctx context.Context, l jobs.Lease, sn evidence.Snapshot) (string, bool, error) {
	if err := sn.Validate(); err != nil {
		return "", false, err
	}
	res, err := s.commit(ctx, &l, knowledge.SnapshotCommit{Ref: sn.Subject, PolicyVersion: sn.PolicyVersion,
		ObservationIDs: sn.ObservationIDs, Content: sn.Content}, sn.Version)
	return res.Snapshot.ID, res.Changed, err
}

// CommitSnapshot stores a new snapshot version when its content differs
// from the latest one (JSON semantic equality), then invalidates exactly
// the outputs that depended on the replaced content: enriched vectors
// bound to earlier snapshots of the revision, and AI semantic edges whose
// (target, relation) is no longer wanted. Unchanged edges stay; edges a
// human rejected are never recreated; human edges are never touched.
func (s *SemanticStore) CommitSnapshot(ctx context.Context, lease *jobs.Lease, c knowledge.SnapshotCommit) (knowledge.RebuildResult, error) {
	return s.commit(ctx, lease, c, 0)
}

func (s *SemanticStore) commit(ctx context.Context, lease *jobs.Lease, c knowledge.SnapshotCommit, wantVersion int) (knowledge.RebuildResult, error) {
	var res knowledge.RebuildResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		res = knowledge.RebuildResult{}
		var job, step *string
		var attempt *int
		var token *int64
		if lease != nil {
			if _, err := checkLease(ctx, tx, *lease); err != nil {
				return err
			}
			job, step, attempt, token = &lease.JobID, &lease.StepID, &lease.Attempt, &lease.FencingToken
		}
		if err := lockStoredRevision(ctx, tx, c.Ref); err != nil {
			return err
		}
		// Native results stay local until Core-aware graph visibility and
		// writeback are integrated. Do not project legacy Booru edges or tags.
		src,_,err:=nativeSourceForAsset(ctx,tx,c.Ref.AssetID,c.Ref.Revision)
		if err!=nil{return err}
		if src!=nil{
			c.ImageNodeID=""
			c.Edges=nil
		}
		// Serialize snapshot versions of one revision.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('semantic_snapshot:' || $1::text || ':' || $2::int, 0))`,
			c.Ref.AssetID, c.Ref.Revision); err != nil {
			return err
		}
		prev, err := s.latestSnapshot(ctx, tx, c.Ref.AssetID, c.Ref.Revision)
		hasPrev := err == nil
		if err != nil && !errors.Is(err, jobs.ErrNotFound) {
			return err
		}
		if hasPrev {
			var same bool
			if err := tx.QueryRow(ctx, `SELECT content = $2::jsonb FROM semantic_snapshots WHERE id = $1`, prev.ID, c.Content).
				Scan(&same); err != nil {
				return err
			}
			if same {
				res.Snapshot = prev
				if src!=nil{return nil}
				return enqueueExplicitWriteback(ctx, tx, c, prev.ID)
			}
		}
		version, prevID := 1, ""
		if hasPrev {
			version, prevID = prev.Version+1, prev.ID
		}
		if wantVersion != 0 && wantVersion != version {
			return fmt.Errorf("%w: snapshot version %d expected, next is %d", jobs.ErrConflict, wantVersion, version)
		}
		sn := evidence.Snapshot{Subject: c.Ref, Version: version, PolicyVersion: c.PolicyVersion,
			ObservationIDs: c.ObservationIDs, Content: c.Content, PreviousID: prevID}
		if err := sn.Validate(); err != nil {
			return err
		}
		digest := sn.InputDigest()
		var id string
		if err := tx.QueryRow(ctx, `
			INSERT INTO semantic_snapshots (asset_id, asset_revision, source_sha256, snapshot_version, policy_version, input_digest,
			    content, previous_snapshot_id, job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, NULLIF($8, '')::uuid, $9, $10, $11, $12) RETURNING id::text`,
			c.Ref.AssetID, c.Ref.Revision, c.Ref.StoredSHA256[:], version, c.PolicyVersion, digest[:], c.Content, prevID,
			job, step, attempt, token).Scan(&id); err != nil {
			return err
		}
		if len(c.ObservationIDs) > 0 {
			tag, err := tx.Exec(ctx, `
				INSERT INTO semantic_snapshot_observations (snapshot_id, observation_id)
				SELECT $1, o.id FROM observations o
				WHERE o.id = ANY ($2::uuid[]) AND o.asset_id = $3 AND o.asset_revision = $4 AND o.lifecycle = 'active'`,
				id, c.ObservationIDs, c.Ref.AssetID, c.Ref.Revision)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != int64(len(c.ObservationIDs)) {
				return fmt.Errorf("%w: adopted observations changed during the rebuild", jobs.ErrConflict)
			}
		}
		res.Changed = true
		// Enriched vectors bound to an earlier snapshot of this revision.
		rows, err := tx.Query(ctx, `
			UPDATE embedding_vectors SET lifecycle = 'invalidated'
			WHERE asset_id = $1 AND asset_revision = $2 AND semantic_snapshot_id IS NOT NULL
			  AND semantic_snapshot_id <> $3 AND lifecycle = 'active'
			RETURNING id::text`, c.Ref.AssetID, c.Ref.Revision, id)
		if err != nil {
			return err
		}
		if res.InvalidatedEmbeddings, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return err
		}
		if c.ImageNodeID != "" {
			if err := s.projectEdges(ctx, tx, c, id, &res); err != nil {
				return err
			}
		}
		res.Snapshot, err = s.latestSnapshot(ctx, tx, c.Ref.AssetID, c.Ref.Revision)
		if err != nil {
			return err
		}
		if src!=nil{return nil}
		return enqueueExplicitWriteback(ctx, tx, c, res.Snapshot.ID)
	})
	return res, mapErr(err)
}

func (s *SemanticStore) projectEdges(ctx context.Context, tx pgx.Tx, c knowledge.SnapshotCommit, snapshotID string, res *knowledge.RebuildResult) error {
	type key struct{ to, rel string }
	want := map[key]knowledge.DesiredEdge{}
	for _, e := range c.Edges {
		want[key{e.ToNode, e.Relation}] = e
	}
	rows, err := tx.Query(ctx, `
		SELECT e.id::text, e.to_node::text, e.relation, e.status
		FROM graph_edges e JOIN semantic_snapshots ss ON ss.id = e.semantic_snapshot_id
		WHERE e.from_node = $1 AND e.origin = 'ai' AND ss.asset_id = $2 AND ss.asset_revision = $3
		  AND e.status IN ('active', 'candidate')
		FOR UPDATE OF e`, c.ImageNodeID, c.Ref.AssetID, c.Ref.Revision)
	if err != nil {
		return err
	}
	type existing struct{ id, to, rel, status string }
	cur, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (existing, error) {
		var e existing
		err := r.Scan(&e.id, &e.to, &e.rel, &e.status)
		return e, err
	})
	if err != nil {
		return err
	}
	have := map[key]bool{}
	for _, e := range cur {
		k := key{e.to, e.rel}
		w, ok := want[k]
		if ok && w.Status == e.status {
			have[k] = true
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE graph_edges SET status = 'retired', updated_at = now() WHERE id = $1`, e.id); err != nil {
			return err
		}
		res.RetiredEdges = append(res.RetiredEdges, e.id)
	}
	keys := make([]key, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b key) int {
		if a.to != b.to {
			return compareStr(a.to, b.to)
		}
		return compareStr(a.rel, b.rel)
	})
	for _, k := range keys {
		if have[k] {
			continue
		}
		w := want[k]
		var blocked bool
		// A human rejection (or an existing human edge) of the same
		// relation prevails over the AI proposal.
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM graph_edges WHERE from_node = $1 AND to_node = $2 AND relation = $3
			    AND (status = 'rejected' OR (origin = 'human' AND status IN ('active', 'candidate'))))`,
			c.ImageNodeID, w.ToNode, w.Relation).Scan(&blocked); err != nil {
			return err
		}
		if blocked {
			continue
		}
		var id string
		if err := tx.QueryRow(ctx, `
			INSERT INTO graph_edges (from_node, to_node, relation, directed, origin, semantic_snapshot_id, status)
			VALUES ($1, $2, $3, true, 'ai', $4, $5) RETURNING id::text`,
			c.ImageNodeID, w.ToNode, w.Relation, snapshotID, w.Status).Scan(&id); err != nil {
			return err
		}
		for _, o := range w.ObservationIDs {
			if _, err := tx.Exec(ctx, `INSERT INTO graph_edge_evidence (edge_id, relation, ref_kind, ref_id)
				VALUES ($1, 'supporting', 'observation', $2) ON CONFLICT DO NOTHING`, id, o); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO graph_edge_evidence (edge_id, relation, ref_kind, ref_id)
			VALUES ($1, 'supporting', 'snapshot', $2)`, id, snapshotID); err != nil {
			return err
		}
		res.CreatedEdges = append(res.CreatedEdges, id)
	}
	return nil
}

func compareStr(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// SnapshotRevisions lists revisions that have snapshots, after the given
// key, ordered by (asset, revision).
func (s *SemanticStore) SnapshotRevisions(ctx context.Context, after knowledge.RevisionKey, limit int) ([]knowledge.RevisionKey, error) {
	a := after.AssetID
	if a == "" {
		a = "00000000-0000-0000-0000-000000000000"
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT asset_id::text, asset_revision FROM semantic_snapshots
		WHERE (asset_id, asset_revision) > ($1::uuid, $2)
		ORDER BY 1, 2 LIMIT $3`, a, after.Revision, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.RevisionKey, error) {
		var k knowledge.RevisionKey
		err := r.Scan(&k.AssetID, &k.Revision)
		return k, err
	})
}

// NativeAnalysisSource is a worker-side provenance check, not a public
// visibility decision. Native snapshots do not create shared graph entities.
func(s *SemanticStore)NativeAnalysisSource(ctx context.Context,ref corecontent.RevisionRef)(bool,error){
	src,gen,err:=nativeSourceForAsset(ctx,s.pool,ref.AssetID,ref.Revision)
	if err!=nil{return false,err}
	if src==nil{return false,nil}
	if gen!=ref.Generation||src.SHA256!=hex.EncodeToString(ref.StoredSHA256[:]){return false,jobs.ErrInputInvalidated}
	return true,nil
}
