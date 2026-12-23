package postgres

// S4 region workflow persistence (migration 0022): detection sets
// committed with the fan-out manifest of the detection step, regions, the
// per-region outputs committed by each child step, and read views.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// RegionStore persists region detection sets and region outputs.
type RegionStore struct {
	pool  *pgxpool.Pool
	steps *StepStore
	vs    *VectorStore
}

// NewRegionStore returns a RegionStore.
func NewRegionStore(pool *pgxpool.Pool) *RegionStore {
	return &RegionStore{pool: pool, steps: NewStepStore(pool), vs: NewVectorStore(pool)}
}

// bindJob checks that ref is the job's bound asset revision.
func bindJob(job jobs.Job, ref corecontent.RevisionRef) error {
	if job.AssetID != ref.AssetID || job.AssetRevision != ref.Revision || job.AssetGeneration != ref.Generation {
		return fmt.Errorf("%w: result is not bound to the job's asset revision and generation", jobs.ErrInputInvalidated)
	}
	return nil
}

// CommitDetection is the fenced commit of a region detection (fan-out)
// step: in one transaction it records the set and its regions, then the
// step result and the branch manifest with one child per region (the
// child's input reference is the region id). Outcome not_selected and
// empty create no children.
func (s *RegionStore) CommitDetection(ctx context.Context, l jobs.Lease, set regions.Set) (regions.Set, error) {
	if err := set.Ref.Validate(); err != nil {
		return regions.Set{}, err
	}
	if err := set.Detector.Validate(); err != nil {
		return regions.Set{}, err
	}
	if (set.Outcome == jobs.BranchExpanded) != (len(set.Regions) > 0) {
		return regions.Set{}, fmt.Errorf("%w: outcome %s with %d regions", jobs.ErrInvalidArgument, set.Outcome, len(set.Regions))
	}
	tr, err := json.Marshal(set.InputTransform)
	if err != nil {
		return regions.Set{}, err
	}
	pol, _ := json.Marshal(map[string]any{"max_regions": set.Policy.MaxRegions, "min_side_px": set.Policy.MinSidePx, "labels": set.Policy.Labels})
	out := set
	_, err = s.steps.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if err := bindJob(job, set.Ref); err != nil {
			return StepResult{}, err
		}
		if err := lockStoredRevision(ctx, tx, set.Ref); err != nil {
			return StepResult{}, err
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO region_sets (asset_id, asset_revision, source_sha256, contract_version, detector_id, detector_kind,
			    detector_version, detector_remote, input_artifact_id, input_transform, outcome, reason, synthetic, detected, policy,
			    rejected_count, filtered_count, truncated_count, region_count, request_ref, job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, '')::uuid, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19,
			    NULLIF($20, ''), $21, $22, $23, $24)
			RETURNING id::text, created_at`,
			set.Ref.AssetID, set.Ref.Revision, set.Ref.StoredSHA256[:], regions.ContractVersion, set.Detector.ID,
			string(set.Detector.Kind), set.Detector.Version, set.Detector.Remote, set.InputArtifactID, string(tr), string(set.Outcome),
			set.Reason, set.Synthetic, set.Detected, string(pol), set.Rejected, set.Filtered, set.Truncated, len(set.Regions),
			set.RequestRef, job.ID, st.ID, st.Attempt, st.FencingToken).Scan(&out.ID, &out.CreatedAt); err != nil {
			return StepResult{}, mapErr(fmt.Errorf("postgres: insert region set: %w", err))
		}
		out.ContractVersion, out.JobID, out.StepID = regions.ContractVersion, job.ID, st.ID
		var children []jobs.BranchChild
		for i, r := range set.Regions {
			d := r.Detection
			var id string
			if err := tx.QueryRow(ctx, `
				INSERT INTO regions (set_id, asset_id, asset_revision, region_key, label, x, y, w, h, score_kind, raw_score, synthetic)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING id::text`,
				out.ID, set.Ref.AssetID, set.Ref.Revision, d.Key, d.Label, d.Box.X, d.Box.Y, d.Box.W, d.Box.H, string(d.ScoreKind),
				d.RawScore, set.Synthetic).Scan(&id); err != nil {
				return StepResult{}, mapErr(fmt.Errorf("postgres: insert region %s: %w", d.Key, err))
			}
			out.Regions[i].ID, out.Regions[i].SetID, out.Regions[i].Synthetic = id, out.ID, set.Synthetic
			children = append(children, jobs.BranchChild{Key: d.Key, InputRef: id})
		}
		res, _ := json.Marshal(map[string]any{"region_set_id": out.ID, "outcome": set.Outcome, "reason": set.Reason,
			"synthetic": set.Synthetic, "detected": set.Detected, "region_count": len(set.Regions), "detector_id": set.Detector.ID,
			"detector_kind": set.Detector.Kind, "contract_version": regions.ContractVersion})
		return StepResult{Output: res, Branch: &BranchDecision{Outcome: set.Outcome, Children: children}}, nil
	})
	if err != nil {
		return regions.Set{}, err
	}
	return out, nil
}

const regionSetColumns = `s.id::text, s.asset_id::text, s.asset_revision, a.generation, s.source_sha256, s.contract_version,
	s.detector_id, s.detector_kind, s.detector_version, s.detector_remote, coalesce(s.input_artifact_id::text, ''),
	s.input_transform::text, s.outcome, s.reason, s.synthetic, s.detected, s.policy::text, s.rejected_count, s.filtered_count,
	s.truncated_count, coalesce(s.request_ref, ''), s.job_id::text, s.step_id::text, s.created_at`

func scanRegionSet(row pgx.Row) (regions.Set, error) {
	var set regions.Set
	var sum []byte
	var kind, outcome, tr, pol string
	if err := row.Scan(&set.ID, &set.Ref.AssetID, &set.Ref.Revision, &set.Ref.Generation, &sum, &set.ContractVersion,
		&set.Detector.ID, &kind, &set.Detector.Version, &set.Detector.Remote, &set.InputArtifactID, &tr, &outcome, &set.Reason,
		&set.Synthetic, &set.Detected, &pol, &set.Rejected, &set.Filtered, &set.Truncated, &set.RequestRef, &set.JobID,
		&set.StepID, &set.CreatedAt); err != nil {
		return regions.Set{}, err
	}
	copy(set.Ref.StoredSHA256[:], sum)
	set.Detector.Kind, set.Outcome = regions.DetectorKind(kind), jobs.BranchOutcome(outcome)
	if err := json.Unmarshal([]byte(tr), &set.InputTransform); err != nil {
		return regions.Set{}, fmt.Errorf("postgres: region set transform: %w", err)
	}
	var p struct {
		MaxRegions int      `json:"max_regions"`
		MinSidePx  int      `json:"min_side_px"`
		Labels     []string `json:"labels"`
	}
	_ = json.Unmarshal([]byte(pol), &p)
	set.Policy = regions.Policy{MaxRegions: p.MaxRegions, MinSidePx: p.MinSidePx, Labels: p.Labels}
	return set, nil
}

const regionColumns = `r.id::text, r.set_id::text, r.region_key, r.label, r.x, r.y, r.w, r.h, r.score_kind, r.raw_score, r.synthetic,
	o.artifact_id::text, o.observation_id::text, o.vector_id::text, o.embedding_status, o.created_at`

func scanRegion(row pgx.Row) (regions.Region, error) {
	var r regions.Region
	var sk string
	var art, obs, vec, status *string
	var at *time.Time
	if err := row.Scan(&r.ID, &r.SetID, &r.Detection.Key, &r.Detection.Label, &r.Detection.Box.X, &r.Detection.Box.Y,
		&r.Detection.Box.W, &r.Detection.Box.H, &sk, &r.Detection.RawScore, &r.Synthetic, &art, &obs, &vec, &status, &at); err != nil {
		return regions.Region{}, err
	}
	r.Detection.ScoreKind = evidence.ScoreKind(sk)
	if art != nil {
		o := &regions.Output{ArtifactID: *art, ObservationID: *obs, EmbeddingStatus: regions.EmbeddingStatus(*status)}
		if vec != nil {
			o.VectorID = *vec
		}
		if at != nil {
			o.CreatedAt = *at
		}
		r.Output = o
	}
	return r, nil
}

// Region returns a region with its set (the set's Regions holds only this
// region). Unknown ids are jobs.ErrNotFound.
func (s *RegionStore) Region(ctx context.Context, id string) (regions.Set, error) {
	if !corecontent.ValidUUID(id) {
		return regions.Set{}, fmt.Errorf("%w: region", jobs.ErrNotFound)
	}
	return s.regionVisible(ctx, knowledge.Viewer{Admin: true}, id, false)
}

// regionVisible reads a region for the viewer. A read path (readPath)
// denies a quarantined asset to every viewer, administrators included;
// the pipeline's own lookup (Region) does not filter.
func (s *RegionStore) regionVisible(ctx context.Context, v knowledge.Viewer, id string, readPath bool) (regions.Set, error) {
	set, err := scanRegionSet(s.pool.QueryRow(ctx, `SELECT `+regionSetColumns+`
		FROM regions rg JOIN region_sets s ON s.id = rg.set_id JOIN assets a ON a.id = s.asset_id
		WHERE rg.id = $1 AND ($2::text IS NULL OR (a.owner_principal = $2::text AND a.lifecycle = 'active'))
		  AND (NOT $3::boolean OR NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined))`,
		id, ownerArg(v), readPath))
	if err != nil {
		return regions.Set{}, mapErr(wrapNotFound(err, "region"))
	}
	r, err := scanRegion(s.pool.QueryRow(ctx, `SELECT `+regionColumns+`
		FROM regions r LEFT JOIN region_outputs o ON o.region_id = r.id WHERE r.id = $1`, id))
	if err != nil {
		return regions.Set{}, mapErr(wrapNotFound(err, "region"))
	}
	set.Regions = []regions.Region{r}
	return set, nil
}

// RegionView returns a region visible to the viewer (owner or admin).
func (s *RegionStore) RegionView(ctx context.Context, v knowledge.Viewer, id string) (regions.Set, error) {
	if !corecontent.ValidUUID(id) {
		return regions.Set{}, fmt.Errorf("%w: region", jobs.ErrNotFound)
	}
	return s.regionVisible(ctx, v, id, true)
}

// MaxRegionSetsPage bounds a region set listing.
const MaxRegionSetsPage = 20

// RegionSets lists the newest detection sets of an asset revision visible
// to the viewer (revision 0: every revision), with regions and outputs.
func (s *RegionStore) RegionSets(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]regions.Set, error) {
	if !corecontent.ValidUUID(assetID) || revision < 0 {
		return nil, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	if limit < 1 || limit > MaxRegionSetsPage {
		limit = MaxRegionSetsPage
	}
	var visible bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM assets WHERE id = $1 AND lifecycle = 'active'
		AND ($2::text IS NULL OR owner_principal = $2::text) AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = assets.id AND qi.quarantined))`, assetID, ownerArg(v)).Scan(&visible); err != nil {
		return nil, mapErr(err)
	}
	if !visible {
		return nil, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	rows, err := s.pool.Query(ctx, `SELECT `+regionSetColumns+` FROM region_sets s JOIN assets a ON a.id = s.asset_id
		WHERE s.asset_id = $1 AND ($2 = 0 OR s.asset_revision = $2) ORDER BY s.created_at DESC, s.id LIMIT $3`, assetID, revision, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	sets, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (regions.Set, error) { return scanRegionSet(r) })
	if err != nil {
		return nil, mapErr(err)
	}
	for i := range sets {
		rows, err := s.pool.Query(ctx, `SELECT `+regionColumns+` FROM regions r LEFT JOIN region_outputs o ON o.region_id = r.id
			WHERE r.set_id = $1 ORDER BY r.region_key`, sets[i].ID)
		if err != nil {
			return nil, mapErr(err)
		}
		if sets[i].Regions, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (regions.Region, error) { return scanRegion(r) }); err != nil {
			return nil, mapErr(err)
		}
	}
	return sets, nil
}

// StoredPost returns the Booru post id and stored size of a verified
// stored revision (for reading the original back).
func (s *RegionStore) StoredPost(ctx context.Context, ref corecontent.RevisionRef) (int64, int64, error) {
	var post, size int64
	err := s.pool.QueryRow(ctx, `
		SELECT p.external_post_id, st.stored_size FROM asset_storage st JOIN booru_posts p ON p.id = st.booru_post_id
		JOIN assets a ON a.id = st.asset_id
		WHERE st.asset_id = $1 AND st.asset_revision = $2 AND st.state = 'stored' AND st.stored_sha256 = $3
		  AND a.lifecycle = 'active' AND a.generation = $4`, ref.AssetID, ref.Revision, ref.StoredSHA256[:], ref.Generation).Scan(&post, &size)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, 0, fmt.Errorf("%w: stored revision is no longer active", jobs.ErrInputInvalidated)
		}
		return 0, 0, mapErr(err)
	}
	return post, size, nil
}

// RegionResult is what a region child step commits.
type RegionResult = regions.OutputCommit

// CompleteRegion is the fenced commit of a region child step: in one
// transaction it records the crop artifact, the region observation, the
// optional region vector and the region output, and completes the step.
func (s *RegionStore) CompleteRegion(ctx context.Context, l jobs.Lease, r RegionResult) (regions.Output, error) {
	if err := r.Ref.Validate(); err != nil {
		return regions.Output{}, err
	}
	if (r.EmbeddingStatus == regions.EmbeddingStored) != (r.Vector != nil) {
		return regions.Output{}, fmt.Errorf("%w: embedding status %s", jobs.ErrInvalidArgument, r.EmbeddingStatus)
	}
	var space vectors.Space
	if r.Vector != nil {
		sp, fp, err := s.vs.Space(ctx, r.Vector.SpaceID)
		if err != nil {
			return regions.Output{}, err
		}
		if sp.Fingerprint() != fp {
			return regions.Output{}, fmt.Errorf("%w: stored fingerprint of space %q does not verify", jobs.ErrConflict, sp.ID)
		}
		m, err := s.vs.Member(ctx, sp.ID, r.Vector.ProfileID)
		if err != nil {
			return regions.Output{}, err
		}
		if !slices.Contains(m.Scopes, vectors.ScopeRegion) {
			return regions.Output{}, fmt.Errorf("%w: profile %q may not embed regions in space %q", knowledge.ErrIncompatibleSpace, m.ProfileID, sp.ID)
		}
		space = sp
	}
	var out regions.Output
	_, err := s.steps.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if err := bindJob(job, r.Ref); err != nil {
			return StepResult{}, err
		}
		if st.BranchInputRef != r.RegionID {
			return StepResult{}, fmt.Errorf("%w: step input is region %s, not %s", jobs.ErrInvalidArgument, st.BranchInputRef, r.RegionID)
		}
		if err := lockStoredRevision(ctx, tx, r.Ref); err != nil {
			return StepResult{}, err
		}
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM regions WHERE id = $1 AND asset_id = $2 AND asset_revision = $3)`,
			r.RegionID, r.Ref.AssetID, r.Ref.Revision).Scan(&ok); err != nil {
			return StepResult{}, mapErr(err)
		}
		if !ok {
			return StepResult{}, fmt.Errorf("%w: region %s is not a region of the bound revision", jobs.ErrInputInvalidated, r.RegionID)
		}
		if err := putProfile(ctx, tx, r.Profile); err != nil {
			return StepResult{}, err
		}
		a := r.Artifact
		if err := a.Validate(); err != nil {
			return StepResult{}, err
		}
		if err := insertArtifact(ctx, tx, st, a); err != nil {
			return StepResult{}, err
		}
		d := a.Transform.Digest()
		var sum []byte
		if err := tx.QueryRow(ctx, `SELECT id::text, sha256 FROM artifacts WHERE asset_id = $1 AND asset_revision = $2
			AND preprocess_profile_id = $3 AND region_key = $4 AND transform_digest = $5`,
			a.Source.AssetID, a.Source.Revision, a.PreprocessProfile, a.RegionKey, d[:]).Scan(&out.ArtifactID, &sum); err != nil {
			return StepResult{}, mapErr(err)
		}
		if string(sum) != string(a.SHA256[:]) {
			// Deterministic derivation: a replay must yield the same bytes.
			return StepResult{}, fmt.Errorf("%w: an existing crop artifact has other bytes", jobs.ErrConflict)
		}
		o := r.Observation
		o.ArtifactID = out.ArtifactID
		if err := o.Validate(); err != nil {
			return StepResult{}, err
		}
		links := append(slices.Clone(r.Links), evidence.Link{Relation: evidence.Supporting, RefKind: evidence.RefArtifact,
			RefID: out.ArtifactID, Note: "region crop"})
		id, err := insertObservationTx(ctx, tx, st, o, links)
		if err != nil {
			return StepResult{}, err
		}
		out.ObservationID = id
		if r.Vector != nil {
			e := *r.Vector
			e.Input.ArtifactID = out.ArtifactID
			if out.VectorID, err = insertEmbeddingTx(ctx, tx, st, space, e); err != nil {
				return StepResult{}, err
			}
		}
		out.EmbeddingStatus = r.EmbeddingStatus
		if err := tx.QueryRow(ctx, `
			INSERT INTO region_outputs (region_id, asset_id, asset_revision, artifact_id, observation_id, vector_id, embedding_status,
			    job_id, step_id, attempt, fencing_token)
			VALUES ($1, $2, $3, $4, $5, NULLIF($6, '')::uuid, $7, $8, $9, $10, $11) RETURNING created_at`,
			r.RegionID, r.Ref.AssetID, r.Ref.Revision, out.ArtifactID, out.ObservationID, out.VectorID, string(r.EmbeddingStatus),
			job.ID, st.ID, st.Attempt, st.FencingToken).Scan(&out.CreatedAt); err != nil {
			return StepResult{}, mapErr(fmt.Errorf("postgres: insert region output: %w", err))
		}
		res, _ := json.Marshal(map[string]any{"region_id": r.RegionID, "artifact_id": out.ArtifactID, "observation_id": out.ObservationID,
			"vector_id": out.VectorID, "embedding_status": out.EmbeddingStatus, "synthetic": a.Synthetic})
		return StepResult{Output: res}, nil
	})
	if err != nil {
		return regions.Output{}, err
	}
	return out, nil
}

// insertObservationTx inserts a worker observation and its links inside
// a step commit (the caller locked the stored revision).
func insertObservationTx(ctx context.Context, tx pgx.Tx, st jobs.Step, o evidence.Observation, links []evidence.Link) (string, error) {
	if err := o.Validate(); err != nil {
		return "", err
	}
	for _, k := range links {
		if err := k.Validate(); err != nil {
			return "", err
		}
	}
	var id string
	if err := tx.QueryRow(ctx, `
		INSERT INTO observations (asset_id, asset_revision, source_sha256, artifact_id, kind, source_kind, source_ref,
		    request_ref, value, score_kind, raw_score, job_id, step_id, attempt, fencing_token)
		VALUES ($1, $2, $3, NULLIF($4, '')::uuid, $5, $6, $7, NULLIF($8, ''), $9, $10, $11, $12, $13, $14, $15)
		RETURNING id::text`,
		o.Subject.AssetID, o.Subject.Revision, o.Subject.StoredSHA256[:], o.ArtifactID, o.Kind, o.SourceKind, o.SourceRef,
		o.RequestRef, []byte(o.Value), o.ScoreKind, o.RawScore, st.JobID, st.ID, st.Attempt, st.FencingToken).Scan(&id); err != nil {
		return "", mapErr(fmt.Errorf("postgres: insert observation: %w", err))
	}
	for _, k := range links {
		if _, err := tx.Exec(ctx, `
			INSERT INTO observation_evidence (observation_id, relation, ref_kind, ref_id, note)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, id, k.Relation, k.RefKind, k.RefID, k.Note); err != nil {
			return "", mapErr(err)
		}
	}
	return id, nil
}

// insertEmbeddingTx inserts a vector inside a step commit, idempotent on
// its input key (an equal vector is reused; a different one conflicts).
// The caller verified the space fingerprint and the member's scope.
func insertEmbeddingTx(ctx context.Context, tx pgx.Tx, st jobs.Step, sp vectors.Space, e vectors.Embedding) (string, error) {
	if err := e.Validate(sp); err != nil {
		return "", err
	}
	src := e.Input.Source
	if src == nil {
		return "", fmt.Errorf("%w: embedding source is required", jobs.ErrInvalidArgument)
	}
	key := e.Input.Key()
	vec := FormatVector(e.Vector)
	var id string
	err := tx.QueryRow(ctx, `
		INSERT INTO embedding_vectors (space_id, profile_id, dimension, input_scope, input_key, asset_id, asset_revision,
		    source_sha256, artifact_id, embedding, job_id, step_id, attempt, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, '')::uuid, $10::text::public.vector, $11, $12, $13, $14)
		ON CONFLICT (space_id, profile_id, input_key) DO NOTHING
		RETURNING id::text`,
		e.SpaceID, e.ProfileID, sp.Dimension, e.Input.Scope, key[:], src.AssetID, src.Revision, src.StoredSHA256[:],
		e.Input.ArtifactID, vec, st.JobID, st.ID, st.Attempt, st.FencingToken).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", mapVectorErr(err)
	}
	var same bool
	if err := tx.QueryRow(ctx, `SELECT id::text, embedding = $4::text::public.vector FROM embedding_vectors
		WHERE space_id = $1 AND profile_id = $2 AND input_key = $3`, e.SpaceID, e.ProfileID, key[:], vec).Scan(&id, &same); err != nil {
		return "", mapErr(err)
	}
	if !same {
		return "", fmt.Errorf("%w: a different vector exists for this input", jobs.ErrConflict)
	}
	return id, nil
}

var _ regions.Store = (*RegionStore)(nil)
