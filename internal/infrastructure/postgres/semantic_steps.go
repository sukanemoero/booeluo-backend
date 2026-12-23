package postgres

// Fenced step committers of the p2 semantic plan (integration C1): the
// vision observations and the whole-image vector are written together
// with the step completion in ONE transaction through the runtime's
// generic StepStore.CompleteStepWith (owner/token/generation/lease,
// cancel and active-input checks, job_step_results, events, job refresh).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// MaxStepObservations bounds the observations of one step commit.
const MaxStepObservations = 64

// LinkedObservation is one observation with its evidence links.
type LinkedObservation struct {
	Observation evidence.Observation
	Links       []evidence.Link
}

// boundToJob checks that ref is the job's revision at its generation.
func boundToJob(job jobs.Job, ref corecontent.RevisionRef) error {
	if ref.AssetID != job.AssetID || ref.Revision != job.AssetRevision || ref.Generation != job.AssetGeneration {
		return fmt.Errorf("%w: subject is not the job's revision", jobs.ErrInvalidArgument)
	}
	return nil
}

// CompleteObservations commits the observations of a step attempt and
// completes the step in one fenced transaction (vision.Committer). Every
// observation's subject must be the job's stored revision.
func (s *SemanticStore) CompleteObservations(ctx context.Context, l jobs.Lease, obs []LinkedObservation) error {
	if len(obs) == 0 || len(obs) > MaxStepObservations {
		return fmt.Errorf("%w: 1..%d observations per step", jobs.ErrInvalidArgument, MaxStepObservations)
	}
	for _, o := range obs {
		if err := validateObservation(o.Observation, o.Links); err != nil {
			return err
		}
	}
	_, err := NewStepStore(s.pool).CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		locked := map[corecontent.RevisionRef]bool{}
		kinds := map[string]int{}
		for _, o := range obs {
			ref := o.Observation.Subject
			if err := boundToJob(job, ref); err != nil {
				return StepResult{}, err
			}
			if !locked[ref] {
				if err := lockStoredRevision(ctx, tx, ref); err != nil {
					return StepResult{}, err
				}
				locked[ref] = true
			}
			if _, err := insertObservation(ctx, tx, &l, o.Observation, o.Links); err != nil {
				return StepResult{}, mapErr(err)
			}
			kinds[string(o.Observation.Kind)]++
		}
		out, err := json.Marshal(map[string]any{"observations": len(obs), "kinds": kinds})
		return StepResult{Output: out}, err
	})
	return err
}

// CompleteVector commits a step's vector and completes the step in one
// fenced transaction (embedding.VectorCommitter). Idempotent on (space,
// profile, input key); the source must be the job's stored revision.
func (s *VectorStore) CompleteVector(ctx context.Context, l jobs.Lease, e vectors.Embedding) error {
	if e.Input.Source == nil {
		return fmt.Errorf("%w: a step vector needs its source revision", jobs.ErrInvalidArgument)
	}
	sp, err := s.prepareEmbedding(ctx, e)
	if err != nil {
		return err
	}
	_, err = NewStepStore(s.pool).CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		if err := boundToJob(job, *e.Input.Source); err != nil {
			return StepResult{}, err
		}
		id, created, err := insertEmbedding(ctx, tx, &l, sp, e)
		if err != nil {
			return StepResult{}, err
		}
		out, err := json.Marshal(map[string]any{"vector_id": id, "space_id": e.SpaceID, "profile_id": e.ProfileID,
			"input_scope": e.Input.Scope, "created": created})
		return StepResult{Output: out}, err
	})
	return err
}

// StepVector is the vector a job's step committed (its step result) when
// it is still active and bound to the job's current stored revision.
type StepVector struct {
	VectorID string
	SpaceID  string
}

// JobStepVector returns the active vector committed by the static step
// stepName of job (jobs.ErrNotFound when the step committed none,
// jobs.ErrInputInvalidated when the vector is no longer active).
func (s *VectorStore) JobStepVector(ctx context.Context, job jobs.Job, stepName string) (StepVector, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT r.result FROM job_steps st JOIN job_step_results r ON r.step_id = st.id
		WHERE st.job_id = $1 AND st.name = $2 AND st.parent_step_id IS NULL AND st.state = 'succeeded'`,
		job.ID, stepName).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return StepVector{}, fmt.Errorf("%w: step %s committed no vector", jobs.ErrNotFound, stepName)
	}
	if err != nil {
		return StepVector{}, mapErr(err)
	}
	var res struct {
		VectorID string `json:"vector_id"`
		SpaceID  string `json:"space_id"`
	}
	if err := json.Unmarshal(raw, &res); err != nil || !corecontent.ValidUUID(res.VectorID) {
		return StepVector{}, fmt.Errorf("%w: step %s result carries no vector", jobs.ErrNotFound, stepName)
	}
	var lifecycle, space string
	var asset string
	var rev int
	err = s.pool.QueryRow(ctx, `SELECT lifecycle, space_id, coalesce(asset_id::text, ''), coalesce(asset_revision, 0)
		FROM embedding_vectors WHERE id = $1`, res.VectorID).Scan(&lifecycle, &space, &asset, &rev)
	if err != nil {
		return StepVector{}, mapErr(wrapNotFound(err, "vector"))
	}
	if asset != job.AssetID || rev != job.AssetRevision || space != res.SpaceID {
		return StepVector{}, fmt.Errorf("%w: vector is not bound to the job's revision", jobs.ErrInvalidArgument)
	}
	if lifecycle != "active" {
		return StepVector{}, fmt.Errorf("%w: vector is %s", jobs.ErrInputInvalidated, lifecycle)
	}
	return StepVector{VectorID: res.VectorID, SpaceID: space}, nil
}

// SemanticSteps bundles the committers for a worker (one pool).
type SemanticSteps struct {
	Semantic *SemanticStore
	Vectors  *VectorStore
	Steps    *StepStore
}

// NewSemanticSteps returns the p2 semantic step adapters over pool.
func NewSemanticSteps(pool *pgxpool.Pool) SemanticSteps {
	return SemanticSteps{Semantic: NewSemanticStore(pool), Vectors: NewVectorStore(pool), Steps: NewStepStore(pool)}
}
