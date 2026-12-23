package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// JobRegionArtifacts includes only genuine crops committed by this job's
// region fan-out. Never embed synthetic rectangles or another job's crops.
func (s *RegionStore) JobRegionArtifacts(ctx context.Context, ref corecontent.RevisionRef, jobID string) ([]string, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	if !corecontent.ValidUUID(jobID) {
		return nil, jobs.ErrInvalidArgument
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT a.id::text
        FROM region_sets s JOIN regions r ON r.set_id=s.id
        JOIN region_outputs o ON o.region_id=r.id AND o.job_id=s.job_id
        JOIN artifacts a ON a.id=o.artifact_id
        WHERE s.job_id=$1 AND s.asset_id=$2 AND s.asset_revision=$3 AND s.source_sha256=$4
          AND s.detected AND NOT s.synthetic AND NOT r.synthetic AND NOT a.synthetic
          AND a.lifecycle='active' AND a.source_sha256=$4
        ORDER BY a.id::text LIMIT $5`, jobID, ref.AssetID, ref.Revision, ref.StoredSHA256[:], jobs.P2V3MaxRegions+1)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// CompleteVectors is an atomic, lease-fenced batch commit. The source,
// profile and space are verified for every vector. No partial batch is
// published on a failed insert or a stale snapshot/crop.
func (s *VectorStore) CompleteVectors(ctx context.Context, l jobs.Lease, es []vectors.Embedding) error {
	if len(es) < 1 || len(es) > 8 {
		return fmt.Errorf("%w: representation batch size", jobs.ErrInvalidArgument)
	}
	seen := map[[32]byte]bool{}
	spaces := make([]vectors.Space, len(es))
	for i, e := range es {
		if e.Input.Source == nil || e.SpaceID != es[0].SpaceID || e.ProfileID != es[0].ProfileID || e.Input.Scope != es[0].Input.Scope || seen[e.Input.Key()] {
			return fmt.Errorf("%w: inconsistent representation batch", jobs.ErrInvalidArgument)
		}
		seen[e.Input.Key()] = true
		sp, err := s.prepareEmbedding(ctx, e)
		if err != nil {
			return err
		}
		spaces[i] = sp
	}
	_, err := NewStepStore(s.pool).CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		out := make([]map[string]any, 0, len(es))
		for i, e := range es {
			if st.ProfileID != e.ProfileID {
				return StepResult{}, fmt.Errorf("%w: representation profile mismatch", jobs.ErrConflict)
			}
			if err := boundToJob(job, *e.Input.Source); err != nil {
				return StepResult{}, err
			}
			if e.Input.ArtifactID != "" {
				var ok bool
				err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM artifacts a WHERE a.id=$1 AND a.asset_id=$2 AND a.asset_revision=$3
                  AND a.source_sha256=$4 AND a.lifecycle='active' AND NOT a.synthetic)`, e.Input.ArtifactID, e.Input.Source.AssetID, e.Input.Source.Revision, e.Input.Source.StoredSHA256[:]).Scan(&ok)
				if err != nil {
					return StepResult{}, mapErr(err)
				}
				if !ok {
					return StepResult{}, jobs.ErrInputInvalidated
				}
			}
			id, created, err := insertEmbedding(ctx, tx, &l, spaces[i], e)
			if err != nil {
				return StepResult{}, err
			}
			out = append(out, map[string]any{"vector_id": id, "input_scope": e.Input.Scope, "snapshot_id": e.Input.SnapshotID, "subject_ref": e.Input.SubjectRef, "artifact_id": e.Input.ArtifactID, "created": created})
		}
		raw, err := json.Marshal(map[string]any{"space_id": es[0].SpaceID, "profile_id": es[0].ProfileID, "vectors": out})
		return StepResult{Output: raw}, err
	})
	return err
}

// allSetRegions supplies the complete set for mutual-uniqueness checks,
// including when the detail API originally loaded only one region.
func (s *RegionStore) allSetRegions(ctx context.Context, setID string) ([]regions.Region, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+regionColumns+` FROM regions r LEFT JOIN region_outputs o ON o.region_id=r.id WHERE r.set_id=$1 ORDER BY r.region_key`, setID)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (regions.Region, error) { return scanRegion(r) })
}
