package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// RegionReadService is the read facade of the region and comparison API
// routes (api.RegionService).
type RegionReadService struct {
	Regions     *RegionStore
	Comparisons *ComparisonStore
	Transfers   *TransferStore
}

// NewRegionReadService returns the facade over pool.
func NewRegionReadService(pool *pgxpool.Pool) *RegionReadService {
	return &RegionReadService{Regions: NewRegionStore(pool), Comparisons: NewComparisonStore(pool), Transfers: NewTransferStore(pool)}
}

// RegionSets lists region sets, with snapshot-local geometric proposals.
func (s *RegionReadService) RegionSets(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]regions.Set, error) {
	sets, err := s.Regions.RegionSets(ctx, v, assetID, revision, limit)
	if err != nil {
		return nil, err
	}
	for i := range sets {
		if err := s.bindSubjects(ctx, v, &sets[i]); err != nil {
			return nil, err
		}
	}
	return sets, nil
}

// RegionView returns one region; compute mutual uniqueness against the
// entire set, then retain only that region's proposed bindings.
func (s *RegionReadService) RegionView(ctx context.Context, v knowledge.Viewer, id string) (regions.Set, error) {
	set, err := s.Regions.RegionView(ctx, v, id)
	if err != nil {
		return set, err
	}
	one := set.Regions
	set.Regions, err = s.Regions.allSetRegions(ctx, set.ID)
	if err != nil {
		return set, err
	}
	if err := s.bindSubjects(ctx, v, &set); err != nil {
		return set, err
	}
	bindings := set.SubjectBindings[:0]
	for _, b := range set.SubjectBindings {
		if b.RegionID == id {
			bindings = append(bindings, b)
		}
	}
	set.SubjectBindings = bindings
	set.Regions = one
	return set, nil
}

func (s *RegionReadService) bindSubjects(ctx context.Context, v knowledge.Viewer, set *regions.Set) error {
	if set.Synthetic || !set.Detected || set.InputArtifactID == "" {
		return nil
	}
	sn, err := NewSemanticStore(s.Regions.pool).CurrentSnapshot(ctx, v, set.Ref.AssetID, set.Ref.Revision)
	if errors.Is(err, jobs.ErrNotFound) || errors.Is(err, jobs.ErrInputInvalidated) {
		return nil
	}
	if err != nil {
		return err
	}
	sources, err := provider.SubjectSources(sn.Content)
	if err != nil {
		return err
	}
	for _, src := range sources {
		set.SubjectBindings = append(set.SubjectBindings, regions.BindSubjects(*set, sn.ID, src)...)
	}
	return nil
}

// ComparisonRuns lists comparison runs.
func (s *RegionReadService) ComparisonRuns(ctx context.Context, v knowledge.Viewer, assetID string, limit int) ([]comparison.Run, int, error) {
	return s.Comparisons.Runs(ctx, v, assetID, limit)
}

// ComparisonPair returns one pair.
func (s *RegionReadService) ComparisonPair(ctx context.Context, v knowledge.Viewer, id string) (comparison.PairView, error) {
	return s.Comparisons.PairView(ctx, v, id)
}

// TransferApproval returns the newest approval.
func (s *RegionReadService) TransferApproval(ctx context.Context, v knowledge.Viewer, assetID string) (transfer.Approval, error) {
	return s.Transfers.Approval(ctx, v, assetID)
}

// LatestClassification returns the newest active model classification
// observation of the revision (nil, nil when none), for the region and
// comparison selection conditions.
func (s *RegionStore) LatestClassification(ctx context.Context, ref corecontent.RevisionRef) (*provider.Classification, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT value FROM observations WHERE asset_id = $1 AND asset_revision = $2 AND source_sha256 = $3
		AND kind = 'classification' AND source_kind = 'model' AND lifecycle = 'active' ORDER BY created_at DESC, id DESC LIMIT 1`,
		ref.AssetID, ref.Revision, ref.StoredSHA256[:]).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, mapErr(err)
	}
	var c provider.Classification
	if json.Unmarshal(raw, &c) != nil || provider.ValidateClassification(c) != nil {
		// An unreadable classification is treated as missing.
		return nil, nil
	}
	return &c, nil
}
