package derivatives

import (
	"context"
	"errors"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
)

// RegionImage resolves a specific committed non-synthetic crop, never a
// model-controlled filename or a crop inferred from the current snapshot.
func (s *Source) RegionImage(ctx context.Context, ref content.RevisionRef, id string) (providerstep.Derivative, error) {
	if !content.ValidUUID(id) {
		return providerstep.Derivative{}, jobs.ErrInvalidArgument
	}
	arts, err := s.Artifacts.Artifacts(ctx, ref.AssetID, ref.Revision)
	if err != nil {
		return providerstep.Derivative{}, err
	}
	max := s.MaxBytes
	if max <= 0 {
		max = DefaultMaxBytes
	}
	profile := "region-jpeg-1024.v1"
	if s.Conditional {
		profile = content.RegionConditionalProfile
	}
	for _, a := range arts {
		if a.ID != id {
			continue
		}
		if a.Source != ref || a.PreprocessProfile != profile || a.Synthetic || a.RegionKey == "" || a.Transform.Crop == nil {
			return providerstep.Derivative{}, jobs.ErrInputInvalidated
		}
		if a.Size > max {
			return providerstep.Derivative{}, fmt.Errorf("%w: region exceeds byte bound", jobs.ErrInvalidArgument)
		}
		data, err := s.Files.Read(a.StorageRef, max)
		if errors.Is(err, artifactfs.ErrDigestMismatch) {
			return providerstep.Derivative{}, fmt.Errorf("%w: %v", jobs.ErrInputMismatch, err)
		}
		if err != nil {
			return providerstep.Derivative{}, err
		}
		d := providerstep.Derivative{Artifact: a, Data: data}
		if _, err := d.Image(); err != nil {
			return providerstep.Derivative{}, err
		}
		return d, nil
	}
	return providerstep.Derivative{}, jobs.ErrNotFound
}
