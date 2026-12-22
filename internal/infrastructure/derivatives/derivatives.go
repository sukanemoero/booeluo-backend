// Package derivatives implements providerstep.DerivativeSource over the
// artifacts the attributes step committed: the whole-jpeg-1536.v1
// derivative of a verified stored revision (EXIF orientation applied,
// long side <= 1536, metadata stripped, produced in the isolated decoder)
// whose bytes live in the content-addressed artifact store.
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

// WholeProfile is the preprocessing profile of the remote-model input.
const WholeProfile = "whole-jpeg-1536.v1"

// DefaultMaxBytes bounds one derivative read (the profile caps 4 MiB).
const DefaultMaxBytes = 4 << 20

// Lister lists a revision's active artifacts
// (postgres.AttributesStore.Artifacts).
type Lister interface {
	Artifacts(ctx context.Context, assetID string, revision int) ([]content.Artifact, error)
}

// Reader reads artifact bytes and verifies their digest
// (artifactfs.Store.Read).
type Reader interface {
	Read(ref string, max int64) ([]byte, error)
}

// Source is the DerivativeSource.
type Source struct {
	Artifacts Lister
	Files     Reader
	MaxBytes  int64
	// Conditional selects only the versioned v2 artifact; never fall back
	// to a legacy input for an incompatible model/vector profile.
	Conditional bool
}

var _ providerstep.DerivativeSource = (*Source)(nil)

// WholeImage returns the whole-image derivative of ref: jobs.ErrNotFound
// when it does not exist (yet), jobs.ErrInputInvalidated when the asset
// moved to another generation, jobs.ErrInputMismatch when the stored
// bytes do not match the manifest.
func (s *Source) WholeImage(ctx context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	arts, err := s.Artifacts.Artifacts(ctx, ref.AssetID, ref.Revision)
	if err != nil {
		return providerstep.Derivative{}, err
	}
	max := s.MaxBytes
	if max <= 0 {
		max = DefaultMaxBytes
	}
	profile := WholeProfile
	if s.Conditional {
		profile = content.WholeConditionalProfile
	}
	for _, a := range arts {
		if a.PreprocessProfile != profile || a.RegionKey != "" || a.Synthetic {
			continue
		}
		if a.Source.StoredSHA256 != ref.StoredSHA256 {
			continue
		}
		if a.Source.Generation != ref.Generation {
			return providerstep.Derivative{}, fmt.Errorf("%w: asset generation %d, derivative read at %d",
				jobs.ErrInputInvalidated, a.Source.Generation, ref.Generation)
		}
		if a.Size > max {
			return providerstep.Derivative{}, fmt.Errorf("%w: derivative exceeds %d bytes", jobs.ErrInvalidArgument, max)
		}
		data, err := s.Files.Read(a.StorageRef, max)
		if errors.Is(err, artifactfs.ErrDigestMismatch) {
			return providerstep.Derivative{}, fmt.Errorf("%w: %v", jobs.ErrInputMismatch, err)
		}
		if err != nil {
			// Unreadable (volume not mounted, I/O): transient.
			return providerstep.Derivative{}, fmt.Errorf("derivative unreadable: %w", err)
		}
		d := providerstep.Derivative{Artifact: a, Data: data}
		if _, err := d.Image(); err != nil {
			return providerstep.Derivative{}, err
		}
		return d, nil
	}
	return providerstep.Derivative{}, fmt.Errorf("%w: no %s derivative for the stored revision", jobs.ErrNotFound, profile)
}
