package main

import (
	"context"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/fixturefs"
)

// stagedInputs reads staged_upload inputs from the staging root through
// the verified, read-only fixturefs reader (os.Root confinement, regular
// file, size and SHA-256 checked before any byte is returned).
// Only staged_upload inputs are read; every other source type is refused.
type stagedInputs struct {
	in *fixturefs.Inputs
}

func openStagedInputs(stagingRoot string, maxBytes int64) (*stagedInputs, error) {
	// The fixture root argument is required by OpenInputs; the staging
	// root is passed so nothing else is opened (fixture inputs are refused
	// below).
	in, err := fixturefs.OpenInputs(stagingRoot, stagingRoot, maxBytes)
	if err != nil {
		return nil, err
	}
	return &stagedInputs{in: in}, nil
}

// Read implements ingestion.Input.
func (s *stagedInputs) Read(ctx context.Context, c jobs.AssetContent) ([]byte, error) {
	if c.SourceType != jobs.SourceStagedUpload {
		return nil, fmt.Errorf("%w: %s", jobs.ErrInputUnavailable, c.SourceType)
	}
	return s.in.Read(ctx, c)
}

// Close releases the root.
func (s *stagedInputs) Close() error { return s.in.Close() }
