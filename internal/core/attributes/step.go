package attributes

// S2 security-image (additive): the attributes step's persistence port.

import (
	"context"
	"errors"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Target is the verified stored binding of an attributes attempt.
type Target struct {
	Ref        content.RevisionRef
	Instance   booru.InstanceID
	PostID     int64
	StoredSize int64
	Native bool
}

// Result is what one attributes attempt commits.
type Result struct {
	Measurement    Measurement
	Fingerprint *relationships.Fingerprint
	Classification Classification
	Profiles       []content.PreprocessProfile
	Artifacts      []content.Artifact
}

// Committed reports what the commit recorded.
type Committed struct {
	MeasurementID string
	// Created is false when the measurement already existed (replay).
	Created bool
}

// ErrNotStored: the revision has no verified stored binding.
var ErrNotStored = errors.New("attributes: revision is not stored")

// StepStore is the attributes step's fenced persistence.
type StepStore interface {
	// Target returns the verified stored binding (a canceled step yields
	// jobs.ErrCanceled, an inactive input jobs.ErrInputInvalidated, a
	// revision that is not stored ErrNotStored).
	Target(ctx context.Context, l jobs.Lease) (Target, error)
	// Complete records r and succeeds the step in one fenced transaction.
	Complete(ctx context.Context, l jobs.Lease, r Result) (Committed, error)
}
