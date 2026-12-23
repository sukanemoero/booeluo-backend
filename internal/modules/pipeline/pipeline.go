// Package pipeline holds runtime-owned pipeline steps that carry no image
// or provider logic. verify_stored (plan p2-semantic-v1) re-reads the
// durable storage record of the job's revision after ingestion and records
// the verified stored identity (asset, revision, generation, stored
// SHA-256) as its step result, so every analysis branch binds to the same
// verified stored bytes.
package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// StoredStore is the durable access verify_stored needs (postgres.StepStore).
type StoredStore interface {
	StoredRevisionOf(ctx context.Context, job jobs.Job) (postgres.StoredRevision, error)
	CompleteVerifyStored(ctx context.Context, l jobs.Lease) (postgres.StoredRevision, error)
}

// Error codes of verify_stored.
const (
	CodeNotStored = "storage_not_verified"
	CodeWrongPlan = "plan_mismatch"
)

// VerifyStored is the worker.Handler of the verify_stored step.
type VerifyStored struct{ store StoredStore }

// NewVerifyStored returns the handler.
func NewVerifyStored(store StoredStore) (*VerifyStored, error) {
	if store == nil {
		return nil, errors.New("pipeline: store is required")
	}
	return &VerifyStored{store: store}, nil
}

// Step implements worker.Handler.
func (h *VerifyStored) Step() string { return jobs.P2VerifyStoredStep }

// Handle checks that the revision is verified as stored and returns the
// fenced commit that records it. A revision that is not stored after a
// succeeded ingestion step is a data-integrity failure (permanent, review).
func (h *VerifyStored) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if !jobs.VerifiesStored(t.Job.PlanVersion) || t.Step.Name != jobs.P2VerifyStoredStep {
		return nil, worker.Classified(jobs.ClassInvalidInput, CodeWrongPlan,
			"verify_stored runs only in plans that store their input", nil)
	}
	if _, err := h.store.StoredRevisionOf(ctx, t.Job); err != nil {
		return nil, classify(err)
	}
	return func(ctx context.Context, l jobs.Lease) error {
		_, err := h.store.CompleteVerifyStored(ctx, l)
		if errors.Is(err, postgres.ErrNotStored) {
			return fmt.Errorf("%w: %w", jobs.ErrInvalidArgument, err)
		}
		return err
	}, nil
}

func classify(err error) error {
	switch {
	case errors.Is(err, postgres.ErrNotStored):
		return worker.Classified(jobs.ClassDataIntegrity, CodeNotStored,
			"the revision is not verified as stored although ingestion succeeded", err)
	case errors.Is(err, jobs.ErrInputInvalidated):
		return err
	}
	return worker.Classified(jobs.ClassTransient, worker.CodeHandlerError, "storage record could not be read", err)
}
