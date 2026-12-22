package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

type fakeStore struct {
	preErr, commitErr error
	committed         bool
}

func (f *fakeStore) StoredRevisionOf(context.Context, jobs.Job) (postgres.StoredRevision, error) {
	return postgres.StoredRevision{}, f.preErr
}

func (f *fakeStore) CompleteVerifyStored(context.Context, jobs.Lease) (postgres.StoredRevision, error) {
	f.committed = true
	return postgres.StoredRevision{}, f.commitErr
}

func task(plan string) worker.Task {
	return worker.Task{Job: jobs.Job{PlanVersion: plan}, Step: jobs.Step{Name: jobs.P2VerifyStoredStep}}
}

func TestVerifyStored(t *testing.T) {
	ctx := context.Background()
	st := &fakeStore{}
	h, _ := NewVerifyStored(st)
	c, err := h.Handle(ctx, task(jobs.P2SemanticPlanVersion))
	if err != nil || c(ctx, jobs.Lease{}) != nil || !st.committed {
		t.Fatalf("happy = %v", err)
	}
	var f *worker.Failure
	if _, err := h.Handle(ctx, task(jobs.P0PlanVersion)); !errors.As(err, &f) || f.Class != jobs.ClassInvalidInput {
		t.Fatalf("wrong plan = %v", err)
	}
	st.preErr = postgres.ErrNotStored
	if _, err := h.Handle(ctx, task(jobs.P2SemanticPlanVersion)); !errors.As(err, &f) || f.Class != jobs.ClassDataIntegrity ||
		f.Category != jobs.CategoryPermanent {
		t.Fatalf("not stored = %v", err)
	}
	st.preErr = jobs.ErrInputInvalidated
	if _, err := h.Handle(ctx, task(jobs.P2SemanticPlanVersion)); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("invalidated = %v", err)
	}
	st.preErr, st.commitErr = nil, postgres.ErrNotStored
	c, _ = h.Handle(ctx, task(jobs.P2SemanticPlanVersion))
	if err := c(ctx, jobs.Lease{}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("commit not stored = %v", err)
	}
}
