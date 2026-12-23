package postgres

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationJobList(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	var ids []string
	for i := range 5 {
		j, _ := f.createJob(t, fmt.Sprintf("k%d", i), 3)
		ids = append(ids, j.ID)
	}
	other := f.newJobRequest("k0", 3)
	other.Principal = "other"
	oj, _, err := f.jobs.Create(ctx, other)
	if err != nil {
		t.Fatal(err)
	}

	// Keyset pages for one principal: complete, ordered, no duplicates.
	var seen []string
	var after *jobs.JobCursor
	for {
		page, err := f.jobs.List(ctx, jobs.JobListQuery{Principal: "dev", Limit: 2, After: after})
		if err != nil {
			t.Fatal(err)
		}
		for i, j := range page {
			if j.Principal != "dev" {
				t.Fatalf("foreign job listed: %+v", j)
			}
			if i > 0 && (j.CreatedAt.After(page[i-1].CreatedAt) ||
				j.CreatedAt.Equal(page[i-1].CreatedAt) && j.ID > page[i-1].ID) {
				t.Fatal("page not ordered newest first")
			}
			seen = append(seen, j.ID)
		}
		if len(page) < 2 {
			break
		}
		last := page[len(page)-1]
		after = &jobs.JobCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	if len(seen) != 5 {
		t.Fatalf("listed %d jobs, want 5: %v", len(seen), seen)
	}
	uniq := map[string]bool{}
	for _, id := range seen {
		uniq[id] = true
	}
	for _, id := range ids {
		if !uniq[id] {
			t.Fatalf("job %s missing", id)
		}
	}
	all, err := f.jobs.List(ctx, jobs.JobListQuery{Limit: 100})
	if err != nil || len(all) != 6 {
		t.Fatalf("all = %d, %v", len(all), err)
	}
	if _, err := f.jobs.RequestCancel(ctx, oj.ID); err != nil {
		t.Fatal(err)
	}
	canceled, err := f.jobs.List(ctx, jobs.JobListQuery{State: jobs.StateCanceled, Limit: 10})
	if err != nil || len(canceled) != 1 || canceled[0].ID != oj.ID {
		t.Fatalf("state filter = %+v, %v", canceled, err)
	}
	if _, err := f.jobs.List(ctx, jobs.JobListQuery{Limit: MaxJobPage + 1}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("oversized page = %v", err)
	}
}

func TestIntegrationReadSide(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)

	a, err := f.assets.GetBySourceKey(ctx, jobs.SourceFixture, "images/cat.png")
	if err != nil || a.ID != f.asset.ID || a.Revision != 1 {
		t.Fatalf("by key = %+v, %v", a, err)
	}
	if _, err := f.assets.GetBySourceKey(ctx, jobs.SourceFixture, "images/none.png"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("unknown key = %v", err)
	}
	if _, err := f.jobs.Get(ctx, "not-a-uuid"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("malformed id = %v", err)
	}

	results := NewResultStore(f.pool)
	status := NewStatusStore(f.pool)
	if _, err := results.EffectiveEmbedding(ctx, f.asset.ID, 1, f.profile.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("no embedding yet = %v", err)
	}
	j1, s1 := f.createJob(t, "a", 3)
	_, s2 := f.createJob(t, "b", 3)
	if got, err := f.jobs.FindByKey(ctx, "dev", "POST/v1/jobs", "a"); err != nil || got.ID != j1.ID {
		t.Fatalf("find by key = %+v, %v", got, err)
	}
	if _, err := f.jobs.FindByKey(ctx, "other", "POST/v1/jobs", "a"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("find by key of another principal = %v", err)
	}
	l1 := f.claim(t, f.queue(t, s1.ID), "w-1", time.Minute)
	f.queue(t, s2.ID)

	ws, err := status.ActiveWorkers(ctx, 10)
	if err != nil || len(ws) != 1 || ws[0].Owner != "w-1" || ws[0].ActiveSteps != 1 || ws[0].LeaseExpiresAt.IsZero() {
		t.Fatalf("workers = %+v, %v", ws, err)
	}
	st, err := status.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Jobs[jobs.StateRunning] != 1 || st.Jobs[jobs.StateQueued] != 1 || st.Steps[jobs.StateRunning] != 1 ||
		st.OutboxPending != 2 || st.ActiveLeaseOwners != 1 || st.OldestOutboxPendingAge <= 0 || st.OldestQueuedStepAge <= 0 {
		t.Fatalf("stats = %+v", st)
	}

	if _, err := f.steps.CompleteEmbedding(ctx, l1, goodVector); err != nil {
		t.Fatal(err)
	}
	e, err := results.EffectiveEmbedding(ctx, f.asset.ID, 1, f.profile.ID)
	if err != nil || e.JobID != j1.ID || e.Dimension != testDim || e.ProfileID != f.profile.ID || e.StepID != s1.ID {
		t.Fatalf("embedding = %+v, %v", e, err)
	}
	if ws, err := status.ActiveWorkers(ctx, 10); err != nil || len(ws) != 0 {
		t.Fatalf("workers after completion = %+v, %v", ws, err)
	}
	if _, err := status.ActiveWorkers(ctx, 0); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatal("zero limit accepted")
	}
}

// Readiness fails before migration (schema not migrated) and passes after.
func TestIntegrationReadiness(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	r, err := NewReadiness(pool, testSchema(t, pool))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(ctx); !errors.Is(err, ErrSchemaNotMigrated) {
		t.Fatalf("before migration = %v", err)
	}
	ms, _ := Migrations()
	if _, err := testMigrator(t, pool, ms[:2]).Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(ctx); !errors.Is(err, ErrSchemaNotMigrated) {
		t.Fatalf("partially migrated = %v", err)
	}
	m, _ := NewMigrator(pool, testSchema(t, pool), nil)
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(ctx); err != nil {
		t.Fatalf("after migration = %v", err)
	}
}
