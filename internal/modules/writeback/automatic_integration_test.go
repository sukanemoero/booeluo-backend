package writeback_test

import (
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/wbtest"
)

func (e *env) automatic() *writeback.Service {
	e.t.Helper()
	s := e.svc(writeback.Options{Automatic: true, Mode: writeback.ModeGuardedAuto, Policy: writeback.UnionPolicy(), Production: true})
	if err := s.Bootstrap(wbtest.Ctx(e.t), true); err != nil {
		e.t.Fatal(err)
	}
	return s
}
func (e *env) enqueue(key, snapshot string, epoch int64) {
	e.t.Helper()
	ctx := wbtest.Ctx(e.t)
	err := postgres.WithTx(ctx, e.pool, func(tx pgx.Tx) error {
		return postgres.EnqueueWriteback(ctx, tx, key, "", "", e.asset.ID, snapshot, "admin", e.asset.Revision, e.asset.Generation, epoch)
	})
	if err != nil {
		e.t.Fatal(err)
	}
}
func TestAutomaticUnionDurableEpochAndSuppression(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.automatic()
	e.booru.guard = 2
	snapshot := wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, snapContent)
	e.enqueue("first", snapshot, 1)
	e.enqueue("first", snapshot, 1)
	if _, err := s.Run(ctx, 16); err != nil {
		t.Fatal(err)
	}
	if got := e.booru.tags(7); !slices.Equal(got, []string{"blue_sky", "cloud", "manual_a", "manual_b"}) {
		t.Fatalf("automatic union %v", got)
	}
	if n := e.booru.writeCount(); n != 1 {
		t.Fatalf("writes=%d", n)
	}
	if _, err := s.Run(ctx, 16); err != nil || e.booru.writeCount() != 1 {
		t.Fatalf("replay %v", err)
	}
	// Disable after enqueue. Re-enable does not resurrect the old epoch.
	snapshot = wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, `{"tags":[{"namespace":"general","tag":"new_tag","state":"accepted_by_policy"}],"entities":[]}`)
	e.enqueue("old_epoch", snapshot, 1)
	off, err := s.SetEnabled(ctx, false, "admin")
	if err != nil || off.Enabled || off.Revision != 2 {
		t.Fatalf("off: %+v %v", off, err)
	}
	same, err := s.SetEnabled(ctx, false, "admin")
	if err != nil || same.Revision != 2 {
		t.Fatalf("idempotent off: %+v %v", same, err)
	}
	on, err := s.SetEnabled(ctx, true, "admin")
	if err != nil || !on.Enabled || on.Revision != 3 {
		t.Fatalf("on: %+v %v", on, err)
	}
	if _, err := s.Run(ctx, 16); err != nil || e.booru.writeCount() != 1 {
		t.Fatalf("old epoch sent: %v", err)
	}
	// Only a new authorized request can write. An observed manual removal of
	// an AI-origin tag is suppressed, not reintroduced by newer evidence.
	e.booru.setTags(7, "cloud", "manual_a", "manual_b", "human_added")
	snapshot = wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, `{"tags":[{"namespace":"general","tag":"blue_sky","state":"accepted_by_policy"},{"namespace":"general","tag":"new_tag","state":"accepted_by_policy"}],"entities":[]}`)
	e.enqueue("new_epoch", snapshot, 3)
	if _, err := s.Run(ctx, 16); err != nil {
		t.Fatal(err)
	}
	if got := e.booru.tags(7); !slices.Equal(got, []string{"cloud", "human_added", "manual_a", "manual_b", "new_tag"}) {
		t.Fatalf("manual preservation/suppression: %v", got)
	}
	counts, err := e.store.RequestCounts(ctx)
	if err != nil || counts["applied"] != 2 || counts["skipped"] != 1 {
		t.Fatalf("counts %+v %v", counts, err)
	}
}

func TestAutomaticGuardAndStaleSnapshot(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.automatic()
	e.booru.guard = 1
	old := wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, snapContent)
	e.enqueue("old_snapshot", old, 1)
	current := wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, snapContent)
	e.enqueue("guard_missing", current, 1)
	if _, err := s.Run(ctx, 16); err != nil {
		t.Fatal(err)
	}
	if e.booru.writeCount() != 0 {
		t.Fatal("unguarded mutation")
	}
	counts, err := e.store.RequestCounts(ctx)
	if err != nil || counts["stale"] != 1 || counts["blocked"] != 1 {
		t.Fatalf("counts %+v %v", counts, err)
	}
	e.booru.guard = 2
	if _, err := e.pool.Exec(ctx, `UPDATE writeback_requests SET due_at=now() WHERE state='blocked'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Run(ctx, 16); err != nil {
		t.Fatal(err)
	}
	if e.booru.writeCount() != 1 {
		t.Fatalf("verified retry did not apply: %v", e.booru.tags(7))
	}
}
