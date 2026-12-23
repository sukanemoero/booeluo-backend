package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

func aiPlan(t *testing.T, rev int, steps ...string) messaging.RoutePlan {
	t.Helper()
	p, err := messaging.NewRoutePlan([]messaging.RouteSpec{messaging.LegacyDefaultSpec(), {
		Route: messaging.Route{Backend: "ai", Revision: rev}, Stream: messaging.LegacyJobsStream,
		SubjectPrefix: messaging.LegacySubjectPrefix, Steps: steps}})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestIntegrationRouteRegistry(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	rs := NewRouteStore(pool)
	if err := rs.Verify(ctx, messaging.DefaultRoutePlan()); err != nil {
		t.Fatalf("legacy route = %v", err)
	}
	p := aiPlan(t, 1, "embedding")
	if err := rs.Verify(ctx, p, "ai"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("verify unregistered = %v", err)
	}
	if err := rs.Ensure(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := rs.Ensure(ctx, p); err != nil {
		t.Fatalf("idempotent ensure = %v", err)
	}
	if err := rs.Verify(ctx, p); err != nil {
		t.Fatal(err)
	}
	// Same name and revision, different meaning: refused, nothing changes.
	if err := rs.Ensure(ctx, aiPlan(t, 1, "embedding", "vision")); !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("changed meaning = %v", err)
	}
	if err := rs.Ensure(ctx, aiPlan(t, 2, "embedding", "vision")); err != nil {
		t.Fatalf("bumped revision = %v", err)
	}
	// The legacy default route cannot change its stream.
	bad, _ := messaging.NewRoutePlan([]messaging.RouteSpec{{Route: messaging.DefaultRoute(), Stream: "OTHER", SubjectPrefix: messaging.LegacySubjectPrefix}})
	if err := rs.Ensure(ctx, bad); !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("legacy change = %v", err)
	}
}

func TestIntegrationRoutedDispatchAndClaim(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	p := aiPlan(t, 1, "embedding")
	if err := NewRouteStore(f.pool).Ensure(ctx, p); err != nil {
		t.Fatal(err)
	}
	sched := NewRoutedSchedulerStore(f.pool, p)
	j, st := f.createJob(t, "routed", 3)
	if _, err := sched.QueueDue(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE step_id = $1 AND backend = 'ai' AND route_revision = 1`, st.ID); n != 1 {
		t.Fatalf("routed rows = %d", n)
	}
	ob := NewOutboxStore(f.pool)
	def, _ := ob.ForRoute(messaging.DefaultRoute())
	ai, _ := ob.ForRoute(messaging.Route{Backend: "ai", Revision: 1})
	if recs, err := def.Claim(ctx, "pub-default", 10, time.Minute); err != nil || len(recs) != 0 {
		t.Fatalf("default claimed %d rows of another backend: %v", len(recs), err)
	}
	recs, err := ai.Claim(ctx, "pub-ai", 10, time.Minute)
	if err != nil || len(recs) != 1 || recs[0].Route != (messaging.Route{Backend: "ai", Revision: 1}) {
		t.Fatalf("ai claim = %+v, %v", recs, err)
	}
	// The binding never changes.
	_, err = f.pool.Exec(ctx, `UPDATE outbox SET backend = 'default' WHERE step_id = $1`, st.ID)
	wantErr(t, mapErr(err), jobs.ErrConflict)
	if err := ai.MarkPublished(ctx, "pub-ai", recs[0].ID); err != nil {
		t.Fatal(err)
	}
	// Expired lease: the reclaimed step is redispatched on the same route.
	cur := f.step(t, st.ID)
	l := f.claim(t, jobs.Dispatch{StepID: st.ID, DispatchGeneration: cur.DispatchGeneration}, "w", time.Minute)
	if _, err := f.pool.Exec(ctx, `UPDATE job_steps SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1`, l.StepID); err != nil {
		t.Fatal(err)
	}
	if ch, err := sched.ReclaimExpired(ctx, 10, nil); err != nil || len(ch) != 1 || ch[0].To != jobs.StateRetryWait {
		t.Fatalf("reclaim = %+v, %v", ch, err)
	}
	if _, err := sched.QueueDue(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE step_id = $1 AND backend = 'ai' AND status = 'pending'`, st.ID); n != 1 {
		t.Fatalf("redispatch rows on ai = %d", n)
	}
	// The stale attempt is fenced.
	_, err = f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryTransient, Code: "x"}, 0)
	wantErr(t, err, jobs.ErrFenced)
	_ = j
}

func TestIntegrationRouteChangeRedispatch(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, st := f.createJob(t, "reroute", 3)
	// Queued on the legacy route; the outbox has not published it.
	if _, err := NewSchedulerStore(f.pool).QueueDue(ctx, 10); err != nil {
		t.Fatal(err)
	}
	before := f.step(t, st.ID)
	p := aiPlan(t, 1, "embedding")
	if err := NewRouteStore(f.pool).Ensure(ctx, p); err != nil {
		t.Fatal(err)
	}
	routed := NewRoutedSchedulerStore(f.pool, p)
	ch, _, err := routed.RecoverDispatches(ctx, jobs.RedispatchPolicy{StaleAfter: time.Hour, MaxRedispatches: 3}, 10)
	if err != nil || len(ch) != 1 || ch[0].Reason != RedispatchReasonRouteChanged || ch[0].To != jobs.StateQueued {
		t.Fatalf("recover = %+v, %v", ch, err)
	}
	after := f.step(t, st.ID)
	if after.DispatchGeneration != before.DispatchGeneration+1 {
		t.Fatalf("generation %d -> %d", before.DispatchGeneration, after.DispatchGeneration)
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE message_id = $1::uuid AND status = 'dead' AND backend = 'default'`, before.DispatchMessageID); n != 1 {
		t.Fatal("old row not retired on its original route")
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE message_id = $1::uuid AND status = 'pending' AND backend = 'ai'`, after.DispatchMessageID); n != 1 {
		t.Fatal("new row not on the current route")
	}
	if n := f.count(t, `SELECT count(*) FROM job_events WHERE job_id = $1 AND type = 'step.redispatched' AND payload->>'reason' = 'route_changed'`, st.JobID); n != 1 {
		t.Fatal("route change not audited")
	}
	// The old generation is fenced at claim (duplicate dispatch).
	_, err = f.steps.Claim(ctx, ClaimRequest{StepID: st.ID, DispatchGeneration: before.DispatchGeneration, Owner: "w", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)
	// Unchanged routing: nothing more to do.
	if ch, _, err := routed.RecoverDispatches(ctx, jobs.RedispatchPolicy{StaleAfter: time.Hour, MaxRedispatches: 3}, 10); err != nil || len(ch) != 0 {
		t.Fatalf("second recover = %+v, %v", ch, err)
	}
}
