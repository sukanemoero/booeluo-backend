package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// --- helpers ---------------------------------------------------------------------

var testPolicy = jobs.RedispatchPolicy{StaleAfter: 30 * time.Minute, MaxRedispatches: 2}

func (f *fixture) createSteps(t *testing.T, key string, steps []jobs.StepSpec) (jobs.Job, map[string]jobs.Step) {
	t.Helper()
	ctx := testCtx(t)
	req := f.newJobRequest(key, 1)
	req.Steps = steps
	j, created, err := f.jobs.Create(ctx, req)
	if err != nil || !created {
		t.Fatalf("create job: %v", err)
	}
	return j, f.stepsByName(t, j.ID)
}

func (f *fixture) stepsByName(t *testing.T, jobID string) map[string]jobs.Step {
	t.Helper()
	all, err := f.jobs.Steps(testCtx(t), jobID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]jobs.Step{}
	for _, s := range all {
		out[s.Name] = s
	}
	return out
}

func (f *fixture) job(t *testing.T, id string) jobs.Job {
	t.Helper()
	j, err := f.jobs.Get(testCtx(t), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func queueDue(t *testing.T, s *SchedulerStore, limit int) []jobs.StepChange {
	t.Helper()
	ch, err := s.QueueDue(testCtx(t), limit)
	if err != nil {
		t.Fatalf("QueueDue: %v", err)
	}
	return ch
}

func recoverDispatches(t *testing.T, s *SchedulerStore, p jobs.RedispatchPolicy) []jobs.StepChange {
	t.Helper()
	ch, _, err := s.RecoverDispatches(testCtx(t), p, 100)
	if err != nil {
		t.Fatalf("RecoverDispatches: %v", err)
	}
	return ch
}

// publishedAgo marks the step's current dispatch row published age ago
// (database time), as the outbox would have.
func (f *fixture) publishedAgo(t *testing.T, st jobs.Step, age time.Duration) {
	t.Helper()
	tag, err := f.pool.Exec(testCtx(t), `UPDATE outbox SET status = 'published', published_at = clock_timestamp() - $2::interval
		WHERE message_id = $1`, st.DispatchMessageID, age)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("mark published: %v (%d rows)", err, tag.RowsAffected())
	}
}

func (f *fixture) markDead(t *testing.T, st jobs.Step) {
	t.Helper()
	tag, err := f.pool.Exec(testCtx(t), `UPDATE outbox SET status = 'dead', attempts = 20, last_error = 'test' WHERE message_id = $1`, st.DispatchMessageID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("mark dead: %v", err)
	}
}

func (f *fixture) eventCount(t *testing.T, jobID, typ string) int {
	return f.count(t, "SELECT count(*) FROM job_events WHERE job_id = $1 AND type = $2", jobID, typ)
}

// --- migration 0003 ---------------------------------------------------------------

// 0003 applies on top of a 0002 schema holding a queued step and backfills
// the dispatch record; a fresh database gets it from TestIntegrationMigrate.
func TestIntegrationMigration0003Upgrade(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	ms, err := Migrations()
	if err != nil || len(ms) < 3 {
		t.Fatalf("migrations = %d, %v", len(ms), err)
	}
	if applied, err := testMigrator(t, pool, ms[:2]).Apply(ctx); err != nil || len(applied) != 2 {
		t.Fatalf("apply 0001-0002 = %v, %v", applied, err)
	}
	// A queued step with its outbox row, written as the 0002-era code did.
	var assetID, jobID, stepID, msgID string
	err = pool.QueryRow(ctx, `
		WITH a AS (INSERT INTO assets (source_type, source_key) VALUES ('fixture', 'images/u.png') RETURNING id),
		     r AS (INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref)
		           SELECT id, 1, decode(repeat('ab', 32), 'hex'), 3, 'images/u.png' FROM a RETURNING asset_id)
		SELECT asset_id::text FROM r`).Scan(&assetID)
	if err != nil {
		t.Fatal(err)
	}
	err = pool.QueryRow(ctx, `INSERT INTO jobs (principal, scope, idempotency_key, request_hash, asset_id, asset_revision,
		asset_generation, plan_version, plan) VALUES ('p', 's', 'k', decode(repeat('cd', 32), 'hex'), $1, 1, 1, 'v1', '{}')
		RETURNING id::text`, assetID).Scan(&jobID)
	if err != nil {
		t.Fatal(err)
	}
	err = pool.QueryRow(ctx, `INSERT INTO job_steps (job_id, name, max_attempts, state, dispatch_generation)
		VALUES ($1, 'post', 3, 'queued', 1) RETURNING id::text`, jobID).Scan(&stepID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 { // the latest row is the current dispatch
		err = pool.QueryRow(ctx, `INSERT INTO outbox (message_id, subject, schema_version, payload, job_id, step_id)
			VALUES (gen_random_uuid(), 'imagegraph.jobs.post', 1, $3, $1, $2) RETURNING message_id::text`,
			jobID, stepID, fmt.Sprintf(`{"n":%d}`, i)).Scan(&msgID)
		if err != nil {
			t.Fatal(err)
		}
	}

	applied, err := testMigrator(t, pool, ms[:3]).Apply(ctx)
	if err != nil || len(applied) != 1 || applied[0] != 3 {
		t.Fatalf("apply 0003 = %v, %v", applied, err)
	}
	if err := testMigrator(t, pool, ms[:3]).Verify(ctx); err != nil {
		t.Fatal(err)
	}
	// Read the 0003 columns directly: the current StepStore selects columns
	// of later migrations.
	var st struct {
		DispatchedAt      *time.Time
		DispatchMessageID string
		RedispatchCount   int
	}
	if err := pool.QueryRow(ctx, `SELECT dispatched_at, dispatch_message_id::text, redispatch_count FROM job_steps WHERE id = $1`,
		stepID).Scan(&st.DispatchedAt, &st.DispatchMessageID, &st.RedispatchCount); err != nil {
		t.Fatal(err)
	}
	if st.DispatchedAt == nil || st.DispatchMessageID != msgID || st.RedispatchCount != 0 {
		t.Fatalf("backfilled step = %+v", st)
	}
	// Read the 0003 job columns directly: the current JobStore selects columns
	// added by later migrations (e.g. writeback_opt_out).
	var j struct {
		TraceID    string
		RetryCount int
	}
	if err := pool.QueryRow(ctx, `SELECT trace_id::text, retry_count FROM jobs WHERE id = $1`, jobID).Scan(&j.TraceID, &j.RetryCount); err != nil {
		t.Fatal(err)
	}
	if !jobs.ValidTraceID(j.TraceID) || j.RetryCount != 0 {
		t.Fatalf("job after 0003 = %+v", j)
	}
	// New invariants.
	_, err = pool.Exec(ctx, "UPDATE jobs SET trace_id = gen_random_uuid() WHERE id = $1", jobID)
	wantErr(t, mapErr(err), jobs.ErrConflict)
	_, err = pool.Exec(ctx, "UPDATE job_steps SET dispatched_at = NULL WHERE id = $1", stepID)
	wantErr(t, mapErr(err), jobs.ErrInvalidArgument)
	_, err = pool.Exec(ctx, "UPDATE job_steps SET redispatch_count = 101 WHERE id = $1", stepID)
	wantErr(t, mapErr(err), jobs.ErrInvalidArgument)
	_, err = pool.Exec(ctx, "UPDATE jobs SET retry_count = -1 WHERE id = $1", jobID)
	wantErr(t, mapErr(err), jobs.ErrInvalidArgument)
}

// --- queueing ---------------------------------------------------------------------

func TestIntegrationSchedulerQueueDueIdempotent(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	traceID := "0b8a3c2e-1f4d-4e6a-9b7c-5d2e1f0a3b4c"
	req := f.newJobRequest("key-q0", 3)
	req.TraceID = traceID
	j0, _, err := f.jobs.Create(ctx, req)
	if err != nil || j0.TraceID != traceID {
		t.Fatalf("create with trace id: %+v %v", j0, err)
	}
	var ids []string
	for i := range 3 {
		j, _ := f.createJob(t, fmt.Sprintf("key-q%d", i+1), 3)
		if !jobs.ValidTraceID(j.TraceID) || j.TraceID == traceID {
			t.Fatalf("generated trace id = %q", j.TraceID)
		}
		ids = append(ids, j.ID)
	}
	ids = append(ids, j0.ID)

	changes := queueDue(t, sched, 100)
	if len(changes) != 4 {
		t.Fatalf("changes = %+v", changes)
	}
	for _, ch := range changes {
		if ch.From != jobs.StatePending || ch.To != jobs.StateQueued || ch.DispatchGeneration != 1 || !jobs.ValidTraceID(ch.TraceID) {
			t.Fatalf("change = %+v", ch)
		}
	}
	// Repeated ticks do not duplicate logical work or outbox rows.
	for range 3 {
		if again := queueDue(t, sched, 100); len(again) != 0 {
			t.Fatalf("repeated tick changed %+v", again)
		}
	}
	if n := f.count(t, "SELECT count(*) FROM outbox"); n != 4 {
		t.Fatalf("outbox rows = %d", n)
	}
	for _, id := range ids {
		j := f.job(t, id)
		st := f.stepsByName(t, id)["embedding"]
		if j.State != jobs.StateQueued || st.State != jobs.StateQueued || st.DispatchGeneration != 1 || st.DispatchedAt == nil {
			t.Fatalf("job %s = %s, step = %+v", id, j.State, st)
		}
		if f.eventCount(t, id, EventStepQueued) != 1 {
			t.Fatalf("queued events for %s", id)
		}
		// The outbox row is the current dispatch and carries the job's trace id.
		var subject string
		var payload []byte
		if err := f.pool.QueryRow(ctx, `SELECT subject, payload::text FROM outbox WHERE message_id = $1 AND step_id = $2`,
			st.DispatchMessageID, st.ID).Scan(&subject, &payload); err != nil {
			t.Fatalf("dispatch row: %v", err)
		}
		env, err := messaging.DecodeDispatch(subject, payload)
		if err != nil || env.TraceID != j.TraceID || env.DispatchGeneration != 1 || env.MessageID != st.DispatchMessageID {
			t.Fatalf("envelope = %+v, %v", env, err)
		}
	}
	// Batch limit bounds the work per call.
	f.createJob(t, "key-q-limit-1", 1)
	f.createJob(t, "key-q-limit-2", 1)
	if got := queueDue(t, sched, 1); len(got) != 1 {
		t.Fatalf("limit 1 queued %d", len(got))
	}
	_, err = sched.QueueDue(ctx, 0)
	wantErr(t, err, jobs.ErrInvalidArgument)
}

// A failure inside the scheduling transaction (modelled by a failing
// message builder) rolls back that candidate entirely: no state change, no
// outbox row, no event. Other candidates still commit.
func TestIntegrationSchedulerAtomicRollback(t *testing.T) {
	f := newFixture(t)
	_, bad := f.createJob(t, "key-atomic-bad", 1)
	jGood, _ := f.createJob(t, "key-atomic-good", 1)
	sched := NewSchedulerStore(f.pool)
	sched.build = func(d jobs.Dispatch) (OutboxMessage, error) {
		if d.StepID == bad.ID {
			return OutboxMessage{}, errors.New("simulated crash while scheduling")
		}
		return DispatchMessage("")(d)
	}
	changes, err := sched.QueueDue(testCtx(t), 10)
	if err == nil || len(changes) != 1 || changes[0].JobID != jGood.ID {
		t.Fatalf("QueueDue = %+v, %v", changes, err)
	}
	st := f.step(t, bad.ID)
	if st.State != jobs.StatePending || st.DispatchGeneration != 0 || st.DispatchedAt != nil || st.DispatchMessageID != "" {
		t.Fatalf("rolled back step = %+v", st)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE step_id = $1", bad.ID); n != 0 {
		t.Fatalf("outbox rows of rolled back step = %d", n)
	}
	if n := f.eventCount(t, bad.JobID, EventStepQueued); n != 0 {
		t.Fatalf("events of rolled back step = %d", n)
	}
	// The next tick (fixed builder) schedules it exactly once.
	sched.build = DispatchMessage("")
	if got := queueDue(t, sched, 10); len(got) != 1 || got[0].StepID != bad.ID || got[0].DispatchGeneration != 1 {
		t.Fatalf("retry tick = %+v", got)
	}
}

func TestIntegrationSchedulerDependencies(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	chain := []jobs.StepSpec{
		{Name: "embedding", ProfileID: f.profile.ID, MaxAttempts: 1},
		{Name: "post", DependsOn: []string{"embedding"}, MaxAttempts: 1},
		{Name: "final", DependsOn: []string{"post"}, MaxAttempts: 1},
	}
	j, steps := f.createSteps(t, "key-dep-ok", chain)

	// Only the step without dependencies is eligible.
	if got := queueDue(t, sched, 10); len(got) != 1 || got[0].StepID != steps["embedding"].ID {
		t.Fatalf("first tick = %+v", got)
	}
	if got := queueDue(t, sched, 10); len(got) != 0 {
		t.Fatalf("dependents queued early: %+v", got)
	}
	emb := f.step(t, steps["embedding"].ID)
	l := f.claim(t, jobs.Dispatch{StepID: emb.ID, DispatchGeneration: emb.DispatchGeneration}, "w-1", time.Minute)
	if _, err := f.steps.CompleteEmbedding(ctx, l, goodVector); err != nil {
		t.Fatal(err)
	}
	if got := queueDue(t, sched, 10); len(got) != 1 || got[0].StepID != steps["post"].ID {
		t.Fatalf("after success = %+v", got)
	}
	if st := f.job(t, j.ID).State; st != jobs.StateQueued {
		t.Fatalf("job state = %s", st)
	}

	// A failed root cancels the whole chain with the root cause, and the job
	// reaches a truthful terminal aggregate.
	j2, s2 := f.createSteps(t, "key-dep-fail", chain)
	queueDue(t, sched, 10)
	e2 := f.step(t, s2["embedding"].ID)
	l2 := f.claim(t, jobs.Dispatch{StepID: e2.ID, DispatchGeneration: e2.DispatchGeneration}, "w-2", time.Minute)
	if _, err := f.steps.Fail(ctx, l2, jobs.Failure{Category: jobs.CategoryPermanent, Code: "input_hash_mismatch"}, 0); err != nil {
		t.Fatal(err)
	}
	if got := f.job(t, j2.ID); got.State != jobs.StateFailed || got.FinishedAt != nil {
		t.Fatalf("job before settling = %s finished=%v", got.State, got.FinishedAt)
	}
	settled, err := sched.SettleBlocked(ctx, 10)
	if err != nil || len(settled) != 2 {
		t.Fatalf("settle = %+v, %v", settled, err)
	}
	for _, name := range []string{"post", "final"} {
		st := f.stepsByName(t, j2.ID)[name]
		if st.State != jobs.StateCanceled || st.ErrorCode != jobs.CodeDependencyFailed || st.FinishedAt == nil {
			t.Fatalf("%s = %+v", name, st)
		}
	}
	if got := f.job(t, j2.ID); got.State != jobs.StateFailed || got.FinishedAt == nil {
		t.Fatalf("job after settling = %+v", got)
	}
	if n := f.eventCount(t, j2.ID, EventStepCanceled); n != 2 {
		t.Fatalf("cancel events = %d", n)
	}
	// Settling is idempotent and does not touch the unrelated job.
	if again, err := sched.SettleBlocked(ctx, 10); err != nil || len(again) != 0 {
		t.Fatalf("second settle = %+v, %v", again, err)
	}
	if st := f.stepsByName(t, j.ID)["final"]; st.State != jobs.StatePending {
		t.Fatalf("unrelated dependent = %s", st.State)
	}
}

// Restarting the coordinator (a new store, nothing in memory) resumes from
// the database: due retries are picked up, retries not yet due are not.
func TestIntegrationSchedulerRestartDueRetries(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	_, due := f.createJob(t, "key-due", 3)
	_, later := f.createJob(t, "key-later", 3)
	first := NewSchedulerStore(f.pool)
	queueDue(t, first, 10)
	for _, s := range []struct {
		st    jobs.Step
		delay time.Duration
	}{{due, 0}, {later, time.Hour}} {
		cur := f.step(t, s.st.ID)
		l := f.claim(t, jobs.Dispatch{StepID: cur.ID, DispatchGeneration: cur.DispatchGeneration}, "w-1", time.Minute)
		if state, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryTransient, Code: "provider_timeout"}, s.delay); err != nil || state != jobs.StateRetryWait {
			t.Fatalf("fail = %s, %v", state, err)
		}
	}

	restarted := NewSchedulerStore(f.pool)
	got := queueDue(t, restarted, 10)
	if len(got) != 1 || got[0].StepID != due.ID || got[0].From != jobs.StateRetryWait || got[0].DispatchGeneration != 2 {
		t.Fatalf("restart tick = %+v", got)
	}
	if st := f.step(t, later.ID); st.State != jobs.StateRetryWait {
		t.Fatalf("not-due retry = %s", st.State)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE step_id = $1", due.ID); n != 2 {
		t.Fatalf("outbox rows = %d", n)
	}
	// The first dispatch generation can no longer claim.
	_, err := f.steps.Claim(ctx, ClaimRequest{StepID: due.ID, DispatchGeneration: 1, Owner: "w-old", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)
}

func TestIntegrationSchedulerReclaimExpired(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	_, retry := f.createJob(t, "key-reclaim-retry", 2)
	j2, last := f.createJob(t, "key-reclaim-last", 1)
	queueDue(t, sched, 10)
	for _, id := range []string{retry.ID, last.ID} {
		st := f.step(t, id)
		f.claim(t, jobs.Dispatch{StepID: id, DispatchGeneration: st.DispatchGeneration}, "w-crashed", 100*time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // past the lease (database time)

	changes, err := sched.ReclaimExpired(ctx, 10, func(int) time.Duration { return 0 })
	if err != nil || len(changes) != 2 {
		t.Fatalf("reclaim = %+v, %v", changes, err)
	}
	for _, ch := range changes {
		want := jobs.StateRetryWait
		if ch.StepID == last.ID {
			want = jobs.StateFailed
		}
		if ch.From != jobs.StateRunning || ch.To != want || ch.Code != jobs.CodeLeaseExpired || ch.Attempt != 1 {
			t.Fatalf("change = %+v", ch)
		}
	}
	if got := f.job(t, j2.ID); got.State != jobs.StateFailed {
		t.Fatalf("exhausted job = %s", got.State)
	}
	// The reclaimed step is due at once and is redispatched by the next tick.
	if got := queueDue(t, sched, 10); len(got) != 1 || got[0].StepID != retry.ID || got[0].DispatchGeneration != 2 {
		t.Fatalf("queue after reclaim = %+v", got)
	}
	if again, err := sched.ReclaimExpired(ctx, 10, nil); err != nil || len(again) != 0 {
		t.Fatalf("second reclaim = %+v, %v", again, err)
	}
}

// --- lost dispatches ---------------------------------------------------------------

func TestIntegrationSchedulerStaleRedispatch(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	j, s := f.createJob(t, "key-stale", 3)
	queueDue(t, sched, 10)
	gen1 := f.step(t, s.ID)

	// Fresh publish: not stale. A pending row: the outbox is still trying.
	if got := recoverDispatches(t, sched, testPolicy); len(got) != 0 {
		t.Fatalf("pending row redispatched: %+v", got)
	}
	f.publishedAgo(t, gen1, 10*time.Minute)
	if got := recoverDispatches(t, sched, testPolicy); len(got) != 0 {
		t.Fatalf("fresh publish redispatched: %+v", got)
	}

	// Published but never claimed beyond the threshold (MaxDeliver or
	// retention dropped it): redispatch with a new generation.
	f.publishedAgo(t, gen1, 31*time.Minute)
	got := recoverDispatches(t, sched, testPolicy)
	if len(got) != 1 || got[0].From != jobs.StateQueued || got[0].To != jobs.StateQueued ||
		got[0].Reason != jobs.RedispatchReasonStale || got[0].DispatchGeneration != 2 {
		t.Fatalf("redispatch = %+v", got)
	}
	gen2 := f.step(t, s.ID)
	if gen2.State != jobs.StateQueued || gen2.DispatchGeneration != 2 || gen2.RedispatchCount != 1 || gen2.Attempt != 0 ||
		gen2.DispatchMessageID == gen1.DispatchMessageID || !gen2.DispatchedAt.After(*gen1.DispatchedAt) {
		t.Fatalf("after redispatch = %+v", gen2)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE step_id = $1", s.ID); n != 2 {
		t.Fatalf("outbox rows = %d", n)
	}
	if n := f.eventCount(t, j.ID, EventStepRedispatched); n != 1 {
		t.Fatalf("redispatch events = %d", n)
	}
	// Repeated ticks do not redispatch again (new row is pending).
	if again := recoverDispatches(t, sched, testPolicy); len(again) != 0 {
		t.Fatalf("repeated recovery = %+v", again)
	}
	// The old message is fenced: it cannot claim the redispatched step.
	_, err := f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: 1, Owner: "w-old", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)

	// The threshold doubles per redispatch: 31m is no longer stale, 61m is.
	f.publishedAgo(t, gen2, 31*time.Minute)
	if again := recoverDispatches(t, sched, testPolicy); len(again) != 0 {
		t.Fatalf("doubled threshold not applied: %+v", again)
	}
	f.publishedAgo(t, gen2, 61*time.Minute)
	if again := recoverDispatches(t, sched, testPolicy); len(again) != 1 || again[0].DispatchGeneration != 3 {
		t.Fatalf("second redispatch = %+v", again)
	}

	// Budget (2) exhausted: the step fails truthfully with an explicit code.
	gen3 := f.step(t, s.ID)
	f.publishedAgo(t, gen3, 5*time.Hour)
	got = recoverDispatches(t, sched, testPolicy)
	if len(got) != 1 || got[0].To != jobs.StateFailed || got[0].Code != jobs.CodeRedispatchExhausted {
		t.Fatalf("exhausted = %+v", got)
	}
	final := f.step(t, s.ID)
	if final.State != jobs.StateFailed || final.ErrorCode != jobs.CodeRedispatchExhausted ||
		final.ErrorCategory != jobs.CategoryTransient || final.FinishedAt == nil || final.RedispatchCount != 2 {
		t.Fatalf("failed step = %+v", final)
	}
	if got := f.job(t, j.ID); got.State != jobs.StateFailed || got.FinishedAt == nil {
		t.Fatalf("job = %+v", got)
	}
	_, err = f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: 3, Owner: "w-late", Lease: time.Minute})
	wantErr(t, err, jobs.ErrInvalidTransition)
}

func TestIntegrationSchedulerDeadOutboxRow(t *testing.T) {
	f := newFixture(t)
	sched := NewSchedulerStore(f.pool)
	policy := jobs.RedispatchPolicy{StaleAfter: time.Hour, MaxRedispatches: 1}
	j, s := f.createJob(t, "key-dead", 3)
	queueDue(t, sched, 10)

	// The outbox gave up on the current dispatch: redispatch at once.
	f.markDead(t, f.step(t, s.ID))
	got := recoverDispatches(t, sched, policy)
	if len(got) != 1 || got[0].Reason != jobs.RedispatchReasonDead || got[0].DispatchGeneration != 2 {
		t.Fatalf("dead redispatch = %+v", got)
	}
	// The dead row of the old generation does not trigger again.
	if again := recoverDispatches(t, sched, policy); len(again) != 0 {
		t.Fatalf("old dead row triggered: %+v", again)
	}
	// Dead again with the budget used up: failed, explicit code.
	f.markDead(t, f.step(t, s.ID))
	got = recoverDispatches(t, sched, policy)
	if len(got) != 1 || got[0].To != jobs.StateFailed || got[0].Code != jobs.CodeRedispatchExhausted || got[0].Reason != jobs.RedispatchReasonDead {
		t.Fatalf("dead exhausted = %+v", got)
	}
	if st := f.job(t, j.ID).State; st != jobs.StateFailed {
		t.Fatalf("job = %s", st)
	}
	var payload []byte
	if err := f.pool.QueryRow(testCtx(t), `SELECT payload::text FROM job_events WHERE job_id = $1 AND type = $2`, j.ID, EventStepFailed).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var ev map[string]any
	if err := json.Unmarshal(payload, &ev); err != nil || ev["error_code"] != jobs.CodeRedispatchExhausted || ev["reason"] != "dead" {
		t.Fatalf("failed event = %s", payload)
	}
}

// Queued steps whose dispatch the outbox never publishes are reported, not
// silently left (and not redispatched: a new row would wait just the same).
func TestIntegrationSchedulerLaggingOutbox(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	_, s := f.createJob(t, "key-lag", 3)
	queueDue(t, sched, 10)
	if _, err := f.pool.Exec(ctx, `UPDATE job_steps SET dispatched_at = clock_timestamp() - interval '2 hours' WHERE id = $1`, s.ID); err != nil {
		t.Fatal(err)
	}
	changes, lagging, err := sched.RecoverDispatches(ctx, testPolicy, 10)
	if err != nil || len(changes) != 0 || lagging != 1 {
		t.Fatalf("recover = %+v lagging=%d %v", changes, lagging, err)
	}
}

// --- concurrency ---------------------------------------------------------------------

func TestIntegrationSchedulerConcurrentCoordinators(t *testing.T) {
	f := newFixture(t)
	const n = 20
	var stepIDs []string
	for i := range n {
		_, s := f.createJob(t, fmt.Sprintf("key-cc-%d", i), 3)
		stepIDs = append(stepIDs, s.ID)
	}
	run := func(fn func(s *SchedulerStore) error) {
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 2 { // two coordinator replicas
			s := NewSchedulerStore(f.pool)
			wg.Go(func() {
				for range 4 {
					if err := fn(s); err != nil {
						errs <- err
						return
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}
	run(func(s *SchedulerStore) error { _, err := s.QueueDue(testCtx(t), 7); return err })
	if got := f.count(t, "SELECT count(*) FROM outbox"); got != n {
		t.Fatalf("outbox rows after concurrent queueing = %d, want %d", got, n)
	}
	if got := f.count(t, "SELECT count(*) FROM job_steps WHERE state = 'queued' AND dispatch_generation = 1"); got != n {
		t.Fatalf("queued gen-1 steps = %d", got)
	}
	if got := f.count(t, "SELECT count(*) FROM job_events WHERE type = $1", EventStepQueued); got != n {
		t.Fatalf("queued events = %d", got)
	}

	// Every dispatch dies: concurrent recovery redispatches each exactly once.
	if _, err := f.pool.Exec(testCtx(t), "UPDATE outbox SET status = 'dead'"); err != nil {
		t.Fatal(err)
	}
	run(func(s *SchedulerStore) error { _, _, err := s.RecoverDispatches(testCtx(t), testPolicy, 7); return err })
	if got := f.count(t, "SELECT count(*) FROM outbox"); got != 2*n {
		t.Fatalf("outbox rows after concurrent recovery = %d, want %d", got, 2*n)
	}
	for _, id := range stepIDs {
		if st := f.step(t, id); st.DispatchGeneration != 2 || st.RedispatchCount != 1 {
			t.Fatalf("step %s = gen %d redispatches %d", id, st.DispatchGeneration, st.RedispatchCount)
		}
	}
}

// --- invalidated input (supersede) ------------------------------------------------------

func TestIntegrationSupersede(t *testing.T) {
	ctx := testCtx(t)

	t.Run("queue", func(t *testing.T) {
		f := newFixture(t)
		sched := NewSchedulerStore(f.pool)
		j, s := f.createJob(t, "key-sup-q", 3)
		if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		got := queueDue(t, sched, 10)
		if len(got) != 1 || got[0].To != jobs.StateSuperseded || got[0].Code != jobs.CodeInputInvalidated {
			t.Fatalf("queue = %+v", got)
		}
		if st := f.step(t, s.ID); st.State != jobs.StateSuperseded || st.ErrorCode != jobs.CodeInputInvalidated || st.FinishedAt == nil {
			t.Fatalf("step = %+v", st)
		}
		if got := f.job(t, j.ID); got.State != jobs.StateSuperseded || got.FinishedAt == nil {
			t.Fatalf("job = %+v", got)
		}
		if n := f.count(t, "SELECT count(*) FROM outbox"); n != 0 {
			t.Fatalf("outbox rows = %d", n)
		}
		// StepStore.Queue records the same outcome (generation bump).
		t.Run("generation", func(t *testing.T) {
			f2 := newFixture(t)
			_, s2 := f2.createJob(t, "key-sup-q2", 3)
			if _, err := f2.pool.Exec(ctx, "UPDATE assets SET generation = generation + 1"); err != nil {
				t.Fatal(err)
			}
			_, err := f2.steps.Queue(ctx, s2.ID, testMessage)
			wantErr(t, err, jobs.ErrInputInvalidated)
			if st := f2.step(t, s2.ID); st.State != jobs.StateSuperseded {
				t.Fatalf("Queue outcome = %s", st.State)
			}
		})
	})

	t.Run("claim", func(t *testing.T) {
		f := newFixture(t)
		_, s := f.createJob(t, "key-sup-c", 3)
		d := f.queue(t, s.ID)
		if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		_, err := f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: d.DispatchGeneration, Owner: "w-1", Lease: time.Minute})
		wantErr(t, err, jobs.ErrInputInvalidated)
		st := f.step(t, s.ID)
		if st.State != jobs.StateSuperseded || st.Attempt != 0 || st.LeaseOwner != "" {
			t.Fatalf("step = %+v", st)
		}
		// A duplicate delivery now sees a terminal step.
		_, err = f.steps.Claim(ctx, ClaimRequest{StepID: s.ID, DispatchGeneration: d.DispatchGeneration, Owner: "w-2", Lease: time.Minute})
		wantErr(t, err, jobs.ErrInvalidTransition)
	})

	t.Run("worker", func(t *testing.T) {
		f := newFixture(t)
		j, s := f.createJob(t, "key-sup-w", 3)
		l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)
		// Input still valid: superseding would be untruthful.
		_, err := f.steps.Supersede(ctx, l, "")
		wantErr(t, err, jobs.ErrInvalidTransition)
		if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		_, err = f.steps.CompleteEmbedding(ctx, l, goodVector)
		wantErr(t, err, jobs.ErrInputInvalidated)
		// A stale attempt cannot record the outcome.
		stale := l
		stale.FencingToken++
		_, err = f.steps.Supersede(ctx, stale, "")
		wantErr(t, err, jobs.ErrFenced)
		_, err = f.steps.Supersede(ctx, l, "bad\x00message")
		wantErr(t, err, jobs.ErrInvalidArgument)

		state, err := f.steps.Supersede(ctx, l, "input revision invalidated during processing")
		if err != nil || state != jobs.StateSuperseded {
			t.Fatalf("supersede = %s, %v", state, err)
		}
		st := f.step(t, s.ID)
		if st.State != jobs.StateSuperseded || st.LeaseOwner != "" || st.ErrorCode != jobs.CodeInputInvalidated {
			t.Fatalf("step = %+v", st)
		}
		if got := f.job(t, j.ID); got.State != jobs.StateSuperseded {
			t.Fatalf("job = %s", got.State)
		}
		if n := f.count(t, "SELECT count(*) FROM embeddings"); n != 0 {
			t.Fatalf("embeddings = %d", n)
		}
		_, err = f.steps.Supersede(ctx, l, "")
		wantErr(t, err, jobs.ErrFenced)
	})

	t.Run("worker cancel wins", func(t *testing.T) {
		f := newFixture(t)
		j, s := f.createJob(t, "key-sup-cancel", 3)
		l := f.claim(t, f.queue(t, s.ID), "w-1", time.Minute)
		if _, err := f.jobs.RequestCancel(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		if state, err := f.steps.Supersede(ctx, l, ""); err != nil || state != jobs.StateCanceled {
			t.Fatalf("supersede during cancel = %s, %v", state, err)
		}
	})

	t.Run("dependents and redispatch", func(t *testing.T) {
		f := newFixture(t)
		sched := NewSchedulerStore(f.pool)
		j, steps := f.createSteps(t, "key-sup-dep", []jobs.StepSpec{
			{Name: "embedding", ProfileID: f.profile.ID, MaxAttempts: 3},
			{Name: "post", DependsOn: []string{"embedding"}, MaxAttempts: 1},
		})
		queueDue(t, sched, 10)
		f.markDead(t, f.step(t, steps["embedding"].ID))
		if err := f.assets.InvalidateRevision(ctx, f.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		// Recovery of a lost dispatch on invalidated input supersedes.
		got := recoverDispatches(t, sched, testPolicy)
		if len(got) != 1 || got[0].To != jobs.StateSuperseded {
			t.Fatalf("recover = %+v", got)
		}
		settled, err := sched.SettleBlocked(ctx, 10)
		if err != nil || len(settled) != 1 || settled[0].To != jobs.StateSuperseded || settled[0].Code != jobs.CodeInputInvalidated {
			t.Fatalf("settle = %+v, %v", settled, err)
		}
		if got := f.job(t, j.ID); got.State != jobs.StateSuperseded || got.FinishedAt == nil {
			t.Fatalf("job = %+v", got)
		}
	})
}

// --- explicit job retry --------------------------------------------------------------

func TestIntegrationJobRetry(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	j, steps := f.createSteps(t, "key-retry", []jobs.StepSpec{
		{Name: "embedding", ProfileID: f.profile.ID, MaxAttempts: 2},
		{Name: "post", DependsOn: []string{"embedding"}, MaxAttempts: 1},
	})
	emb := steps["embedding"]

	// Not retryable while in progress.
	_, err := f.jobs.Retry(ctx, j.ID)
	wantErr(t, err, jobs.ErrInvalidTransition)

	queueDue(t, sched, 10)
	cur := f.step(t, emb.ID)
	l := f.claim(t, jobs.Dispatch{StepID: emb.ID, DispatchGeneration: cur.DispatchGeneration}, "w-1", time.Minute)
	if _, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryPermanent, Code: "input_hash_mismatch"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := sched.SettleBlocked(ctx, 10); err != nil {
		t.Fatal(err)
	}
	failed := f.job(t, j.ID)
	before := f.stepsByName(t, j.ID)
	if failed.State != jobs.StateFailed || before["post"].ErrorCode != jobs.CodeDependencyFailed {
		t.Fatalf("before retry: job %s, post %+v", failed.State, before["post"])
	}

	got, err := f.jobs.Retry(ctx, j.ID)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got.RetryCount != 1 || got.State != jobs.StatePending || got.FinishedAt != nil ||
		string(got.Plan) != string(failed.Plan) || got.PlanVersion != failed.PlanVersion || got.TraceID != failed.TraceID {
		t.Fatalf("retried job = %+v", got)
	}
	after := f.stepsByName(t, j.ID)
	for name, st := range after {
		b := before[name]
		if st.State != jobs.StatePending || st.Attempt != 0 || st.RedispatchCount != 0 || st.ErrorCode != "" ||
			st.FinishedAt != nil || st.DispatchedAt != nil || st.DispatchMessageID != "" {
			t.Fatalf("%s after retry = %+v", name, st)
		}
		// Same immutable step definition; monotonic fencing state kept.
		if st.ProfileID != b.ProfileID || st.MaxAttempts != b.MaxAttempts || st.FencingToken != b.FencingToken ||
			st.DispatchGeneration != b.DispatchGeneration {
			t.Fatalf("%s identity or fencing changed: %+v -> %+v", name, b, st)
		}
	}
	if f.eventCount(t, j.ID, EventJobRetried) != 1 || f.eventCount(t, j.ID, EventStepReset) != 2 {
		t.Fatal("retry events missing")
	}
	// Scheduled again with a new generation; the old message stays fenced.
	q := queueDue(t, sched, 10)
	if len(q) != 1 || q[0].StepID != emb.ID || q[0].DispatchGeneration != 2 {
		t.Fatalf("queue after retry = %+v", q)
	}
	_, err = f.steps.Claim(ctx, ClaimRequest{StepID: emb.ID, DispatchGeneration: 1, Owner: "w-old", Lease: time.Minute})
	wantErr(t, err, jobs.ErrStaleDispatch)
	l2 := f.claim(t, jobs.Dispatch{StepID: emb.ID, DispatchGeneration: 2}, "w-2", time.Minute)
	if l2.Attempt != 1 || l2.FencingToken <= l.FencingToken {
		t.Fatalf("new attempt = %+v", l2)
	}
	_, err = f.steps.CompleteEmbedding(ctx, l, goodVector)
	wantErr(t, err, jobs.ErrFenced)

	t.Run("succeeded and canceled", func(t *testing.T) {
		// Succeeded job: never rerun.
		fs := newFixture(t)
		js, ss := fs.createJob(t, "key-retry-ok", 1)
		ls := fs.claim(t, fs.queue(t, ss.ID), "w", time.Minute)
		if _, err := fs.steps.CompleteEmbedding(ctx, ls, goodVector); err != nil {
			t.Fatal(err)
		}
		_, err := fs.jobs.Retry(ctx, js.ID)
		wantErr(t, err, jobs.ErrInvalidTransition)

		// Canceled job: never revived.
		jc, _ := fs.createJob(t, "key-retry-cancel", 1)
		if _, err := fs.jobs.RequestCancel(ctx, jc.ID); err != nil {
			t.Fatal(err)
		}
		_, err = fs.jobs.Retry(ctx, jc.ID)
		wantErr(t, err, jobs.ErrCanceled)
	})

	t.Run("invalidated input", func(t *testing.T) {
		// Failed job whose input was invalidated: refused, unchanged.
		ff := newFixture(t)
		jf, sf := ff.createJob(t, "key-retry-inv", 1)
		lf := ff.claim(t, ff.queue(t, sf.ID), "w", time.Minute)
		if _, err := ff.steps.Fail(ctx, lf, jobs.Failure{Category: jobs.CategoryPermanent, Code: "x"}, 0); err != nil {
			t.Fatal(err)
		}
		if err := ff.assets.InvalidateRevision(ctx, ff.asset.ID, 1); err != nil {
			t.Fatal(err)
		}
		_, err := ff.jobs.Retry(ctx, jf.ID)
		wantErr(t, err, jobs.ErrInputInvalidated)
		if got := ff.job(t, jf.ID); got.State != jobs.StateFailed || got.RetryCount != 0 {
			t.Fatalf("refused retry changed the job: %+v", got)
		}
	})

	t.Run("limit", func(t *testing.T) {
		fl := newFixture(t)
		jl, sl := fl.createJob(t, "key-retry-limit", 1)
		ll := fl.claim(t, fl.queue(t, sl.ID), "w", time.Minute)
		if _, err := fl.steps.Fail(ctx, ll, jobs.Failure{Category: jobs.CategoryPermanent, Code: "x"}, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := fl.pool.Exec(ctx, "UPDATE jobs SET retry_count = $2 WHERE id = $1", jl.ID, jobs.MaxJobRetries); err != nil {
			t.Fatal(err)
		}
		_, err := fl.jobs.Retry(ctx, jl.ID)
		wantErr(t, err, jobs.ErrInvalidTransition)
		_, err = fl.jobs.Retry(ctx, "00000000-0000-0000-0000-000000000000")
		wantErr(t, err, jobs.ErrNotFound)
	})
}

// The scheduler honours a context canceled mid-batch: nothing half-done.
func TestIntegrationSchedulerCanceledContext(t *testing.T) {
	f := newFixture(t)
	f.createJob(t, "key-ctx", 1)
	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()
	if _, err := NewSchedulerStore(f.pool).QueueDue(ctx, 10); err == nil {
		t.Fatal("canceled context ignored")
	}
	if n := f.count(t, "SELECT count(*) FROM outbox"); n != 0 {
		t.Fatalf("outbox rows = %d", n)
	}
}

// A step whose reclaim fails (injected by a trigger in the test schema)
// does not block the steps behind it: they are reclaimed and the error is
// returned joined.
func TestIntegrationReclaimContinuesAfterFailure(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)
	_, bad := f.createJob(t, "key-rf-bad", 3)
	_, ok1 := f.createJob(t, "key-rf-ok1", 3)
	_, ok2 := f.createJob(t, "key-rf-ok2", 3)
	queueDue(t, sched, 10)
	// The failing step expires first, so it heads the reclaim order.
	for i, id := range []string{bad.ID, ok1.ID, ok2.ID} {
		st := f.step(t, id)
		f.claim(t, jobs.Dispatch{StepID: id, DispatchGeneration: st.DispatchGeneration}, "w-crashed", time.Duration(100+50*i)*time.Millisecond)
	}
	if _, err := f.pool.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION fail_reclaim() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.id = '%s' AND NEW.state IS DISTINCT FROM OLD.state THEN
				RAISE EXCEPTION 'injected reclaim failure';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER fail_reclaim BEFORE UPDATE ON job_steps FOR EACH ROW EXECUTE FUNCTION fail_reclaim();`, bad.ID)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // past every lease (database time)

	changes, err := sched.ReclaimExpired(ctx, 10, nil)
	if err == nil || len(changes) != 2 {
		t.Fatalf("reclaim = %+v, %v (want 2 changes and an error)", changes, err)
	}
	for _, ch := range changes {
		if ch.StepID == bad.ID || ch.To != jobs.StateRetryWait {
			t.Fatalf("change = %+v", ch)
		}
	}
	if st := f.step(t, bad.ID); st.State != jobs.StateRunning {
		t.Fatalf("failing step changed: %+v", st)
	}
	// Once the fault is gone the step is reclaimed on the next call.
	if _, err := f.pool.Exec(ctx, "DROP TRIGGER fail_reclaim ON job_steps"); err != nil {
		t.Fatal(err)
	}
	if got, err := sched.ReclaimExpired(ctx, 10, nil); err != nil || len(got) != 1 || got[0].StepID != bad.ID {
		t.Fatalf("reclaim after fix = %+v, %v", got, err)
	}
}

// A step whose dispatch message can never be built fails truthfully with
// dispatch_invalid instead of holding the head of the candidate order every
// tick; later candidates are scheduled.
func TestIntegrationSchedulerDispatchInvalid(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	jBad, bad := f.createJob(t, "key-di-bad", 3)
	_, good := f.createJob(t, "key-di-good", 3)
	sched := NewSchedulerStore(f.pool)
	invalid := map[string]bool{bad.ID: true}
	sched.build = func(d jobs.Dispatch) (OutboxMessage, error) {
		if invalid[d.StepID] {
			return OutboxMessage{}, fmt.Errorf("%w: envelope cannot express this step", messaging.ErrInvalidMessage)
		}
		return DispatchMessage("")(d)
	}

	// Batch of one: the bad step is first in order and must not block.
	got := queueDue(t, sched, 1)
	if len(got) != 1 || got[0].StepID != bad.ID || got[0].To != jobs.StateFailed || got[0].Code != jobs.CodeDispatchInvalid {
		t.Fatalf("first tick = %+v", got)
	}
	got = queueDue(t, sched, 1)
	if len(got) != 1 || got[0].StepID != good.ID || got[0].To != jobs.StateQueued {
		t.Fatalf("second tick = %+v", got)
	}
	st := f.step(t, bad.ID)
	if st.State != jobs.StateFailed || st.ErrorCode != jobs.CodeDispatchInvalid || st.ErrorCategory != jobs.CategoryPermanent ||
		st.FinishedAt == nil || st.DispatchGeneration != 0 || st.DispatchedAt != nil {
		t.Fatalf("bad step = %+v", st)
	}
	if n := f.count(t, "SELECT count(*) FROM outbox WHERE step_id = $1", bad.ID); n != 0 {
		t.Fatalf("outbox rows of the invalid step = %d", n)
	}
	if got := f.job(t, jBad.ID); got.State != jobs.StateFailed || got.FinishedAt == nil || f.eventCount(t, jBad.ID, EventStepFailed) != 1 {
		t.Fatalf("job = %+v", got)
	}
	if again := queueDue(t, sched, 10); len(again) != 0 {
		t.Fatalf("invalid step retried: %+v", again)
	}

	// Redispatch path: an invalid message for a lost dispatch fails the
	// queued step the same way.
	f.markDead(t, f.step(t, good.ID))
	invalid[good.ID] = true
	got = recoverDispatches(t, sched, testPolicy)
	if len(got) != 1 || got[0].From != jobs.StateQueued || got[0].To != jobs.StateFailed || got[0].Code != jobs.CodeDispatchInvalid {
		t.Fatalf("recover = %+v", got)
	}
	if st := f.step(t, good.ID); st.State != jobs.StateFailed || st.DispatchGeneration != 1 {
		t.Fatalf("redispatch-invalid step = %+v", st)
	}

	// An outbox message failing validation (bad subject) is deterministic
	// too, also through StepStore.Queue.
	_, third := f.createJob(t, "key-di-subject", 3)
	_, err := f.steps.Queue(ctx, third.ID, func(jobs.Dispatch) (OutboxMessage, error) {
		return OutboxMessage{Subject: "Not A Subject", SchemaVersion: 1, Payload: []byte(`{}`)}, nil
	})
	wantErr(t, err, jobs.ErrInvalidArgument)
	if st := f.step(t, third.ID); st.State != jobs.StateFailed || st.ErrorCode != jobs.CodeDispatchInvalid {
		t.Fatalf("Queue with invalid message = %+v", st)
	}
}
