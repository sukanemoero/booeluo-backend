package postgres

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Plan-extension runtime tests (S2): optional dependencies and steps,
// fan-out manifest and children in the parent's fenced commit, fan-in
// gating, typed failure history.

func branchPlan(childrenOptional bool) jobs.Plan {
	return jobs.Plan{Version: "t-branches-v1", Steps: []jobs.StepSpec{
		{Name: "base", MaxAttempts: 3},
		{Name: "region", DependsOn: []string{"base"}, MaxAttempts: 3,
			FanOut: &jobs.FanOutSpec{Kind: jobs.BranchRegion, MaxChildren: 4, ChildrenOptional: childrenOptional,
				Child: jobs.ChildTemplate{Name: "crop", MaxAttempts: 2}}},
		{Name: "extra", DependsOn: []string{"base"}, MaxAttempts: 2, Optional: true},
		{Name: "merge", DependsOn: []string{"region"}, OptionalDependsOn: []string{"extra"}, FanIn: "region", MaxAttempts: 3},
	}}
}

type branchRun struct {
	*fixture
	sched *SchedulerStore
	job   jobs.Job
}

func newBranchRun(t *testing.T, p jobs.Plan) *branchRun {
	t.Helper()
	f := newFixture(t)
	nj, err := p.NewJob(jobs.Submission{Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: "k-" + p.Version,
		AssetID: f.asset.ID, AssetRevision: f.asset.Revision})
	if err != nil {
		t.Fatal(err)
	}
	j, created, err := f.jobs.Create(testCtx(t), nj)
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	return &branchRun{fixture: f, sched: NewSchedulerStore(f.pool), job: j}
}

// queueDue runs QueueDue and returns the names of the steps it queued.
func (r *branchRun) queueDue(t *testing.T) []string {
	t.Helper()
	ch, err := r.sched.QueueDue(testCtx(t), 100)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range ch {
		if c.To == jobs.StateQueued {
			out = append(out, c.Step)
		}
	}
	slices.Sort(out)
	return out
}

func (r *branchRun) settle(t *testing.T) []jobs.StepChange {
	t.Helper()
	ch, err := r.sched.SettleBlocked(testCtx(t), 100)
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func (r *branchRun) all(t *testing.T) []jobs.Step {
	t.Helper()
	st, err := r.jobs.Steps(testCtx(t), r.job.ID)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// static returns the static step with the given name.
func (r *branchRun) static(t *testing.T, name string) jobs.Step {
	t.Helper()
	for _, s := range r.all(t) {
		if s.Name == name && !s.IsChild() {
			return s
		}
	}
	t.Fatalf("no static step %s", name)
	return jobs.Step{}
}

func (r *branchRun) children(t *testing.T, parentID string) []jobs.Step {
	t.Helper()
	var out []jobs.Step
	for _, s := range r.all(t) {
		if s.ParentStepID == parentID {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b jobs.Step) int {
		if a.BranchKey < b.BranchKey {
			return -1
		}
		return 1
	})
	return out
}

// claimQueued claims a queued step with its current dispatch generation.
func (r *branchRun) claimQueued(t *testing.T, st jobs.Step) jobs.Lease {
	t.Helper()
	st = r.step(t, st.ID)
	if st.State != jobs.StateQueued {
		t.Fatalf("step %s/%s is %s, want queued", st.Name, st.BranchKey, st.State)
	}
	return r.claim(t, jobs.Dispatch{StepID: st.ID, DispatchGeneration: st.DispatchGeneration}, "w1", time.Minute)
}

func (r *branchRun) complete(t *testing.T, st jobs.Step, res StepResult) CommittedStep {
	t.Helper()
	c, err := r.steps.CompleteStep(testCtx(t), r.claimQueued(t, st), res)
	if err != nil {
		t.Fatalf("complete %s: %v", st.Name, err)
	}
	return c
}

func (r *branchRun) fail(t *testing.T, st jobs.Step, f jobs.Failure) jobs.State {
	t.Helper()
	s, err := r.steps.Fail(testCtx(t), r.claimQueued(t, st), f, 0)
	if err != nil {
		t.Fatalf("fail %s: %v", st.Name, err)
	}
	return s
}

func (r *branchRun) jobState(t *testing.T) jobs.State {
	t.Helper()
	j, err := r.jobs.Get(testCtx(t), r.job.ID)
	if err != nil {
		t.Fatal(err)
	}
	return j.State
}

func expanded(keys ...string) StepResult {
	b := &BranchDecision{Outcome: jobs.BranchExpanded}
	for _, k := range keys {
		b.Children = append(b.Children, jobs.BranchChild{Key: k, InputRef: "artifact:" + k})
	}
	return StepResult{Output: json.RawMessage(`{"regions":` + strconv.Itoa(len(keys)) + `}`), Branch: b}
}

var permanent = jobs.Failure{Category: jobs.CategoryPermanent, Code: "model_refused", Message: "refused",
	Class: jobs.ClassUnsupportedCapability}

func TestIntegrationBranchesOptionalPartialSuccess(t *testing.T) {
	r := newBranchRun(t, branchPlan(true))
	ctx := testCtx(t)
	if got := r.queueDue(t); !slices.Equal(got, []string{"base"}) {
		t.Fatalf("first queue = %v", got)
	}
	r.complete(t, r.static(t, "base"), StepResult{})
	if got := r.queueDue(t); !slices.Equal(got, []string{"extra", "region"}) {
		t.Fatalf("second queue = %v", got)
	}
	// The optional step fails permanently: recorded, job not failed.
	if s := r.fail(t, r.static(t, "extra"), permanent); s != jobs.StateFailed {
		t.Fatalf("extra = %s", s)
	}
	if st := r.jobState(t); st == jobs.StateFailed {
		t.Fatalf("job failed by an optional step")
	}
	// merge waits for the manifest.
	if got := r.queueDue(t); len(got) != 0 {
		t.Fatalf("queued before the manifest: %v", got)
	}
	region := r.static(t, "region")
	c := r.complete(t, region, expanded("r0001", "r0002"))
	if len(c.Children) != 2 || c.Children[0].Name != "crop" || c.Children[0].ParentStepID != region.ID ||
		!c.Children[0].Optional || c.Children[0].BranchInputRef == "" || !slices.Equal(c.Children[0].DependsOn, []string{"region"}) {
		t.Fatalf("children = %+v", c.Children)
	}
	if n := r.count(t, `SELECT count(*) FROM job_step_branches WHERE step_id = $1 AND outcome = 'expanded' AND child_count = 2`, region.ID); n != 1 {
		t.Fatalf("manifest rows = %d", n)
	}
	res, err := r.steps.Result(ctx, region.ID)
	if err != nil || string(res.Result) != `{"regions": 2}` && string(res.Result) != `{"regions":2}` {
		t.Fatalf("result = %s, %v", res.Result, err)
	}
	if got := r.queueDue(t); !slices.Equal(got, []string{"crop", "crop"}) {
		t.Fatalf("children queue = %v", got)
	}
	kids := r.children(t, region.ID)
	r.complete(t, kids[0], StepResult{Output: json.RawMessage(`{"ok":true}`)})
	if got := r.queueDue(t); len(got) != 0 {
		t.Fatalf("fan-in queued with a child running: %v", got)
	}
	r.fail(t, kids[1], permanent)
	// Optional children: the fan-in runs with partial children.
	if got := r.queueDue(t); !slices.Equal(got, []string{"merge"}) {
		t.Fatalf("fan-in queue = %v", got)
	}
	r.complete(t, r.static(t, "merge"), StepResult{Output: json.RawMessage(`{"partial":true}`)})
	if st := r.jobState(t); st != jobs.StateSucceeded {
		t.Fatalf("job = %s, want succeeded (partial)", st)
	}
	missing := jobs.MissingEvidence(r.all(t))
	slices.Sort(missing)
	if !slices.Equal(missing, []string{"crop", "extra"}) {
		t.Fatalf("missing evidence = %v", missing)
	}
	// Typed failure history for the two failures.
	fs, err := r.jobs.Failures(ctx, r.job.ID, "", 0, 10)
	if err != nil || len(fs) != 2 || fs[0].Class != jobs.ClassUnsupportedCapability || fs[0].NextAction != jobs.NextOperatorAction ||
		fs[0].Retryable || fs[0].Source != "extra" || fs[0].Validate() != nil {
		t.Fatalf("failures = %+v, %v", fs, err)
	}
	if got := r.static(t, "extra").FailureClass; got != jobs.ClassUnsupportedCapability {
		t.Fatalf("failure class = %q", got)
	}
}

func TestIntegrationBranchesRequiredChildFails(t *testing.T) {
	r := newBranchRun(t, branchPlan(false))
	r.queueDue(t)
	r.complete(t, r.static(t, "base"), StepResult{})
	r.queueDue(t)
	r.complete(t, r.static(t, "extra"), StepResult{})
	region := r.static(t, "region")
	r.complete(t, region, expanded("r0001", "r0002"))
	r.queueDue(t)
	kids := r.children(t, region.ID)
	if kids[0].Optional {
		t.Fatal("required child marked optional")
	}
	r.fail(t, kids[0], permanent)
	if got := r.queueDue(t); len(got) != 0 {
		t.Fatalf("fan-in queued after a required child failed: %v", got)
	}
	ch := r.settle(t)
	if len(ch) != 1 || ch[0].Step != "merge" || ch[0].To != jobs.StateCanceled || ch[0].Code != jobs.CodeDependencyFailed {
		t.Fatalf("settle = %+v", ch)
	}
	r.complete(t, kids[1], StepResult{})
	if st := r.jobState(t); st != jobs.StateFailed {
		t.Fatalf("job = %s, want failed", st)
	}
}

func TestIntegrationBranchesEmptyAndNotSelected(t *testing.T) {
	for _, o := range []jobs.BranchOutcome{jobs.BranchEmpty, jobs.BranchNotSelected} {
		t.Run(string(o), func(t *testing.T) {
			r := newBranchRun(t, branchPlan(false))
			r.queueDue(t)
			r.complete(t, r.static(t, "base"), StepResult{})
			r.queueDue(t)
			r.complete(t, r.static(t, "region"), StepResult{Branch: &BranchDecision{Outcome: o}})
			// Fan-in still waits for the optional dependency.
			if got := r.queueDue(t); len(got) != 0 {
				t.Fatalf("queued while extra is pending: %v", got)
			}
			r.complete(t, r.static(t, "extra"), StepResult{})
			if got := r.queueDue(t); !slices.Equal(got, []string{"merge"}) {
				t.Fatalf("queue = %v", got)
			}
			r.complete(t, r.static(t, "merge"), StepResult{})
			if st := r.jobState(t); st != jobs.StateSucceeded {
				t.Fatalf("job = %s", st)
			}
		})
	}
}

func TestIntegrationBranchesFencedAndValidated(t *testing.T) {
	r := newBranchRun(t, branchPlan(true))
	ctx := testCtx(t)
	r.queueDue(t)
	base := r.static(t, "base")
	// A non-fan-out step cannot commit a branch decision.
	l := r.claimQueued(t, base)
	_, err := r.steps.CompleteStep(ctx, l, expanded("r0001"))
	wantErr(t, err, jobs.ErrInvalidArgument)
	// A non-object result is rejected.
	_, err = r.steps.CompleteStep(ctx, l, StepResult{Output: json.RawMessage(`[1]`)})
	wantErr(t, err, jobs.ErrInvalidArgument)
	if _, err := r.steps.CompleteStep(ctx, l, StepResult{}); err != nil {
		t.Fatal(err)
	}
	r.queueDue(t)
	region := r.static(t, "region")
	l = r.claimQueued(t, region)
	// A fan-out step must commit a decision within its bound.
	_, err = r.steps.CompleteStep(ctx, l, StepResult{})
	wantErr(t, err, jobs.ErrInvalidArgument)
	_, err = r.steps.CompleteStep(ctx, l, expanded("a", "b", "c", "d", "e"))
	wantErr(t, err, jobs.ErrInvalidArgument)
	// The domain function's writes roll back with a failed commit.
	_, err = r.steps.CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, _ jobs.Job, st jobs.Step) (StepResult, error) {
		if _, err := tx.Exec(ctx, `UPDATE job_steps SET error_message = 'x' WHERE id = $1`, st.ID); err != nil {
			return StepResult{}, err
		}
		return StepResult{}, jobs.ErrConflict
	})
	wantErr(t, err, jobs.ErrConflict)
	if _, err := r.steps.CompleteStep(ctx, l, expanded("r0001")); err != nil {
		t.Fatal(err)
	}
	// A late duplicate of the same attempt is fenced: no second manifest.
	_, err = r.steps.CompleteStep(ctx, l, expanded("r0001", "r0002"))
	wantErr(t, err, jobs.ErrFenced)
	if n := r.count(t, `SELECT count(*) FROM job_steps WHERE parent_step_id = $1`, region.ID); n != 1 {
		t.Fatalf("children = %d", n)
	}
	// Identity is immutable, the manifest too.
	_, err = r.pool.Exec(ctx, `UPDATE job_steps SET branch_input_ref = 'other' WHERE parent_step_id = $1`, region.ID)
	if err == nil {
		t.Fatal("child identity changed")
	}
	_, err = r.pool.Exec(ctx, `UPDATE job_step_branches SET child_count = 2 WHERE step_id = $1`, region.ID)
	if err == nil {
		t.Fatal("manifest changed")
	}
}

func TestIntegrationBranchesInconsistentManifest(t *testing.T) {
	r := newBranchRun(t, branchPlan(true))
	ctx := testCtx(t)
	r.queueDue(t)
	r.complete(t, r.static(t, "base"), StepResult{})
	r.queueDue(t)
	r.complete(t, r.static(t, "extra"), StepResult{})
	region := r.static(t, "region")
	// Simulate a parent that succeeded without a manifest (data integrity).
	l := r.claimQueued(t, region)
	if _, err := r.pool.Exec(ctx, `UPDATE job_steps SET state = 'succeeded', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
		WHERE id = $1`, l.StepID); err != nil {
		t.Fatal(err)
	}
	if got := r.queueDue(t); len(got) != 0 {
		t.Fatalf("fan-in queued without a manifest: %v", got)
	}
	ch := r.settle(t)
	if len(ch) != 1 || ch[0].To != jobs.StateFailed || ch[0].Code != jobs.CodeFanInInconsistent {
		t.Fatalf("settle = %+v", ch)
	}
	if got := r.static(t, "merge").FailureClass; got != jobs.ClassDataIntegrity {
		t.Fatalf("class = %q", got)
	}
}

func TestIntegrationFailureClassRetryHistory(t *testing.T) {
	r := newBranchRun(t, branchPlan(true))
	ctx := testCtx(t)
	r.queueDue(t)
	base := r.static(t, "base")
	l := r.claimQueued(t, base)
	tr := jobs.Failure{Category: jobs.CategoryTransient, Code: "upstream_429", Message: "rate limited", Class: jobs.ClassTransient}
	if s, err := r.steps.Fail(ctx, l, tr, time.Millisecond); err != nil || s != jobs.StateRetryWait {
		t.Fatalf("fail = %s, %v", s, err)
	}
	st := r.step(t, base.ID)
	if st.FailureClass != jobs.ClassTransient || st.DueAt == nil {
		t.Fatalf("step = %+v", st)
	}
	fs, err := r.jobs.Failures(ctx, r.job.ID, base.ID, 0, 10)
	if err != nil || len(fs) != 1 || !fs[0].Retryable || fs[0].NextAction != jobs.NextRetryScheduled || fs[0].NextRetryAt == nil ||
		fs[0].Attempt != 1 {
		t.Fatalf("history = %+v, %v", fs, err)
	}
	time.Sleep(5 * time.Millisecond)
	if got := r.queueDue(t); !slices.Equal(got, []string{"base"}) {
		t.Fatalf("retry queue = %v", got)
	}
	r.complete(t, base, StepResult{})
	if st := r.step(t, base.ID); st.FailureClass != "" || st.ErrorCode != "" {
		t.Fatalf("class not cleared on success: %+v", st)
	}
	// An unclassified permanent failure keeps the step error but adds no
	// history row; a class/category mismatch is rejected up front.
	bad := jobs.Failure{Category: jobs.CategoryPermanent, Code: "x", Class: jobs.ClassTransient}
	if err := bad.Validate(); err == nil {
		t.Fatal("mismatched class accepted")
	}
}
