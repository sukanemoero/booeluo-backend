package api_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

func TestIntegrationExecutionObservation(t *testing.T) {
	e := newEnv(t)
	ctx := testCtx(t)
	r := e.do("POST", "/v1/jobs", itClient, e.jobBody(), map[string]string{"Idempotency-Key": "execution-observation"})
	if r.code != 202 {
		t.Fatalf("create = %d %s", r.code, r.body)
	}
	id := parse(t, r).ID
	js, ss := postgres.NewJobStore(e.pool), postgres.NewStepStore(e.pool)
	all, err := js.Steps(ctx, id)
	if err != nil || len(all) != 1 {
		t.Fatalf("steps = %v, %v", all, err)
	}
	dispatch, err := ss.Queue(ctx, all[0].ID, postgres.DispatchMessage(""))
	if err != nil {
		t.Fatal(err)
	}
	lease, err := ss.Claim(ctx, jobs.ClaimRequest{StepID: dispatch.StepID, DispatchGeneration: dispatch.DispatchGeneration, Owner: "w", Lease: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.RecordPhase(ctx, lease, jobs.PhaseCheckpoint{Phase: jobs.PhaseHandlerRunning}); err != nil {
		t.Fatal(err)
	}
	if err := ss.RecordPhase(ctx, lease, jobs.PhaseCheckpoint{Phase: jobs.PhaseProviderHTTP}); err != nil {
		t.Fatal(err)
	}
	stale := lease
	stale.FencingToken++
	if err := ss.RecordPhase(ctx, stale, jobs.PhaseCheckpoint{Phase: jobs.PhaseResultCommit}); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("stale phase = %v", err)
	}
	get := func() map[string]any {
		t.Helper()
		got := e.do("GET", "/v1/jobs/"+id, itClient, "", nil)
		if got.code != 200 {
			t.Fatalf("get = %d %s", got.code, got.body)
		}
		var snap map[string]any
		if err := json.Unmarshal(got.body, &snap); err != nil {
			t.Fatal(err)
		}
		return snap
	}
	exec := func(s map[string]any) map[string]any {
		t.Helper()
		row := s["steps"].([]any)[0].(map[string]any)
		return row["execution"].(map[string]any)
	}
	snap := get()
	if snap["diagnostics_status"] != "available" || snap["outcome"] != "in_progress" || exec(snap)["phase"] != "provider_http_exchange" {
		t.Fatalf("running snapshot = %+v", snap)
	}
	p := postgres.NewProviderRequestStore(e.pool)
	req, err := p.Begin(ctx, budget.RequestRecord{Capability: jobs.CapabilityEmbedding, RequestClass: "embedding.image",
		Connection: "openrouter", Dialect: "openrouter", ProfileID: all[0].ProfileID, Model: "probe/model",
		Routing:   json.RawMessage(`{"only":["primeintellect/fp8"],"require_parameters":true,"zdr":true,"data_collection":"deny"}`),
		LogicalID: "execution-observation", LedgerAttempt: 1, ReservationRef: "execution-observation-reservation",
		EstimatedUSD: "0.001", ReservedUSD: "0.001", JobID: id, StepID: lease.StepID, Attempt: lease.Attempt, FencingToken: lease.FencingToken})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.RecordPhase(ctx, lease, jobs.PhaseCheckpoint{Phase: jobs.PhaseProviderRead}); err != nil {
		t.Fatal(err)
	}
	if err := p.Finish(ctx, req, budget.RequestResult{State: budget.StateFailed, HTTPStatus: 404,
		FailureClass: jobs.ClassBlockedAuthPaymentConfig, ErrorCode: "no_endpoint", CostStatus: "none", Settlement: "failed", Duration: 125 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := ss.Fail(ctx, lease, jobs.Failure{Category: jobs.CategoryPermanent, Class: jobs.ClassBlockedAuthPaymentConfig,
		Code: "no_endpoint", Message: "no compatible endpoint"}, 0); err != nil {
		t.Fatal(err)
	}
	if err := ss.RecordPhase(ctx, lease, jobs.PhaseCheckpoint{Phase: jobs.PhaseResultCommit}); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("terminal phase = %v", err)
	}
	snap = get()
	x := exec(snap)
	provider := x["provider"].(map[string]any)
	if snap["outcome"] != "failed" || x["phase"] != "provider_response_read" || provider["http_status"] != float64(404) || provider["duration_ms"] != float64(125) {
		t.Fatalf("failed snapshot = %+v", snap)
	}
	if other := e.do("GET", "/v1/jobs/"+id, itOther, "", nil); other.code != 404 {
		t.Fatalf("unauthorized observation = %d", other.code)
	}
	events, err := js.ListEvents(ctx, id, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ev := range events {
		if ev.Type == jobs.StepPhaseEvent {
			n++
		}
	}
	if n != 3 {
		t.Fatalf("phase events = %d, want 3", n)
	}
}
