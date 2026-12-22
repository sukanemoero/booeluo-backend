package postgres

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// providerRequestsMigration returns the embedded migrations (0018 is
// provider_requests).
func providerRequestsMigration(t *testing.T) []Migration {
	t.Helper()
	ms, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	return ms
}

func TestIntegrationProviderRequests(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	if _, err := testMigrator(t, pool, providerRequestsMigration(t)).Apply(ctx); err != nil {
		t.Fatalf("apply: %v", err)
	}
	s := NewProviderRequestStore(pool)
	rec := budget.RequestRecord{Capability: jobs.CapabilityVision, RequestClass: "vision.image_json", Connection: "openrouter",
		Dialect: "openrouter", Model: "qwen/qwen4-35b-a3b", Routing: json.RawMessage(`{"only":["featherless"],"allow_fallbacks":false}`),
		LogicalID: "vision-abc", LedgerAttempt: 1, ReservationRef: "res-0123456789abcdef", EstimatedUSD: "0.0004284",
		ReservedUSD: "0.100000", InputDigest: sha256.Sum256([]byte("ids")), InputSummary: json.RawMessage(`{"images":1}`)}
	id, err := s.Begin(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	// Same reservation twice is rejected.
	if _, err := s.Begin(ctx, rec); err == nil {
		t.Fatal("duplicate reservation ref accepted")
	}
	res := budget.RequestResult{State: budget.StateUnknown, FailureClass: jobs.ClassTransient, ErrorCode: "timeout",
		CostStatus: budget.CostUnknown, Settlement: "unknown", Duration: 1500 * time.Millisecond}
	if err := s.Finish(ctx, id, res); err != nil {
		t.Fatal(err)
	}
	// Unknown can be reconciled once to a final state.
	res = budget.RequestResult{State: budget.StateSucceeded, HTTPStatus: 200, ProviderRequestID: "gen-1", ReportedUpstream: "Featherless",
		Usage: provider.Usage{PromptTokens: 1800, Cost: "0.0001512"}, CostUSD: "0.0001512", CostStatus: budget.CostReported,
		Settlement: "ok", ResultSummary: json.RawMessage(`{"tags":3}`)}
	if err := s.Finish(ctx, id, res); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(ctx, id, res); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("final record changed: %v", err)
	}
	row, err := s.Get(ctx, id)
	if err != nil || row.State != "succeeded" || row.CostUSD != "0.000151200" || row.ReservationRef != rec.ReservationRef {
		t.Fatalf("%+v %v", row, err)
	}
	// Identity columns are immutable even through raw SQL.
	if _, err := pool.Exec(ctx, "UPDATE provider_requests SET model = 'other' WHERE id = $1", id); err == nil {
		t.Fatal("identity update accepted")
	}
	// A failed record needs a class; a dispatched row needs no finish time.
	id2, err := s.Begin(ctx, budget.RequestRecord{Capability: jobs.CapabilityEmbedding, RequestClass: "embedding.image",
		Connection: "openrouter", Dialect: "openrouter", Model: "google/gemini-embedding-2", LogicalID: "emb-1", LedgerAttempt: 1,
		ReservationRef: "res-1111111111111111", EstimatedUSD: "0.0005", ReservedUSD: "0.1", InputDigest: sha256.Sum256([]byte("x"))})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(ctx, id2, budget.RequestResult{State: budget.StateFailed, Settlement: "failed"}); err == nil {
		t.Fatal("failed record without class accepted")
	}
	if err := s.Finish(ctx, id2, budget.RequestResult{State: budget.StateFailed, HTTPStatus: 402, FailureClass: jobs.ClassBlockedAuthPaymentConfig,
		ErrorCode: "payment_required", CostStatus: budget.CostNone, Settlement: "failed"}); err != nil {
		t.Fatal(err)
	}
	// No content columns exist.
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_name = 'provider_requests'
		AND table_schema = current_schema() AND column_name IN ('body', 'prompt', 'image', 'caption', 'api_key', 'request_body', 'response_body')`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("content columns: %d %v", n, err)
	}
}
