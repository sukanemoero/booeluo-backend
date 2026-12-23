package budget

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// testLedger copies policy.json into a temp dir; the real ledger.jsonl is
// never touched (--ledger-dir).
func testLedger(t *testing.T) *CLI {
	t.Helper()
	if _, err := exec.LookPath(DefaultPython); err != nil {
		t.Skip("python3 not available")
	}
	if _, err := os.Stat(DefaultLedgerScript); err != nil {
		t.Skip("campaign ledger script not available")
	}
	pol, err := os.ReadFile(filepath.Join(filepath.Dir(DefaultLedgerScript), "policy.json"))
	if err != nil {
		t.Skip("campaign policy not available")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "policy.json"), pol, 0o600); err != nil {
		t.Fatal(err)
	}
	return &CLI{Python: DefaultPython, Script: DefaultLedgerScript, Dir: dir, Timeout: DefaultTimeout}
}

func readEvents(t *testing.T, c *CLI) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(c.Dir, "ledger.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

func TestCLIReserveSettleStatus(t *testing.T) {
	c := testLedger(t)
	ctx := context.Background()
	st, err := c.Status(ctx)
	if err != nil || !st.TestLedger || st.Attempts != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	r, err := c.Reserve(ctx, ReserveRequest{Capability: "vision", Model: "qwen/qwen4-35b-a3b", LogicalID: "t-1", EstUSD: "0.0004",
		Upstream: "featherless", Bounds: "max_tokens=768"})
	if err != nil {
		t.Fatal(err)
	}
	if r.ReservedUSD != "0.100000" || r.Attempt != 1 {
		t.Fatalf("%+v", r)
	}
	// A second paid reservation while one is open is refused (concurrency).
	_, err = c.Reserve(ctx, ReserveRequest{Capability: "vision", Model: "qwen/qwen4-35b-a3b", LogicalID: "t-2", EstUSD: "0.0004"})
	var re *RefusedError
	if !errors.As(err, &re) || !re.Concurrency {
		t.Fatalf("want concurrency refusal, got %v", err)
	}
	if err := c.Settle(ctx, SettleRequest{ReservationID: r.ID, ActualUSD: "0.0001512", Status: SettleOK,
		ProviderRequestID: "gen-1", UsageJSON: `{"prompt_tokens":10,"cost":"0.0001512"}`}); err != nil {
		t.Fatal(err)
	}
	st, _ = c.Status(ctx)
	if st.CommittedUSD != "0.000151" || st.Attempts != 1 || len(st.OpenPaidReservations) != 0 {
		t.Fatalf("%+v", st)
	}
	// Free model: no minimum reservation, still an attempt.
	fr, err := c.Reserve(ctx, ReserveRequest{Capability: "rerank", Model: "nvidia/nemotron-3.5-rerank-8b:free", LogicalID: "t-3", EstUSD: "0"})
	if err != nil || fr.ReservedUSD != "0.000000" {
		t.Fatalf("%+v %v", fr, err)
	}
	// Unsafe fields are refused before running the ledger.
	if _, err := c.Reserve(ctx, ReserveRequest{Capability: "vision", Model: "m", LogicalID: "x", EstUSD: "0", Purpose: "data:image/png;base64,AAAA"}); err == nil {
		t.Fatal("data URL accepted as a ledger field")
	}
	for _, e := range readEvents(t, c) {
		raw, _ := json.Marshal(e)
		if strings.Contains(string(raw), "data:") {
			t.Fatal("ledger event carries image data")
		}
	}
}

// fakeCall returns a guarded call with a fixed outcome.
func fakeCall(info provider.CallInfo, err error) Call {
	return func(context.Context) (provider.CallInfo, json.RawMessage, error) {
		return info, json.RawMessage(`{"dimension":1536}`), err
	}
}

type memRecorder struct {
	mu      sync.Mutex
	begun   []RequestRecord
	results map[string]RequestResult
	failBeg bool
}

func (m *memRecorder) Begin(_ context.Context, r RequestRecord) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failBeg {
		return "", errors.New("db down")
	}
	m.begun = append(m.begun, r)
	return "rec-" + r.ReservationRef, nil
}

func (m *memRecorder) Finish(_ context.Context, id string, r RequestResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.results == nil {
		m.results = map[string]RequestResult{}
	}
	m.results[id] = r
	return nil
}

func spec(model, logical string) Spec {
	return Spec{Record: RequestRecord{Capability: jobs.CapabilityEmbedding, RequestClass: "embedding.image", Connection: "openrouter",
		Dialect: "openrouter", Model: model, LogicalID: logical, EstimatedUSD: "0.0005"}, Upstream: "google-vertex"}
}

func TestExecuteSettlements(t *testing.T) {
	c := testLedger(t)
	g, err := NewGate(c, PhaseSmoke, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := &memRecorder{}
	ctx := context.Background()
	paid := "google/gemini-embedding-2"

	// Success with reported cost: ok, actual cost.
	st, err := g.Execute(ctx, rec, spec(paid, "e-ok"), fakeCall(provider.CallInfo{RequestID: "embd-1", HTTPStatus: 200,
		Usage: provider.Usage{PromptTokens: 1032, Cost: "0.0004644"}}, nil))
	if err != nil || st.Status != SettleOK || st.ActualUSD != "0.0004644" || st.RecordID == "" {
		t.Fatalf("%+v %v", st, err)
	}
	if r := rec.results[st.RecordID]; r.State != StateSucceeded || r.CostStatus != CostReported || string(r.ResultSummary) != `{"dimension":1536}` {
		t.Fatalf("%+v", r)
	}
	if rec.begun[0].ReservationRef != st.ReservationID || rec.begun[0].ReservedUSD != "0.100000" {
		t.Fatalf("%+v", rec.begun[0])
	}

	// Rejected before inference (401): failed, zero cost, blocked class.
	authErr := provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "auth_failed", "x", provider.OutcomeRejected, nil)
	st, err = g.Execute(ctx, rec, spec(paid, "e-auth"), fakeCall(provider.CallInfo{}, authErr))
	if !errors.Is(err, authErr) || st.Status != SettleFailed || st.ActualUSD != "0" {
		t.Fatalf("%+v %v", st, err)
	}
	if r := rec.results[st.RecordID]; r.State != StateFailed || r.FailureClass != jobs.ClassBlockedAuthPaymentConfig {
		t.Fatalf("%+v", r)
	}

	// Timeout after send: unknown keeps the reservation counted.
	toErr := provider.NewError(jobs.ClassTransient, "timeout", "x", provider.OutcomeUnknown, nil)
	st, _ = g.Execute(ctx, rec, spec(paid, "e-timeout"), fakeCall(provider.CallInfo{}, toErr))
	if st.Status != SettleUnknown {
		t.Fatalf("%+v", st)
	}
	// Success without reported cost on a paid model: unknown too.
	st, _ = g.Execute(ctx, rec, spec(paid, "e-nocost"), fakeCall(provider.CallInfo{HTTPStatus: 200}, nil))
	if st.Status != SettleUnknown || rec.results[st.RecordID].State != StateSucceeded {
		t.Fatalf("%+v", st)
	}
	// Invalid but billed output with cost: failed at actual cost.
	inv := provider.NewError(jobs.ClassInvalidInput, "output_truncated", "x", provider.OutcomeCompleted, nil)
	inv.Info = provider.CallInfo{RequestID: "gen-9", Usage: provider.Usage{Cost: "0.0003"}}
	st, _ = g.Execute(ctx, rec, spec(paid, "e-invalid"), fakeCall(provider.CallInfo{}, inv))
	if st.Status != SettleFailed || st.ActualUSD != "0.0003" {
		t.Fatalf("%+v", st)
	}
	status, _ := c.Status(ctx)
	// 0.0004644 + 0.1 + 0.1 (two unknowns) + 0.0003 -> committed rounded by the ledger.
	if status.UnresolvedUSD != "0.200000" || len(status.UnknownReservations) != 2 || status.Attempts != 5 {
		t.Fatalf("%+v", status)
	}

	// Per-logical-id cap: the third attempt of the same logical request is refused.
	for i := 0; i < 2; i++ {
		if _, err := g.Execute(ctx, rec, spec(paid, "e-cap"), fakeCall(provider.CallInfo{Usage: provider.Usage{Cost: "0"}}, nil)); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	_, err = g.Execute(ctx, rec, spec(paid, "e-cap"), func(context.Context) (provider.CallInfo, json.RawMessage, error) {
		calls++
		return provider.CallInfo{}, nil, nil
	})
	pe, ok := provider.AsError(err)
	if !ok || pe.Class != jobs.ClassBlockedAuthPaymentConfig || pe.Code != "budget_refused" || calls != 0 {
		t.Fatalf("cap: %v calls=%d", err, calls)
	}

	// Recorder failure: settled failed $0, never dispatched.
	rec.failBeg = true
	_, err = g.Execute(ctx, rec, spec(paid, "e-rec"), func(context.Context) (provider.CallInfo, json.RawMessage, error) {
		calls++
		return provider.CallInfo{}, nil, nil
	})
	if pe, ok := provider.AsError(err); !ok || pe.Code != "request_record_failed" || calls != 0 {
		t.Fatalf("recorder failure: %v", err)
	}
	status, _ = c.Status(ctx)
	if len(status.OpenPaidReservations) != 0 {
		t.Fatalf("open reservations left: %+v", status)
	}
}

func TestMoneyLimitBlocks(t *testing.T) {
	c := testLedger(t)
	// Shrink the copied test policy so the limit is reached quickly.
	pol := filepath.Join(c.Dir, "policy.json")
	raw, _ := os.ReadFile(pol)
	var p map[string]any
	_ = json.Unmarshal(raw, &p)
	p["smoke_limit_usd"] = "0.15"
	raw, _ = json.Marshal(p)
	_ = os.WriteFile(pol, raw, 0o600)
	g, _ := NewGate(c, PhaseSmoke, nil)
	ctx := context.Background()
	unknown := provider.NewError(jobs.ClassTransient, "timeout", "x", provider.OutcomeUnknown, nil)
	if _, err := g.Execute(ctx, nil, spec("paid/model", "m-1"), fakeCall(provider.CallInfo{}, unknown)); err == nil {
		t.Fatal("expected the call error")
	}
	_, err := g.Execute(ctx, nil, spec("paid/model", "m-2"), fakeCall(provider.CallInfo{}, nil))
	pe, ok := provider.AsError(err)
	if !ok || pe.Code != "budget_refused" || pe.Class != jobs.ClassBlockedAuthPaymentConfig || pe.Retryable() {
		t.Fatalf("%v", err)
	}
}

// Two gates model two processes sharing the ledger: the ledger refuses
// the second concurrent paid reservation; the refusal is resource
// pressure (retry later), never a dispatch.
func TestCrossProcessPaidConcurrency(t *testing.T) {
	c := testLedger(t)
	g1, _ := NewGate(c, PhaseSmoke, nil)
	g2, _ := NewGate(c, PhaseSmoke, nil)
	ctx := context.Background()
	inFlight := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := g1.Execute(ctx, nil, spec("paid/model", "c-1"), func(context.Context) (provider.CallInfo, json.RawMessage, error) {
			close(inFlight)
			<-release
			return provider.CallInfo{Usage: provider.Usage{Cost: "0.0001"}}, nil, nil
		})
		done <- err
	}()
	<-inFlight
	dispatched := false
	_, err := g2.Execute(ctx, nil, spec("paid/model", "c-2"), func(context.Context) (provider.CallInfo, json.RawMessage, error) {
		dispatched = true
		return provider.CallInfo{}, nil, nil
	})
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	pe, ok := provider.AsError(err)
	if !ok || pe.Class != jobs.ClassResourcePressure || pe.Code != "budget_concurrency" || dispatched {
		t.Fatalf("%v dispatched=%v", err, dispatched)
	}
	// Free models are not limited by paid concurrency.
	if _, err := g2.Execute(ctx, nil, spec("nvidia/x:free", "c-3"), fakeCall(provider.CallInfo{}, nil)); err != nil {
		t.Fatal(err)
	}
}

func TestInProcessPaidSerialization(t *testing.T) {
	c := testLedger(t)
	g, _ := NewGate(c, PhaseSmoke, nil)
	ctx := context.Background()
	var wg sync.WaitGroup
	var mu sync.Mutex
	active, maxActive := 0, 0
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := g.Execute(ctx, nil, spec("paid/model", "s-"+string(rune('a'+i))), func(context.Context) (provider.CallInfo, json.RawMessage, error) {
				mu.Lock()
				active++
				maxActive = max(maxActive, active)
				mu.Unlock()
				mu.Lock()
				active--
				mu.Unlock()
				return provider.CallInfo{Usage: provider.Usage{Cost: "0"}}, nil, nil
			})
			if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if maxActive != 1 {
		t.Fatalf("max concurrent paid calls %d", maxActive)
	}
}

func TestLedgerCorruptFailsClosed(t *testing.T) {
	c := testLedger(t)
	if err := os.WriteFile(filepath.Join(c.Dir, "ledger.jsonl"), []byte("{not json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	g, _ := NewGate(c, PhaseSmoke, nil)
	_, err := g.Execute(context.Background(), nil, spec("paid/model", "x"), fakeCall(provider.CallInfo{}, nil))
	pe, ok := provider.AsError(err)
	if !ok || pe.Code != "budget_unavailable" || pe.Class != jobs.ClassBlockedAuthPaymentConfig {
		t.Fatalf("%v", err)
	}
	if !errors.Is(err, ErrLedger) {
		t.Fatal("ledger error not wrapped")
	}
}

func TestSettleArgsValidation(t *testing.T) {
	for _, s := range []SettleRequest{
		{ReservationID: "res-zz", ActualUSD: "0", Status: SettleOK},
		{ReservationID: "res-0123456789abcdef", ActualUSD: "-1", Status: SettleOK},
		{ReservationID: "res-0123456789abcdef", ActualUSD: "0", Status: "maybe"},
		{ReservationID: "res-0123456789abcdef", ActualUSD: "0", Status: SettleOK, UsageJSON: `{"x":{"nested":1}}`},
	} {
		if _, err := s.args(); err == nil {
			t.Errorf("%+v accepted", s)
		}
	}
	if LogicalID("vision", "j", "s") != LogicalID("vision", "j", "s") || LogicalID("vision", "j", "s") == LogicalID("vision", "j", "t") {
		t.Fatal("logical id not stable/distinct")
	}
}
