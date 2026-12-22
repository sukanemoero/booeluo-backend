package aiwire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// testKey is the bearer key of the mock providers (an obvious fake).
const testKey = "test-key-not-a-secret"

// fakeLedger is an in-memory budget.Ledger with a spending cap: settled
// amounts plus the reservations still held (open or unknown) never exceed
// the cap. It validates requests like every real ledger does.
type fakeLedger struct {
	mu        sync.Mutex
	cap       *big.Rat
	settled   *big.Rat
	held      map[string]*big.Rat
	n         int
	reserves  []budget.ReserveRequest
	settles   []budget.SettleRequest
	statusErr error
}

func newFakeLedger(capUSD string) *fakeLedger {
	c, ok := new(big.Rat).SetString(capUSD)
	if !ok {
		panic("bad cap " + capUSD)
	}
	return &fakeLedger{cap: c, settled: new(big.Rat), held: map[string]*big.Rat{}}
}

func (l *fakeLedger) Reserve(_ context.Context, r budget.ReserveRequest) (budget.Reservation, error) {
	if err := budget.CheckReserve(r); err != nil {
		return budget.Reservation{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	est := new(big.Rat)
	if !r.Free {
		if _, ok := est.SetString(r.EstUSD); !ok {
			return budget.Reservation{}, errors.New("fake ledger: bad estimate")
		}
	}
	total := new(big.Rat).Add(l.settled, est)
	for _, h := range l.held {
		total.Add(total, h)
	}
	if !r.Free && total.Cmp(l.cap) > 0 {
		return budget.Reservation{}, &budget.RefusedError{Reason: "spending cap reached"}
	}
	l.n++
	id := fmt.Sprintf("res-%016x", l.n)
	l.held[id] = est
	l.reserves = append(l.reserves, r)
	return budget.Reservation{ID: id, Attempt: l.n, ReservedUSD: est.FloatString(9)}, nil
}

func (l *fakeLedger) Settle(_ context.Context, s budget.SettleRequest) error {
	if err := budget.CheckSettle(s); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.held[s.ReservationID]; !ok {
		return errors.New("fake ledger: unknown reservation")
	}
	l.settles = append(l.settles, s)
	if s.Status == budget.SettleUnknown {
		return nil // the reservation stays held
	}
	actual, ok := new(big.Rat).SetString(s.ActualUSD)
	if !ok {
		return errors.New("fake ledger: bad amount")
	}
	l.settled.Add(l.settled, actual)
	delete(l.held, s.ReservationID)
	return nil
}

func (l *fakeLedger) Status(context.Context) (budget.Status, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.statusErr != nil {
		return budget.Status{}, l.statusErr
	}
	return budget.Status{OK: true, SettledUSD: l.settled.FloatString(9), CapUSD: l.cap.FloatString(9), Attempts: l.n}, nil
}

func (l *fakeLedger) snapshot() (reserves []budget.ReserveRequest, settles []budget.SettleRequest, held int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]budget.ReserveRequest(nil), l.reserves...), append([]budget.SettleRequest(nil), l.settles...), len(l.held)
}

// fakeRecorder is an in-memory budget.Recorder.
type fakeRecorder struct {
	mu      sync.Mutex
	begun   []budget.RequestRecord
	results []budget.RequestResult
}

func (m *fakeRecorder) Begin(_ context.Context, r budget.RequestRecord) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.begun = append(m.begun, r)
	return "rec-" + r.ReservationRef, nil
}

func (m *fakeRecorder) Finish(_ context.Context, _ string, r budget.RequestResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results = append(m.results, r)
	return nil
}

func (m *fakeRecorder) last(t *testing.T) (budget.RequestRecord, budget.RequestResult) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.begun) == 0 || len(m.results) != len(m.begun) {
		t.Fatalf("recorder: %d begun, %d finished", len(m.begun), len(m.results))
	}
	return m.begun[len(m.begun)-1], m.results[len(m.results)-1]
}

// fakeDeps wires in-memory ledgers (one per account, created on demand with
// capUSD) and an account check that reports the configured answer.
type fakeDeps struct {
	mu       sync.Mutex
	capUSD   string
	ledgers  map[string]*fakeLedger
	rec      *fakeRecorder
	matches  bool
	matchErr error
	asked    map[string]budget.AccountSpec
}

func newFakeDeps(capUSD string) *fakeDeps {
	return &fakeDeps{capUSD: capUSD, ledgers: map[string]*fakeLedger{}, rec: &fakeRecorder{}, matches: true,
		asked: map[string]budget.AccountSpec{}}
}

func (f *fakeDeps) ledger(account string) *fakeLedger {
	f.mu.Lock()
	defer f.mu.Unlock()
	l, ok := f.ledgers[account]
	if !ok {
		l = newFakeLedger(f.capUSD)
		f.ledgers[account] = l
	}
	return l
}

func (f *fakeDeps) deps() Deps {
	return Deps{
		Recorder: f.rec,
		Ledger:   func(account string) (budget.Ledger, error) { return f.ledger(account), nil },
		AccountMatches: func(_ context.Context, account string, spec budget.AccountSpec) (bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.asked[account] = spec
			return f.matches, f.matchErr
		},
		Log: slog.New(slog.NewTextHandler(discard{}, nil)),
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// counted serves h and counts every request it receives.
func counted(t *testing.T, h http.Handler) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// noCostProvider answers rerank and embeddings requests without a usage
// cost, like a provider that does not report what a call costs.
func noCostProvider() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/rerank"):
			_, _ = w.Write([]byte(`{"id":"gen-nocost-rerank","model":"test/reranker","results":[{"index":0,"relevance_score":0.9}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"no endpoint"}}`))
		}
	})
}

// v2Options describe the two-connection provider file of the tests:
// connection "eyes" serves vision, connection "words" serves embedding and
// rerank.
type v2Options struct {
	eyesURL, wordsURL string
	// wordsAccount is the budget account of "words" ("main" is the account
	// of "eyes"; "side" is a second account).
	wordsAccount string
	// wordsBilling is reported, estimated or free.
	wordsBilling string
	// profiles limits the profile blocks (default: vision, embedding, rerank).
	profiles []string
}

const v2Profiles = `  vision:
    id: test-vision-v1
    connection: eyes
    model: qwen/qwen4-35b-a3b
    routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
    max_tokens: 768
    temperature: 0.2
    reasoning_effort: none
    prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: test-snapshot}
  embedding:
    id: test-embed-v1
    connection: words
    space: test-space-1536-v1
    model: google/gemini-embedding-2
    routing: {only: [google-ai-studio], data_collection: deny}
    dimensions: 1536
    prices: {prompt_per_m: "0.20", image_per_m: "0.45", snapshot: test-snapshot}
  rerank:
    id: test-rerank-v1
    connection: words
    model: test/reranker
    routing: {only: [nvidia]}
    prices: {request_usd: "0.001", snapshot: test-snapshot}
`

// writeV2 writes the provider file and returns the providers section for
// it. The secrets directory is empty: tests add key files with writeKey.
func writeV2(t *testing.T, o v2Options) config.ProvidersConfig {
	t.Helper()
	if o.wordsAccount == "" {
		o.wordsAccount = "main"
	}
	if o.wordsBilling == "" {
		o.wordsBilling = "reported"
	}
	if o.eyesURL == "" {
		o.eyesURL = "http://127.0.0.1:9"
	}
	if o.wordsURL == "" {
		o.wordsURL = "http://127.0.0.1:9"
	}
	want := map[string]bool{}
	for _, p := range o.profiles {
		want[p] = true
	}
	var profiles strings.Builder
	keep := false
	for _, line := range strings.SplitAfter(v2Profiles, "\n") {
		if strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") {
			keep = len(want) == 0 || want[strings.TrimSuffix(strings.TrimSpace(line), ":")]
		}
		if keep {
			profiles.WriteString(line)
		}
	}
	y := `version: 2
budget:
  accounts:
    main: {cap_usd: "1.00", max_concurrent_paid: 2}
    side: {cap_usd: "2.00"}
connections:
  eyes:
    dialect: openrouter
    target: openrouter
    base_url: ` + o.eyesURL + `/api/v1
    allow_loopback_http: true
    auth: api_key
    api_key_file: eyes_key
    budget_account: main
    billing: reported
    request_timeout: 10s
  words:
    dialect: openrouter
    target: openrouter
    base_url: ` + o.wordsURL + `/api/v1
    allow_loopback_http: true
    auth: api_key
    api_key_file: words_key
    budget_account: ` + o.wordsAccount + `
    billing: ` + o.wordsBilling + `
    request_timeout: 10s
profiles:
` + profiles.String()
	dir := t.TempDir()
	secrets := filepath.Join(dir, "secrets")
	if err := os.Mkdir(secrets, 0o700); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "providers.yaml")
	if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	return config.ProvidersConfig{ConfigFile: p, SecretsDir: secrets}
}

func writeKey(t *testing.T, pc config.ProvidersConfig, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(pc.SecretsDir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
