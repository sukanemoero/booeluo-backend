package aiwire

// End-to-end check of the supported configuration path against a real
// PostgreSQL (skipped unless BOOELUO_TEST_POSTGRES_DSN is set) and a
// deterministic mock provider: provider file -> Provision -> Open (native
// ledger) -> a provider call through the budget gate.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers/providermock"
)

func itPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN is not set; skipping PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "it_ai_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.MaxConns = 6
	pool, err := postgres.Connect(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	m, err := postgres.NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	return pool
}

// v2File writes a version-2 provider file with two connections sharing
// one budget account: the reviewed embedding profile on `openrouter` and
// an operator-defined reranker on `second`.
func v2File(t *testing.T, dir, url, cap, embedModel, embedID, space string, dims string) string {
	t.Helper()
	y := `version: 2
budget:
  accounts:
    main:
      cap_usd: "` + cap + `"
      max_concurrent_paid: 2
connections:
  openrouter:
    dialect: openrouter
    target: openrouter
    base_url: ` + url + `/api/v1
    allow_loopback_http: true
    auth: api_key
    api_key_file: key
    budget_account: main
    billing: reported
  second:
    dialect: openai_compatible
    target: custom
    base_url: ` + url + `/api/v1
    allow_loopback_http: true
    auth: none
    capabilities: [rerank.text]
    budget_account: main
    billing: free
profiles:
  embedding:
    id: ` + embedID + `
    connection: openrouter
    space: ` + space + `
    model: ` + embedModel + `
    routing: {only: [google-ai-studio], data_collection: deny}
    dimensions: ` + dims + `
    prices: {prompt_per_m: "0.20", image_per_m: "0.45", snapshot: openrouter-2026-12-07}
  rerank:
    id: local-rerank-text-v1
    connection: second
    model: local/reranker
`
	p := filepath.Join(dir, "providers.yaml")
	if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestIntegrationProvisionOpenAndCall(t *testing.T) {
	pool := itPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mock := &providermock.Server{Key: "test-key-not-a-secret"}
	srv := httptest.NewServer(mock)
	defer srv.Close()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "key"), []byte("test-key-not-a-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	file := v2File(t, dir, srv.URL, "1.00", "google/gemini-embedding-2", jobs.P2EmbeddingProfileID, jobs.P2VisualSpaceID, "1536")
	pc := config.ProvidersConfig{ConfigFile: file}
	deps := PostgresDeps(pool, nil)

	// A role cannot start before provisioning: the account does not exist.
	if _, err := Open(ctx, pc, deps, providers.ProfileEmbedding); err == nil || !strings.Contains(err.Error(), "not provisioned") {
		t.Fatalf("open before provisioning: %v", err)
	}
	reg, err := LoadRegistry(pc)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // idempotent
		if err := Provision(ctx, pool, reg, discardLog()); err != nil {
			t.Fatalf("provision %d: %v", i, err)
		}
	}
	rt, err := Open(ctx, pc, deps)
	if err != nil {
		t.Fatal(err)
	}
	if rt.Embedding.Conn.Gate != rt.Rerank.Conn.Gate || len(rt.Accounts()) != 1 {
		t.Fatal("connections sharing a budget account must share one gate")
	}
	// Text query embedding through the gate, into the configured space.
	q := &QueryEmbedder{B: rt.Embedding}
	vec, err := q.EmbedQuery(ctx, jobs.P2EmbeddingProfileID, "a red bicycle")
	if err != nil || len(vec) != 1536 {
		t.Fatalf("embed query: len=%d err=%v", len(vec), err)
	}
	sp, fp, err := postgres.NewVectorStore(pool).Space(ctx, rt.Embedding.Space.ID)
	if err != nil || sp.Fingerprint() != fp || sp.Dimension != len(vec) {
		t.Fatalf("query vector and registered space disagree: %+v %v", sp, err)
	}
	var reservations, requests int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM budget_reservations WHERE status = 'settled_ok'),
		(SELECT count(*) FROM provider_requests p JOIN budget_reservations r ON r.id = p.budget_reservation_ref
		  WHERE p.state = 'succeeded' AND p.connection = 'openrouter')`).Scan(&reservations, &requests); err != nil {
		t.Fatal(err)
	}
	if reservations != 1 || requests != 1 {
		t.Fatalf("reservations=%d requests=%d, want 1 and 1", reservations, requests)
	}

	// A new process (a second Open) sees the same spending.
	rt2, err := Open(ctx, pc, deps, providers.ProfileEmbedding)
	if err != nil {
		t.Fatal(err)
	}
	st, err := rt2.Gate("main").Ledger().Status(ctx)
	if err != nil || st.Attempts != 1 {
		t.Fatalf("usage must survive a restart: %+v %v", st, err)
	}

	// Lowering the cap to what is already committed: the role must be
	// re-provisioned (limits differ), then the next call is refused and
	// nothing reaches the provider.
	file = v2File(t, dir, srv.URL, "0.000000001", "google/gemini-embedding-2", jobs.P2EmbeddingProfileID, jobs.P2VisualSpaceID, "1536")
	if _, err := Open(ctx, pc, deps, providers.ProfileEmbedding); err == nil || !strings.Contains(err.Error(), "other limits") {
		t.Fatalf("open with unprovisioned limits: %v", err)
	}
	reg, err = LoadRegistry(pc)
	if err != nil {
		t.Fatal(err)
	}
	if err := Provision(ctx, pool, reg, discardLog()); err != nil {
		t.Fatal(err)
	}
	rt3, err := Open(ctx, pc, deps, providers.ProfileEmbedding)
	if err != nil {
		t.Fatal(err)
	}
	before := mock.Snapshot()
	_, err = (&QueryEmbedder{B: rt3.Embedding}).EmbedQuery(ctx, jobs.P2EmbeddingProfileID, "another query")
	pe, ok := provider.AsError(err)
	if !ok || pe.Code != "budget_refused" || pe.Class != jobs.ClassBlockedAuthPaymentConfig {
		t.Fatalf("exhausted budget: %v", err)
	}
	if after := mock.Snapshot(); after != before {
		t.Fatalf("an exhausted budget must dispatch nothing: %+v -> %+v", before, after)
	}

	// Immutability: another model under the registered profile id, and
	// another dimension in the registered space, are both refused; a new
	// profile id with its own space is accepted and leaves the old ones.
	for name, f := range map[string]string{
		"model under an existing id": v2File(t, t.TempDir(), srv.URL, "1.00", "vendor/other-embed", "my-embed-v1", "my-space-v1", "768"),
	} {
		reg, err := providers.LoadRegistry(f, providers.RegistryOptions{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := Provision(ctx, pool, reg, discardLog()); err != nil {
			t.Fatalf("a new profile id with its own space must be accepted: %v", err)
		}
	}
	changed := v2File(t, t.TempDir(), srv.URL, "1.00", "vendor/changed-embed", "my-embed-v1", "my-space-v1", "768")
	reg, err = providers.LoadRegistry(changed, providers.RegistryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := Provision(ctx, pool, reg, discardLog()); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("a changed model under a registered profile id must conflict: %v", err)
	}
	otherDim := v2File(t, t.TempDir(), srv.URL, "1.00", "vendor/other-embed", "my-embed-v2", "my-space-v1", "1024")
	reg, err = providers.LoadRegistry(otherDim, providers.RegistryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := Provision(ctx, pool, reg, discardLog()); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("another dimension in a registered space must conflict: %v", err)
	}
	if _, err := postgres.NewProfileStore(pool).Get(ctx, jobs.P2EmbeddingProfileID); err != nil {
		t.Fatalf("the earlier profile must stay registered: %v", err)
	}

	// The status source reports capabilities and budget without secrets.
	cat, err := Catalog(rt3.Registry)
	if err != nil {
		t.Fatal(err)
	}
	ai, err := (&Status{Catalog: cat, Pool: pool}).AIStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ai.Enabled || len(ai.Budget) != 1 || ai.Budget[0].Available || ai.Search.SpaceID != jobs.P2VisualSpaceID {
		t.Fatalf("status: %+v", ai)
	}
	for _, c := range ai.Capabilities {
		if c.Capability == "embedding" && (c.Ready || c.BlockedCode != "budget_exhausted") {
			t.Fatalf("embedding must be blocked by the exhausted budget: %+v", c)
		}
		if c.Capability == "vision" && c.BlockedCode != "not_configured" {
			t.Fatalf("vision is not configured: %+v", c)
		}
	}
}
