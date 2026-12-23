package aiwire

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers/providermock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// standInLedger is a minimal stand-in for the legacy campaign ledger CLI
// (reserve, settle, status with the same JSON envelope), used when the real
// script is not installed on this machine so the legacy wiring is still
// exercised. It keeps counters in the ledger directory and has no policy.
const standInLedger = `import json, os, sys
a = sys.argv[1:]
d = a[a.index("--ledger-dir") + 1]
p = os.path.join(d, "state.json")
s = json.load(open(p)) if os.path.exists(p) else {"attempts": 0, "settled": 0}
def opt(n):
    return a[a.index(n) + 1]
if "reserve" in a:
    s["attempts"] += 1
    out = {"ok": True, "reservation_id": "res-%016x" % s["attempts"], "attempt": s["attempts"], "reserved_usd": opt("--est-usd")}
elif "settle" in a:
    s["settled"] += 1
    out = {"ok": True}
else:
    out = {"ok": True, "test_ledger": True, "attempts": s["attempts"], "max_attempts": 100, "remaining_attempts": 100 - s["attempts"]}
json.dump(s, open(p, "w"))
print(json.dumps(out))
`

// legacyLedger returns the legacy ledger configuration of a test: the real
// campaign ledger script with a private test directory when it is
// installed, else the stand-in.
func legacyLedger(t *testing.T) config.LedgerConfig {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	dir := t.TempDir()
	lc := config.LedgerConfig{Script: budget.DefaultLedgerScript, Dir: dir, Python: "python3", Phase: "smoke", Timeout: 30 * time.Second}
	pol, err := os.ReadFile(filepath.Join(filepath.Dir(budget.DefaultLedgerScript), "policy.json"))
	if err == nil {
		if err := os.WriteFile(filepath.Join(dir, "policy.json"), pol, 0o600); err != nil {
			t.Fatal(err)
		}
		return lc
	}
	lc.Script = filepath.Join(t.TempDir(), "ledger.py")
	if err := os.WriteFile(lc.Script, []byte(standInLedger), 0o600); err != nil {
		t.Fatal(err)
	}
	return lc
}

func providerFile(t *testing.T, baseURL, keyFile string) string {
	t.Helper()
	y := `connection:
  name: openrouter
  dialect: openrouter
  target: openrouter
  base_url: ` + baseURL + `
  api_key_file: ` + keyFile + `
  allow_loopback_http: true
  request_timeout: 10s
vision:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  max_tokens: 768
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
embedding:
  model: google/gemini-embedding-2
  routing: {only: [google-ai-studio], data_collection: deny}
  dimensions: 1536
  prices: {prompt_per_m: "0.20", image_per_m: "0.45", snapshot: openrouter-2026-12-07}
rerank:
  model: nvidia/nemotron-3.5-rerank-8b:free
  routing: {only: [nvidia]}
regions:
  id: or-qwen4-detect-v1
  max_regions: 8
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
compare:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  temperature: 0.2
  reasoning_effort: none
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
`
	p := filepath.Join(t.TempDir(), "providers.yaml")
	if err := os.WriteFile(p, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestOpenQueryEmbedderAndTextReranker(t *testing.T) {
	ledger := legacyLedger(t)
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte(testKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := &providermock.Server{Key: testKey}
	srv := httptest.NewServer(m)
	defer srv.Close()
	pc := config.ProvidersConfig{ConfigFile: providerFile(t, srv.URL+"/api/v1", key),
		Ledger: ledger}
	ctx := context.Background()
	// A legacy file needs no native ledger wiring: the gate is the legacy
	// campaign ledger CLI.
	p, err := Open(ctx, pc, Deps{})
	if err != nil {
		t.Fatal(err)
	}
	if !p.Legacy() || p.Phase != budget.PhaseSmoke {
		t.Fatalf("legacy %v phase %q", p.Legacy(), p.Phase)
	}
	if p.Vision == nil || p.Embedding == nil || p.Rerank == nil || p.Regions == nil || p.Compare == nil {
		t.Fatalf("legacy file must bind every capability: %+v", p.Bindings())
	}
	if !p.Embedding.Conn.Loopback {
		t.Fatal("loopback not detected")
	}
	// Pinned profiles equal the profiles derived from this config (only
	// endpoint and key differ, which are not part of the identity), both
	// through the bindings and through the legacy helpers.
	pinned, err := PinnedProfiles()
	if err != nil || len(pinned) != 6 {
		t.Fatalf("%v", err)
	}
	cfg := p.Registry.LegacyConfig()
	ad, err := providers.BuildPlanOnly(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ep, _ := EmbeddingProfile(cfg, ad)
	vp, _ := VisionProfile(cfg, ad)
	rp, _ := RerankProfile(cfg, ad)
	dp, err := DetectionProfile(cfg, ad)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := ComparisonProfile(cfg, ad)
	if err != nil {
		t.Fatal(err)
	}
	if dp.ID != jobs.P2DetectProfileID || dp.Capability != jobs.CapabilityDetection ||
		cp.ID != jobs.P2CompareProfileID || cp.Capability != jobs.CapabilityComparison {
		t.Fatalf("s4 profiles %+v %+v", dp, cp)
	}
	bound := []jobs.Profile{p.Vision.Profile, p.Embedding.Profile, p.Rerank.Profile, p.Regions.Profile, p.Compare.Profile}
	for i, want := range []jobs.Profile{vp, ep, rp, dp, cp} {
		if pinned[i].Fingerprint() != want.Fingerprint() || bound[i].Fingerprint() != want.Fingerprint() || bound[i].ID != want.ID {
			t.Fatalf("profile %s differs from the pinned definition", want.ID)
		}
		if err := CheckPinned(bound[i]); err != nil {
			t.Fatal(err)
		}
	}
	if p.Bindings() != jobs.DefaultSemanticBindings() {
		t.Fatalf("legacy bindings %+v", p.Bindings())
	}
	q := &QueryEmbedder{B: p.Embedding}
	vec, err := q.EmbedQuery(ctx, ep.ID, "red square")
	if err != nil || len(vec) != 1536 {
		t.Fatalf("embed query: %d %v", len(vec), err)
	}
	if _, err := q.EmbedQuery(ctx, "other", "x"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("other profile: %v", err)
	}
	rr := &TextReranker{B: p.Rerank}
	caps, err := rr.Capabilities(ctx, rp.ID)
	if err != nil || !caps.TextToText || caps.TextToImage || caps.TextToMixed || caps.ImageToImage {
		t.Fatalf("caps %+v %v", caps, err)
	}
	res, err := rr.Rerank(ctx, rerank.Request{ProfileID: rp.ID, Query: "red", TopN: 2,
		Documents: []rerank.Document{{Text: "a red square Tags: red_square"}, {Text: ""}}})
	if err != nil || len(res.Results) != 2 || res.Results[0].Index != 0 {
		t.Fatalf("rerank %+v %v", res, err)
	}
	ref := content.RevisionRef{AssetID: "a", Revision: 1, Generation: 1}
	_, err = rr.Rerank(ctx, rerank.Request{ProfileID: rp.ID, Query: "red", TopN: 1, Documents: []rerank.Document{{Text: "x", Image: &ref}}})
	var re *rerank.Error
	if !errors.As(err, &re) || re.Code != "image_documents_refused" {
		t.Fatalf("image document: %v", err)
	}
	c := m.Snapshot()
	if c.Embeddings != 1 || c.Rerank != 1 || c.RerankImageParts != 0 || c.Rejected != 0 {
		t.Fatalf("mock counts %+v", c)
	}
	// One connection, one gate: every binding shares the legacy ledger.
	if len(p.Accounts()) != 1 || p.Embedding.Conn.Gate != p.Rerank.Conn.Gate || p.Vision.Conn.Gate != p.Rerank.Conn.Gate {
		t.Fatalf("legacy gates %v", p.Accounts())
	}
	st, err := p.Embedding.Conn.Gate.Ledger().Status(ctx)
	if err != nil || st.Attempts != 2 || !st.TestLedger {
		t.Fatalf("ledger %+v %v", st, err)
	}
}

func TestOpenRefusesTestLedgerForRemoteEndpoint(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte(testKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pc := config.ProvidersConfig{ConfigFile: providerFile(t, "https://openrouter.ai/api/v1", key),
		Ledger: config.LedgerConfig{Script: budget.DefaultLedgerScript, Dir: t.TempDir(), Python: "python3", Phase: "smoke", Timeout: time.Second}}
	if _, err := Open(context.Background(), pc, Deps{}); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("remote endpoint with test ledger: %v", err)
	}
}

func TestRerankProfileIDFollowsConfig(t *testing.T) {
	cfg := providers.OpenRouterDefaults("")
	ad, err := providers.BuildPlanOnly(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := RerankProfile(cfg, ad); err != nil || p.ID != RerankProfileID {
		t.Fatalf("default %+v %v", p.ID, err)
	}
	cfg.Rerank = providers.QwenZDRRerank()
	ad, err = providers.BuildPlanOnly(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p, err := RerankProfile(cfg, ad)
	if err != nil || p.ID != providers.QwenZDRRerankID || p.Model != "qwen/qwen3-reranker-8b" {
		t.Fatalf("qwen %+v %v", p, err)
	}
}

func TestCheckPinnedRefusesChangedRerankUnderSameID(t *testing.T) {
	cfg := providers.OpenRouterDefaults("")
	cfg.Rerank = providers.QwenZDRRerank()
	ad, _ := providers.BuildPlanOnly(cfg)
	p, _ := RerankProfile(cfg, ad)
	if err := CheckPinned(p); err != nil {
		t.Fatal(err)
	}
	cfg.Rerank.Routing.ZDR = nil // same id, weaker data policy
	ad, _ = providers.BuildPlanOnly(cfg)
	p, _ = RerankProfile(cfg, ad)
	if err := CheckPinned(p); err == nil {
		t.Fatal("changed definition under the reviewed id accepted")
	}
	cfg.Rerank.ID = "or-unreviewed-rerank-v1"
	ad, _ = providers.BuildPlanOnly(cfg)
	p, _ = RerankProfile(cfg, ad)
	if err := CheckPinned(p); err == nil {
		t.Fatal("unreviewed profile accepted")
	}
}
