package aiwire

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers/providermock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

const templateDir = "../../../deploy/config"

func templateCatalog(t *testing.T, name string) *Runtime {
	t.Helper()
	// An empty secrets directory: a catalog must never need a key.
	reg, err := LoadRegistry(config.ProvidersConfig{ConfigFile: filepath.Join(templateDir, name), SecretsDir: t.TempDir()})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if reg.Legacy() {
		t.Fatalf("%s: template is not a version-2 file", name)
	}
	cat, err := Catalog(reg)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return cat
}

// The compatibility template must keep the reviewed identities byte for
// byte: installations provisioned from the pinned profiles stay compatible.
func TestCatalogExampleTemplateEqualsPinnedProfiles(t *testing.T) {
	cat := templateCatalog(t, "providers.legacy.example.yaml")
	pinned, err := PinnedProfiles()
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]jobs.Profile{}
	for _, p := range pinned {
		byID[p.ID] = p
	}
	got := cat.Profiles()
	if len(got) != 5 {
		t.Fatalf("profiles %d, want 5", len(got))
	}
	for _, p := range got {
		want, ok := byID[p.ID]
		if !ok {
			t.Fatalf("profile %q of the template is not a reviewed profile", p.ID)
		}
		if p.Fingerprint() != want.Fingerprint() {
			t.Errorf("profile %q: fingerprint differs from the reviewed definition\n got %+v\nwant %+v", p.ID, p, want)
		}
		if err := CheckPinned(p); err != nil {
			t.Error(err)
		}
	}
	if cat.Bindings() != jobs.DefaultSemanticBindings() {
		t.Errorf("bindings %+v", cat.Bindings())
	}
	if cat.Rerank.Profile.ID != RerankProfileID {
		t.Errorf("rerank id %q", cat.Rerank.Profile.ID)
	}
	if !reflect.DeepEqual(cat.Embedding.Space, VisualSpace()) {
		t.Errorf("space %+v, want %+v", cat.Embedding.Space, VisualSpace())
	}
	if !reflect.DeepEqual(cat.Embedding.Member, VisualMember()) {
		t.Errorf("member %+v, want %+v", cat.Embedding.Member, VisualMember())
	}
	// A catalog holds no gate: its bindings cannot be used to send.
	if len(cat.Accounts()) != 0 || cat.Embedding.Conn.Gate != nil {
		t.Error("catalog opened a budget gate")
	}
	if _, err := (&QueryEmbedder{B: cat.Embedding}).EmbedQuery(context.Background(), cat.Embedding.Profile.ID, "x"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Errorf("catalog query embedder: %v", err)
	}
	if _, err := (&TextReranker{B: cat.Rerank}).Capabilities(context.Background(), cat.Rerank.Profile.ID); err == nil {
		t.Error("catalog reranker claims to serve")
	}
}

func TestCatalogMixedAndSelfHostedTemplates(t *testing.T) {
	mixed := templateCatalog(t, "providers.mixed.example.yaml")
	if len(mixed.Profiles()) != 10 || len(mixed.Representations) != 5 || mixed.Bindings().Vision != "or-qwen4-understanding-v3" || len(mixed.Bindings().Missing(jobs.P2FineGrainedPlanVersion)) != 0 {
		t.Fatalf("mixed bindings %+v", mixed.Bindings())
	}
	if r := mixed.Rerank; r.Profile.Connection != "reranker" || r.Conn.Spec.Billing != providers.BillingEstimated ||
		r.Profile.ID == RerankProfileID {
		t.Fatalf("mixed rerank %+v", r.Profile)
	}
	if v := mixed.Vision; v.Profile.Connection != "openrouter" || v.Conn.Spec.Billing != providers.BillingReported ||
		v.Conn.Spec.BudgetAccount != mixed.Rerank.Conn.Spec.BudgetAccount {
		t.Fatalf("mixed vision %+v", v.Conn.Spec.BudgetAccount)
	}
	if !reflect.DeepEqual(mixed.Embedding.Space, VisualSpace()) {
		t.Errorf("mixed space %+v", mixed.Embedding.Space)
	}

	local := templateCatalog(t, "providers.selfhosted.example.yaml")
	if local.Vision == nil || local.Regions == nil || local.Compare == nil || local.Embedding != nil || local.Rerank != nil {
		t.Fatalf("self-hosted bindings %+v", local.Bindings())
	}
	if c := local.Vision.Conn; c.Spec.Billing != providers.BillingFree || c.Spec.Auth != providers.AuthNone || !c.Loopback {
		t.Fatalf("self-hosted connection %+v", c.Spec.Billing)
	}
	pinned, _ := PinnedProfiles()
	for _, p := range local.Profiles() {
		for _, q := range pinned {
			if p.ID == q.ID {
				t.Errorf("self-hosted template reuses the reviewed id %q", p.ID)
			}
		}
	}
	avail := PlanAvailability(config.ProvidersConfig{ConfigFile: "x"}, local, "")
	if ok, _ := avail(jobs.P2SemanticV3RefreshPlanVersion); !ok {
		t.Error("self-hosted: the refresh plan needs only regions and compare")
	}
	if ok, reason := avail(jobs.P2SemanticV2PlanVersion); ok || !strings.Contains(reason, "embedding") {
		t.Errorf("self-hosted: p2-semantic-v2 available=%v reason %q", ok, reason)
	}
}

func TestLoadRegistryLedgerChoice(t *testing.T) {
	v2 := writeV2(t, v2Options{})
	legacy := config.ProvidersConfig{ConfigFile: providerFile(t, "https://openrouter.ai/api/v1", "/nonexistent/key")}

	if _, err := LoadRegistry(config.ProvidersConfig{}); err == nil || !strings.Contains(err.Error(), "providers.config_file") {
		t.Errorf("no file: %v", err)
	}
	if _, err := LoadRegistry(config.ProvidersConfig{ConfigFile: "/nonexistent/providers.yaml"}); err == nil ||
		!strings.Contains(err.Error(), "BOOELUO_PROVIDERS_CONFIG_FILE") || !strings.Contains(err.Error(), "/nonexistent/providers.yaml") {
		t.Errorf("missing file: %v", err)
	}
	// Good combinations.
	if reg, err := LoadRegistry(v2); err != nil || reg.Legacy() {
		t.Errorf("version-2 file without legacy ledger: %v", err)
	}
	// The defaults of the legacy ledger section (python, phase, timeout)
	// are not a choice of the legacy ledger.
	withDefaults := v2
	withDefaults.Ledger = config.LedgerConfig{Python: "python3", Phase: "smoke"}
	if _, err := LoadRegistry(withDefaults); err != nil {
		t.Errorf("version-2 file with ledger defaults: %v", err)
	}
	withScript := legacy
	withScript.Ledger.Script = "/opt/ledger/ledger.py"
	if reg, err := LoadRegistry(withScript); err != nil || !reg.Legacy() {
		t.Errorf("legacy file with ledger.script: %v", err)
	}
	// A legacy file without the legacy ledger: refused with the way out.
	_, err := LoadRegistry(legacy)
	if err == nil || !strings.Contains(err.Error(), "providers.ledger.script") || !strings.Contains(err.Error(), "version: 2") ||
		!strings.Contains(err.Error(), "providers.example.yaml") {
		t.Errorf("legacy file without ledger.script: %v", err)
	}
	onlyDir := legacy
	onlyDir.Ledger.Dir = t.TempDir()
	if _, err := LoadRegistry(onlyDir); err == nil || !strings.Contains(err.Error(), "version: 2") {
		t.Errorf("legacy file with ledger.dir only: %v", err)
	}
	// A version-2 file with either legacy ledger setting: two budget
	// authorities, refused.
	for name, lc := range map[string]config.LedgerConfig{
		"script": {Script: "/opt/ledger/ledger.py"},
		"dir":    {Dir: t.TempDir()},
	} {
		pc := v2
		pc.Ledger = lc
		_, err := LoadRegistry(pc)
		if err == nil || !strings.Contains(err.Error(), "conflicting") || !strings.Contains(err.Error(), "BOOELUO_PROVIDERS_LEDGER_SCRIPT") {
			t.Errorf("version-2 file with ledger.%s: %v", name, err)
		}
	}
}

// Open with a version-2 file needs the native ledger wiring.
func TestOpenV2RequiresNativeLedgerWiring(t *testing.T) {
	pc := writeV2(t, v2Options{})
	writeKey(t, pc, "eyes_key", testKey+"\n")
	writeKey(t, pc, "words_key", testKey+"\n")
	if _, err := Open(context.Background(), pc, Deps{}); err == nil || !strings.Contains(err.Error(), "native budget ledger") {
		t.Fatalf("no deps: %v", err)
	}
}

func TestOpenReadsOnlyTheKeysOfTheRequestedCapabilities(t *testing.T) {
	eyes := &providermock.Server{Key: testKey}
	eyesSrv, eyesN := counted(t, eyes)
	words := &providermock.Server{Key: testKey}
	wordsSrv, wordsN := counted(t, words)
	pc := writeV2(t, v2Options{eyesURL: eyesSrv.URL, wordsURL: wordsSrv.URL})
	ctx := context.Background()

	// Only the key of "words" exists: a role serving embedding and rerank
	// starts, and never touches the connection of vision.
	writeKey(t, pc, "words_key", testKey+"\n")
	fd := newFakeDeps("1.00")
	rt, err := Open(ctx, pc, fd.deps(), providers.ProfileEmbedding, providers.ProfileRerank)
	if err != nil {
		t.Fatalf("open embedding+rerank without the vision key: %v", err)
	}
	if rt.Vision != nil || rt.Embedding == nil || rt.Rerank == nil || rt.Legacy() || rt.Phase != budget.PhaseCampaign {
		t.Fatalf("bound %+v", rt.Bindings())
	}
	if rt.Embedding.Conn != rt.Rerank.Conn {
		t.Error("one connection opened twice")
	}
	g := rt.Rerank.Conn.Guard()
	if g.Connection != "words" || g.Billing != budget.BillingReported || g.Dialect != "openrouter" || g.Gate == nil || g.Recorder == nil {
		t.Errorf("guard %+v", g)
	}
	if !rt.Rerank.Conn.Loopback {
		t.Error("loopback not detected")
	}
	if got := rt.Accounts(); len(got) != 1 || got[0] != "main" || rt.Gate("main") != g.Gate {
		t.Errorf("accounts %v", got)
	}
	// The configured limits (with defaults) are what the account is checked against.
	if spec := fd.asked["main"]; spec.CapUSD != "1.00" || spec.MaxConcurrentPaid != 2 || spec.MaxAttempts != budget.DefaultMaxAttempts ||
		spec.MaxLogicalAttempts != budget.DefaultMaxLogicalAttempts {
		t.Errorf("account spec checked: %+v", spec)
	}
	vec, err := (&QueryEmbedder{B: rt.Embedding}).EmbedQuery(ctx, "test-embed-v1", "red square")
	if err != nil || len(vec) != 1536 {
		t.Fatalf("embed query through the opened binding: %d %v", len(vec), err)
	}
	if c := words.Snapshot(); c.Embeddings != 1 || c.Rejected != 0 || eyesN.Load() != 0 {
		t.Fatalf("requests: words %+v, eyes %d", c, eyesN.Load())
	}

	// The capability whose key is missing fails, naming the setting only.
	before := wordsN.Load()
	for name, caps := range map[string][]string{"vision": {providers.ProfileVision}, "all": nil} {
		_, err := Open(ctx, pc, newFakeDeps("1.00").deps(), caps...)
		if err == nil {
			t.Fatalf("%s: opened without the key of connection eyes", name)
		}
		msg := err.Error()
		if !strings.Contains(msg, "connections.eyes.api_key_file") {
			t.Errorf("%s: error does not name the setting: %v", name, err)
		}
		for _, leak := range []string{testKey, pc.SecretsDir, "eyes_key", "words_key"} {
			if strings.Contains(msg, leak) {
				t.Errorf("%s: error leaks %q: %v", name, leak, err)
			}
		}
	}
	// A key file with unusable content: the content never reaches the error.
	writeKey(t, pc, "eyes_key", "first-line-not-a-secret\nsecond-line-not-a-secret\n")
	_, err = Open(ctx, pc, newFakeDeps("1.00").deps(), providers.ProfileVision)
	if err == nil || !strings.Contains(err.Error(), "connections.eyes.api_key_file") ||
		strings.Contains(err.Error(), "not-a-secret") || strings.Contains(err.Error(), pc.SecretsDir) {
		t.Errorf("unusable key file: %v", err)
	}
	if eyesN.Load() != 0 || wordsN.Load() != before {
		t.Errorf("failed opens sent requests: eyes %d, words %d", eyesN.Load(), wordsN.Load()-before)
	}

	// With its key, vision opens on its own connection and reads nothing else.
	writeKey(t, pc, "eyes_key", testKey+"\n")
	writeKey(t, pc, "words_key", "") // unusable, and not needed
	rt, err = Open(ctx, pc, newFakeDeps("1.00").deps(), providers.ProfileVision)
	if err != nil {
		t.Fatalf("open vision: %v", err)
	}
	if rt.Vision == nil || rt.Embedding != nil || rt.Rerank != nil || rt.Vision.Conn.Guard().Connection != "eyes" {
		t.Fatalf("bound %+v", rt.Bindings())
	}
}

func TestOpenGatesFollowBudgetAccounts(t *testing.T) {
	ctx := context.Background()
	open := func(account, billing string) (*Runtime, *fakeDeps) {
		t.Helper()
		pc := writeV2(t, v2Options{wordsAccount: account, wordsBilling: billing})
		writeKey(t, pc, "eyes_key", testKey+"\n")
		writeKey(t, pc, "words_key", testKey+"\n")
		fd := newFakeDeps("1.00")
		rt, err := Open(ctx, pc, fd.deps())
		if err != nil {
			t.Fatal(err)
		}
		return rt, fd
	}

	// Two connections on one account: one gate, one ledger.
	rt, fd := open("main", "estimated")
	if rt.Vision.Conn == rt.Rerank.Conn {
		t.Fatal("connections not distinct")
	}
	if rt.Vision.Conn.Gate != rt.Rerank.Conn.Gate || rt.Embedding.Conn.Gate != rt.Rerank.Conn.Gate {
		t.Error("connections sharing a budget account must share one gate")
	}
	if got := rt.Accounts(); len(got) != 1 || got[0] != "main" || len(fd.ledgers) != 1 {
		t.Errorf("accounts %v, ledgers %d", got, len(fd.ledgers))
	}
	if rt.Vision.Conn.Gate.Ledger() != budget.Ledger(fd.ledgers["main"]) {
		t.Error("gate does not use the ledger of its account")
	}
	// Each guard carries its own connection name and billing mode.
	vg, rg := rt.Vision.Conn.Guard(), rt.Rerank.Conn.Guard()
	if vg.Connection != "eyes" || vg.Billing != budget.BillingReported || rg.Connection != "words" || rg.Billing != budget.BillingEstimated {
		t.Errorf("guards %q/%q %q/%q", vg.Connection, vg.Billing, rg.Connection, rg.Billing)
	}
	if err := vg.Validate(); err != nil {
		t.Error(err)
	}
	if rt.Vision.Profile.Connection != "eyes" || rt.Embedding.Profile.Connection != "words" || rt.Rerank.Profile.Connection != "words" {
		t.Error("profiles do not carry their connection")
	}

	// Two accounts: two gates, each on its own ledger.
	rt, fd = open("side", "free")
	if rt.Vision.Conn.Gate == rt.Rerank.Conn.Gate {
		t.Error("different budget accounts must not share a gate")
	}
	if got := rt.Accounts(); len(got) != 2 || got[0] != "main" || got[1] != "side" {
		t.Errorf("accounts %v", got)
	}
	if rt.Gate("main") != rt.Vision.Conn.Gate || rt.Gate("side") != rt.Rerank.Conn.Gate || rt.Gate("other") != nil {
		t.Error("Gate(account) does not return the account's gate")
	}
	if rt.Gate("side").Ledger() != budget.Ledger(fd.ledgers["side"]) || rt.Gate("main").Ledger() != budget.Ledger(fd.ledgers["main"]) {
		t.Error("gates do not use the ledgers of their accounts")
	}
	if fd.asked["side"].CapUSD != "2.00" || fd.asked["main"].CapUSD != "1.00" {
		t.Errorf("account specs checked: %+v", fd.asked)
	}
	if g := rt.Rerank.Conn.Guard(); g.Billing != budget.BillingFree {
		t.Errorf("billing %q", g.Billing)
	}
}

func TestOpenFailsWhenTheBudgetAuthorityIsNotUsable(t *testing.T) {
	m := &providermock.Server{Key: testKey}
	srv, n := counted(t, m)
	pc := writeV2(t, v2Options{eyesURL: srv.URL, wordsURL: srv.URL})
	writeKey(t, pc, "eyes_key", testKey+"\n")
	writeKey(t, pc, "words_key", testKey+"\n")
	for name, tc := range map[string]struct {
		prepare func(*fakeDeps)
		want    []string
	}{
		"account not provisioned": {func(f *fakeDeps) { f.matchErr = jobs.ErrNotFound },
			[]string{`budget account "main"`, "not provisioned", "migrate"}},
		"account limits differ": {func(f *fakeDeps) { f.matches = false },
			[]string{`budget account "main"`, "other limits", "migrate"}},
		"account check fails": {func(f *fakeDeps) { f.matchErr = errors.New("connection refused") },
			[]string{`budget account "main"`, "connection refused"}},
		"ledger status fails": {func(f *fakeDeps) { f.ledger("main").statusErr = budget.ErrLedger },
			[]string{`budget ledger of account "main"`, "unavailable"}},
	} {
		t.Run(name, func(t *testing.T) {
			fd := newFakeDeps("1.00")
			tc.prepare(fd)
			rt, err := Open(context.Background(), pc, fd.deps())
			if err == nil || rt != nil {
				t.Fatal("opened without a usable budget authority")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not contain %q", err, w)
				}
			}
			if strings.Contains(err.Error(), testKey) {
				t.Errorf("error leaks the key: %v", err)
			}
			if name == "ledger status fails" && !errors.Is(err, budget.ErrLedger) {
				t.Errorf("ledger error not wrapped: %v", err)
			}
			if res, _, _ := fd.ledger("main").snapshot(); len(res) != 0 {
				t.Errorf("%d reservations made", len(res))
			}
		})
	}
	if n.Load() != 0 {
		t.Fatalf("%d provider requests sent by failed opens", n.Load())
	}
}

// openWords opens embedding and rerank on a provider that reports no cost.
func openWords(t *testing.T, billing, capUSD string) (*Runtime, *fakeDeps, func() int64) {
	t.Helper()
	srv, n := counted(t, noCostProvider())
	pc := writeV2(t, v2Options{wordsURL: srv.URL, wordsBilling: billing})
	writeKey(t, pc, "words_key", testKey+"\n")
	fd := newFakeDeps(capUSD)
	rt, err := Open(context.Background(), pc, fd.deps(), providers.ProfileEmbedding, providers.ProfileRerank)
	if err != nil {
		t.Fatal(err)
	}
	return rt, fd, n.Load
}

func rerankOnce(rt *Runtime) (rerank.Response, error) {
	return (&TextReranker{B: rt.Rerank}).Rerank(context.Background(), rerank.Request{ProfileID: rt.Rerank.Profile.ID, Query: "red",
		TopN: 1, Documents: []rerank.Document{{Text: "a red square"}}})
}

func TestExhaustedBudgetSendsNothing(t *testing.T) {
	// Nothing is left of the cap: every paid estimate exceeds it.
	rt, fd, sent := openWords(t, "reported", "0")
	_, err := rerankOnce(rt)
	var re *rerank.Error
	if !errors.As(err, &re) || re.Class != jobs.ClassBlockedAuthPaymentConfig || re.Code != "budget_refused" {
		t.Fatalf("rerank with an exhausted budget: %v", err)
	}
	pe, ok := provider.AsError(err)
	if !ok || pe.Class != jobs.ClassBlockedAuthPaymentConfig || pe.Outcome != provider.OutcomeNotSent {
		t.Fatalf("not a classified admission error: %v", err)
	}
	_, err = (&QueryEmbedder{B: rt.Embedding}).EmbedQuery(context.Background(), rt.Embedding.Profile.ID, "red square")
	pe, ok = provider.AsError(err)
	if !ok || pe.Class != jobs.ClassBlockedAuthPaymentConfig || pe.Code != "budget_refused" {
		t.Fatalf("query embedding with an exhausted budget: %v", err)
	}
	var refused *budget.RefusedError
	if !errors.As(err, &refused) || refused.Concurrency {
		t.Fatalf("refusal not preserved: %v", err)
	}
	if sent() != 0 {
		t.Fatalf("%d provider requests sent with an exhausted budget", sent())
	}
	res, settles, held := fd.ledger("main").snapshot()
	if len(res) != 0 || len(settles) != 0 || held != 0 || len(fd.rec.begun) != 0 {
		t.Fatalf("ledger touched: %d reservations, %d settlements, %d records", len(res), len(settles), len(fd.rec.begun))
	}
}

func TestBillingDecidesTheSettlement(t *testing.T) {
	for _, tc := range []struct {
		billing    string
		capUSD     string
		free       bool
		status     budget.SettleStatus
		actual     string // "" = the reserved amount
		costStatus string
		held       int
	}{
		// Free: nothing is reserved, so even a zero cap admits the call.
		{billing: "free", capUSD: "0", free: true, status: budget.SettleOK, actual: "0", costStatus: budget.CostNone},
		// Estimated: the provider reports no cost, the reserved estimate is charged.
		{billing: "estimated", capUSD: "1.00", status: budget.SettleOK, costStatus: budget.CostEstimated},
		// Reported without a reported cost: the reservation is kept as unknown.
		{billing: "reported", capUSD: "1.00", status: budget.SettleUnknown, actual: "0", costStatus: budget.CostUnknown, held: 1},
	} {
		t.Run(tc.billing, func(t *testing.T) {
			rt, fd, sent := openWords(t, tc.billing, tc.capUSD)
			res, err := rerankOnce(rt)
			if err != nil || len(res.Results) != 1 {
				t.Fatalf("rerank: %+v %v", res, err)
			}
			if sent() != 1 {
				t.Fatalf("provider requests %d", sent())
			}
			reserves, settles, held := fd.ledger("main").snapshot()
			if len(reserves) != 1 || len(settles) != 1 {
				t.Fatalf("%d reservations, %d settlements", len(reserves), len(settles))
			}
			r, s := reserves[0], settles[0]
			if r.Free != tc.free || r.EstUSD != "0.001" || r.Model != "test/reranker" || r.Capability != string(jobs.CapabilityRerank) ||
				r.Phase != budget.PhaseCampaign || r.PriceSnapshot != "test-snapshot" {
				t.Errorf("reservation %+v", r)
			}
			want := tc.actual
			if want == "" {
				want = "0.001000000" // what the fake ledger reserved for the estimate
			}
			if s.Status != tc.status || s.ActualUSD != want || held != tc.held {
				t.Errorf("settlement %+v, held %d; want %s %s, held %d", s, held, tc.status, want, tc.held)
			}
			rec, result := fd.rec.last(t)
			if rec.Connection != "words" || rec.ProfileID != "test-rerank-v1" || rec.Free != tc.free || rec.RequestClass != "rerank.text" {
				t.Errorf("record %+v", rec)
			}
			if result.State != budget.StateSucceeded || result.CostStatus != tc.costStatus || result.Settlement != string(tc.status) {
				t.Errorf("result %+v", result)
			}
			if tc.costStatus == budget.CostEstimated && result.CostUSD != want {
				t.Errorf("estimated cost %q, want %q", result.CostUSD, want)
			}
			if tc.costStatus != budget.CostEstimated && result.CostUSD != "" {
				t.Errorf("cost %q recorded without a reported or estimated cost", result.CostUSD)
			}
		})
	}
}

func TestSearchPortsRefuseOtherProfilesAndImages(t *testing.T) {
	m := &providermock.Server{Key: testKey}
	srv, n := counted(t, m)
	pc := writeV2(t, v2Options{wordsURL: srv.URL})
	writeKey(t, pc, "words_key", testKey+"\n")
	fd := newFakeDeps("1.00")
	ctx := context.Background()
	rt, err := Open(ctx, pc, fd.deps(), providers.ProfileEmbedding, providers.ProfileRerank)
	if err != nil {
		t.Fatal(err)
	}
	q := &QueryEmbedder{B: rt.Embedding}
	for _, id := range []string{"", "test-rerank-v1", jobs.P2EmbeddingProfileID} {
		if _, err := q.EmbedQuery(ctx, id, "x"); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("embedder served profile %q: %v", id, err)
		}
	}
	if _, err := (&QueryEmbedder{}).EmbedQuery(ctx, "test-embed-v1", "x"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Errorf("unbound embedder: %v", err)
	}
	rr := &TextReranker{B: rt.Rerank, MaxDocuments: 7}
	var re *rerank.Error
	for _, id := range []string{"", "test-embed-v1", RerankProfileID} {
		if _, err := rr.Capabilities(ctx, id); !errors.As(err, &re) || re.Code != "profile_unsupported" {
			t.Errorf("reranker capabilities for profile %q: %v", id, err)
		}
		_, err := rr.Rerank(ctx, rerank.Request{ProfileID: id, Query: "red", Documents: []rerank.Document{{Text: "x"}}})
		if !errors.As(err, &re) || re.Code != "profile_unsupported" || re.Class != jobs.ClassBlockedAuthPaymentConfig {
			t.Errorf("reranker served profile %q: %v", id, err)
		}
	}
	if _, err := (&TextReranker{}).Capabilities(ctx, "test-rerank-v1"); err == nil {
		t.Error("unbound reranker claims to serve")
	}
	caps, err := rr.Capabilities(ctx, "test-rerank-v1")
	if err != nil || !caps.TextToText || caps.TextToImage || caps.TextToMixed || caps.ImageToImage || caps.MaxDocuments != 7 {
		t.Errorf("capabilities %+v %v", caps, err)
	}
	// Image documents (by reference or by artifact) are refused before
	// anything is reserved or sent, even next to text documents.
	ref := content.RevisionRef{AssetID: "a", Revision: 1, Generation: 1}
	for name, doc := range map[string]rerank.Document{
		"image reference": {Text: "x", Image: &ref},
		"artifact":        {Text: "x", ArtifactID: "artifact-1"},
	} {
		_, err := rr.Rerank(ctx, rerank.Request{ProfileID: "test-rerank-v1", Query: "red", TopN: 2,
			Documents: []rerank.Document{{Text: "plain text"}, doc}})
		if !errors.As(err, &re) || re.Code != "image_documents_refused" || re.Class != jobs.ClassUnsupportedCapability {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n.Load() != 0 {
		t.Fatalf("%d provider requests sent by refused calls", n.Load())
	}
	if res, _, _ := fd.ledger("main").snapshot(); len(res) != 0 {
		t.Fatalf("%d reservations made by refused calls", len(res))
	}
}

func TestPlanAvailability(t *testing.T) {
	no, yes := false, true
	aiPlans := []string{jobs.P2SemanticV2PlanVersion, jobs.P2SemanticV3PlanVersion, jobs.P2SemanticV3RefreshPlanVersion,
		jobs.P2RepresentationPlanVersion, jobs.P2RepresentationRefreshPlanVersion,
		jobs.P2FineGrainedPlanVersion, jobs.P2FineGrainedRefreshPlanVersion}
	localPlans := []string{jobs.P0PlanVersion, jobs.P1StoragePlanVersion, jobs.P1StorageMetadataPlanVersion, "p2-semantic-v1"}

	full := templateCatalog(t, "providers.example.yaml")
	for name, pc := range map[string]config.ProvidersConfig{
		"no provider file":       {},
		"disabled with a file":   {Enabled: &no, ConfigFile: "providers.yaml"},
		"disabled, full catalog": {Enabled: &no, ConfigFile: "providers.yaml"},
	} {
		avail := PlanAvailability(pc, full, "")
		for _, v := range aiPlans {
			if ok, reason := avail(v); ok || reason != "AI is disabled on this server" {
				t.Errorf("%s: %s available=%v reason %q", name, v, ok, reason)
			}
		}
		for _, v := range localPlans {
			if ok, reason := avail(v); !ok || reason != "" {
				t.Errorf("%s: %s available=%v reason %q", name, v, ok, reason)
			}
		}
	}

	on := config.ProvidersConfig{Enabled: &yes, ConfigFile: "providers.yaml"}
	avail := PlanAvailability(on, full, "")
	for _, v := range append(aiPlans, localPlans...) {
		if ok, reason := avail(v); !ok || reason != "" {
			t.Errorf("full catalog: %s available=%v reason %q", v, ok, reason)
		}
	}

	// Only vision and embedding are configured.
	reg, err := LoadRegistry(writeV2(t, v2Options{profiles: []string{"vision", "embedding"}}))
	if err != nil {
		t.Fatal(err)
	}
	partial, err := Catalog(reg)
	if err != nil {
		t.Fatal(err)
	}
	if b := partial.Bindings(); b.Vision != "test-vision-v1" || b.Embedding != "test-embed-v1" || b.Detect != "" || b.Compare != "" {
		t.Fatalf("bindings %+v", b)
	}
	avail = PlanAvailability(on, partial, "")
	if ok, reason := avail(jobs.P2SemanticV2PlanVersion); !ok || reason != "" {
		t.Errorf("vision+embedding: p2-semantic-v2 available=%v reason %q", ok, reason)
	}
	for _, v := range []string{jobs.P2SemanticV3PlanVersion, jobs.P2SemanticV3RefreshPlanVersion} {
		ok, reason := avail(v)
		if ok || !strings.Contains(reason, "regions") || !strings.Contains(reason, "compare") ||
			strings.Contains(reason, "vision") || strings.Contains(reason, "embedding") {
			t.Errorf("vision+embedding: %s available=%v reason %q", v, ok, reason)
		}
	}
	for _, v := range localPlans {
		if ok, _ := avail(v); !ok {
			t.Errorf("vision+embedding: %s unavailable", v)
		}
	}
	// The plans the availability allows can be built with the bindings.
	if _, err := jobs.PlanWithBindings(jobs.P2SemanticV2PlanVersion, partial.Bindings()); err != nil {
		t.Error(err)
	}
	if _, err := jobs.PlanWithBindings(jobs.P2SemanticV3PlanVersion, partial.Bindings()); err == nil {
		t.Error("p2-semantic-v3 built without regions and compare")
	}

	// Enabled, but the provider file could not be used.
	avail = PlanAvailability(on, nil, "profiles.vision.model: is required")
	for _, v := range aiPlans {
		if ok, reason := avail(v); ok || !strings.Contains(reason, "profiles.vision.model: is required") {
			t.Errorf("no catalog: %s available=%v reason %q", v, ok, reason)
		}
	}
	for _, v := range localPlans {
		if ok, _ := avail(v); !ok {
			t.Errorf("no catalog: %s unavailable", v)
		}
	}
}
