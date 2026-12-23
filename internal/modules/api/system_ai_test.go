package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

const aiPath = "/v1/system/ai"

// fakeAI is an AIStatusSource with a fixed answer.
type fakeAI struct {
	st    views.AIStatus
	err   error
	calls int
}

func (f *fakeAI) AIStatus(context.Context) (views.AIStatus, error) {
	f.calls++
	return f.st, f.err
}

// aiDisabled wires the plan availability exactly like cmd/api does when AI
// is disabled (no provider file).
func aiDisabled(o *Options) {
	o.PlanAvailable = aiwire.PlanAvailability(config.ProvidersConfig{}, nil, "")
}

func getAI(t *testing.T, h *harness, token string) (views.AIStatus, string) {
	t.Helper()
	rec := h.do("GET", aiPath, token, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", aiPath, rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content type %q", ct)
	}
	var st views.AIStatus
	decode(t, rec, &st)
	return st, rec.Body.String()
}

func planByVersion(t *testing.T, st views.AIStatus, v string) views.AIPlan {
	t.Helper()
	for _, p := range st.Plans {
		if p.Version == v {
			return p
		}
	}
	t.Fatalf("plan %s not listed in %+v", v, st.Plans)
	return views.AIPlan{}
}

// Any authenticated principal may read the AI status; nobody else.
func TestSystemAIAuthentication(t *testing.T) {
	src := &fakeAI{st: views.AIStatus{Enabled: true}}
	h := newHarness(t, func(o *Options) { o.AI = src })
	for name, tc := range map[string]struct {
		token string
		want  int
	}{
		"no token":      {"", http.StatusUnauthorized},
		"unknown token": {"unknown-token-0123456789abcdefghijklmnopqrstuv", http.StatusUnauthorized},
		"client":        {clientToken, http.StatusOK},
		"other client":  {client2Token, http.StatusOK},
		"admin":         {adminToken, http.StatusOK},
	} {
		if rec := h.do("GET", aiPath, tc.token, "", nil); rec.Code != tc.want {
			t.Errorf("%s: %d, want %d (%s)", name, rec.Code, tc.want, rec.Body)
		}
	}
	if src.calls != 3 {
		t.Errorf("status source asked %d times, want 3 (never for an unauthenticated request)", src.calls)
	}
	if rec := h.do("POST", aiPath, adminToken, "{}", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST = %d", rec.Code)
	}
}

// AI disabled is a normal state: every capability blocked with
// ai_disabled, no budget, the AI plans unavailable with the reason of the
// upload endpoint, and a storage plan as the default.
func TestSystemAIDisabled(t *testing.T) {
	h, _, _ := metadataHarness(t, aiDisabled)
	st, raw := getAI(t, h, clientToken)
	if st.Enabled {
		t.Fatal("enabled without an AI source")
	}
	if !st.GeneratedAt.Equal(h.clock.Now()) {
		t.Errorf("generated_at %v, want %v", st.GeneratedAt, h.clock.Now())
	}
	if len(st.Capabilities) != len(views.AICapabilityNames) {
		t.Fatalf("capabilities %+v", st.Capabilities)
	}
	for i, c := range st.Capabilities {
		if c.Capability != views.AICapabilityNames[i] || c.BlockedCode != views.AIBlockedDisabled || c.BlockedReason == "" ||
			c.Configured || c.Ready || c.ProfileID != "" || c.Model != "" || c.Connection != "" {
			t.Errorf("capability %+v", c)
		}
	}
	if st.Budget == nil || len(st.Budget) != 0 || !strings.Contains(raw, `"budget":[]`) {
		t.Errorf("budget must be an empty array: %s", raw)
	}
	if st.Search != (views.AISearch{}) {
		t.Errorf("search %+v", st.Search)
	}
	// The plans are the upload plans, in order.
	versions := jobs.UploadPlanVersions()
	if len(st.Plans) != len(versions) {
		t.Fatalf("plans %+v", st.Plans)
	}
	for i, p := range st.Plans {
		if p.Version != versions[i] {
			t.Fatalf("plan %d = %s, want %s", i, p.Version, versions[i])
		}
	}
	for _, v := range []string{jobs.P2SemanticV2PlanVersion, jobs.P2SemanticV3PlanVersion} {
		p := planByVersion(t, st, v)
		if !p.AI || p.Available || !strings.Contains(p.Reason, "AI is disabled on this server") {
			t.Errorf("AI plan %+v", p)
		}
		// The reason is the message of the upload endpoint's refusal.
		rec := h.uploadTo("/v1/uploads?plan="+v, clientToken, "k-"+v, "image/png", pngBytes(t, 2, 2))
		if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" || !strings.Contains(rec.Body.String(), p.Reason) {
			t.Errorf("upload under %s = %d %s; listed reason %q", v, rec.Code, rec.Body, p.Reason)
		}
	}
	for _, v := range []string{jobs.P0PlanVersion, jobs.P1StoragePlanVersion, jobs.P1StorageMetadataPlanVersion, jobs.P2SemanticPlanVersion} {
		if p := planByVersion(t, st, v); !p.Available || p.Reason != "" {
			t.Errorf("plan without provider profiles %+v", p)
		}
	}
	for _, v := range []string{jobs.P0PlanVersion, jobs.P1StoragePlanVersion, jobs.P1StorageMetadataPlanVersion} {
		if planByVersion(t, st, v).AI {
			t.Errorf("%s is reported as an AI plan", v)
		}
	}
	// The configured default (p0) does not store permanently, so the
	// richest available storage plan is preselected.
	if st.DefaultPlan != jobs.P1StorageMetadataPlanVersion {
		t.Errorf("default_plan %q, want %s", st.DefaultPlan, jobs.P1StorageMetadataPlanVersion)
	}
}

func TestSystemAIDefaultPlan(t *testing.T) {
	// A configured storing default that is available is kept.
	h, _, _ := metadataHarness(t, func(o *Options) {
		aiDisabled(o)
		o.Uploads.DefaultPlan = jobs.P1StoragePlanVersion
	})
	if st, _ := getAI(t, h, clientToken); st.DefaultPlan != jobs.P1StoragePlanVersion {
		t.Errorf("configured storing default: %q", st.DefaultPlan)
	}
	// A configured AI default that cannot run falls back to storage.
	h, _, _ = metadataHarness(t, func(o *Options) {
		aiDisabled(o)
		o.Uploads.DefaultPlan = jobs.P2SemanticV3PlanVersion
	})
	if st, _ := getAI(t, h, clientToken); st.DefaultPlan != jobs.P1StorageMetadataPlanVersion {
		t.Errorf("unavailable AI default: %q", st.DefaultPlan)
	}
	// Every plan available: the full analysis.
	h, _, _ = metadataHarness(t, nil)
	st, _ := getAI(t, h, clientToken)
	if st.DefaultPlan != jobs.P2SemanticV3PlanVersion {
		t.Errorf("everything available: %q", st.DefaultPlan)
	}
	for _, p := range st.Plans {
		if p.Version == jobs.P2RepresentationPlanVersion || p.Version == jobs.P2FineGrainedPlanVersion || p.Version == jobs.P2IndependentRatingPlanVersion {
			if p.Available || p.Reason == "" {
				t.Errorf("opt-in analysis plan %+v", p)
			}
			continue
		}
		if !p.Available || p.Reason != "" {
			t.Errorf("plan %+v", p)
		}
	}
	// Only vision and embedding are bound: v3 is refused by admission
	// (naming the missing capabilities), v2 is the richest plan.
	h, _, _ = metadataHarness(t, func(o *Options) {
		o.SemanticBindings = jobs.SemanticBindings{Vision: "local-vision-v1", Embedding: "local-embed-768-v1"}
	})
	st, _ = getAI(t, h, clientToken)
	if p := planByVersion(t, st, jobs.P2SemanticV3PlanVersion); p.Available || !strings.Contains(p.Reason, "regions") ||
		!strings.Contains(p.Reason, "compare") {
		t.Errorf("v3 with partial bindings %+v", p)
	}
	if st.DefaultPlan != jobs.P2SemanticV2PlanVersion || !planByVersion(t, st, jobs.P2SemanticV2PlanVersion).Available {
		t.Errorf("partial bindings: default %q", st.DefaultPlan)
	}
	// No storage wired at all (uploads disabled): no storing plan can run,
	// so the configured default is reported.
	bare := newHarness(t, aiDisabled)
	st, _ = getAI(t, bare, clientToken)
	if st.DefaultPlan != jobs.P0PlanVersion {
		t.Errorf("no storage: default %q", st.DefaultPlan)
	}
	for _, v := range jobs.StoragePlanVersions() {
		if p := planByVersion(t, st, v); p.Available || p.Reason == "" {
			t.Errorf("no storage: plan %+v", p)
		}
	}
}

// V6 is an opt-in extension of v5, not an implicit default binding.
func TestSystemAIIndependentRatingPlan(t *testing.T) {
	b := jobs.DefaultSemanticBindings()
	b.Semantic, b.Affective = "semantic-v1", "affective-v1"
	b.Subject, b.RegionEmbedding, b.Enriched = "subject-v1", "region-v1", "enriched-v1"
	for _, tc := range []struct {
		name, ratingProfile string
		wantAvailable       bool
	}{
		{name: "missing-rating-profile"},
		{name: "bound-rating-profile", ratingProfile: "rating-v1", wantAvailable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bindings := b
			bindings.ContentRating = tc.ratingProfile
			h, _, _ := metadataHarness(t, func(o *Options) {
				o.SemanticBindings = bindings
			})
			st, _ := getAI(t, h, clientToken)
			if p := planByVersion(t, st, jobs.P2FineGrainedPlanVersion); !p.Available || p.Reason != "" {
				t.Fatalf("v5 must remain available: %+v", p)
			}
			p := planByVersion(t, st, jobs.P2IndependentRatingPlanVersion)
			if !p.AI || p.Available != tc.wantAvailable {
				t.Fatalf("v6 availability: %+v", p)
			}
			if tc.wantAvailable && p.Reason != "" || !tc.wantAvailable && !strings.Contains(p.Reason, "content_rating") {
				t.Errorf("v6 availability reason: %+v", p)
			}
		})
	}
}

// realisticAIStatus is what aiwire.Status reports for a two-connection
// installation with one exhausted budget account.
func realisticAIStatus() views.AIStatus {
	return views.AIStatus{
		Enabled: true,
		Capabilities: []views.AICapability{
			{Capability: "vision", Configured: true, Ready: true, ProfileID: "or-qwen4-vision-v1", Model: "qwen/qwen4-35b-a3b", Connection: "openrouter"},
			{Capability: "embedding", Configured: true, Ready: true, ProfileID: "or-gemini-embed2-1536-v1", Model: "google/gemini-embedding-2", Connection: "openrouter"},
			{Capability: "rerank", Configured: true, ProfileID: "custom-rerank-text-v1", Model: "example/text-reranker", Connection: "reranker",
				BlockedCode: views.AIBlockedBudgetExhausted, BlockedReason: "the spending cap of the budget account is reached"},
			{Capability: "regions", Configured: true, ProfileID: "or-qwen4-detect-v1", Model: "qwen/qwen4-35b-a3b", Connection: "openrouter",
				BlockedCode: views.AIBlockedProviderConfig, BlockedReason: "the profile is not registered yet (run migrate)"},
			{Capability: "compare", BlockedCode: views.AIBlockedNotConfigured, BlockedReason: "no profile is configured for this capability in the provider file"},
		},
		// What the source says about plans is not authoritative.
		Plans:       []views.AIPlan{{Version: "p9-bogus", AI: true, Available: true}},
		DefaultPlan: "p9-bogus",
		Search: views.AISearch{TextQuery: true, SpaceID: "p2-visual-gemini2-1536-v1", QueryProfileID: "or-gemini-embed2-1536-v1",
			RerankProfileID: "custom-rerank-text-v1"},
		Budget: []views.AIBudget{
			{Account: "default", Available: true, CapUSD: "5.000000000", SettledUSD: "0.120000000", ReservedUSD: "0.000000000",
				UnresolvedUSD: "0.000000000", RemainingUSD: "4.880000000", Attempts: 12, MaxAttempts: 5000},
			{Account: "side", CapUSD: "1.000000000", SettledUSD: "0.900000000", ReservedUSD: "0.000000000", UnresolvedUSD: "0.100000000",
				RemainingUSD: "0.000000000", Attempts: 40, MaxAttempts: 10000, OpenReservations: 0, UnknownReservations: 1,
				BlockedReason: "the spending cap of the budget account is reached"},
		},
	}
}

func TestSystemAIPassesTheSourceThroughAndAddsPlans(t *testing.T) {
	src := &fakeAI{st: realisticAIStatus()}
	h, _, _ := metadataHarness(t, func(o *Options) {
		o.AI = src
		// vision and embedding configured, compare missing.
		o.SemanticBindings = jobs.SemanticBindings{Vision: "or-qwen4-vision-v1", Embedding: "or-gemini-embed2-1536-v1", Detect: "or-qwen4-detect-v1"}
		yes := true
		o.PlanAvailable = aiwire.PlanAvailability(config.ProvidersConfig{Enabled: &yes, ConfigFile: "providers.yaml"}, nil,
			"profiles.compare.model: is required")
	})
	st, raw := getAI(t, h, clientToken)
	want := realisticAIStatus()
	if !st.Enabled || len(st.Capabilities) != 5 || len(st.Budget) != 2 {
		t.Fatalf("status %+v", st)
	}
	for i := range want.Capabilities {
		if st.Capabilities[i] != want.Capabilities[i] {
			t.Errorf("capability %d = %+v, want %+v", i, st.Capabilities[i], want.Capabilities[i])
		}
	}
	for i := range want.Budget {
		if st.Budget[i] != want.Budget[i] {
			t.Errorf("budget %d = %+v, want %+v", i, st.Budget[i], want.Budget[i])
		}
	}
	if st.Search != want.Search {
		t.Errorf("search %+v", st.Search)
	}
	if !st.GeneratedAt.Equal(h.clock.Now()) {
		t.Errorf("generated_at %v", st.GeneratedAt)
	}
	// Plans and the default plan come from the server's own admission.
	if strings.Contains(raw, "p9-bogus") {
		t.Fatalf("plans of the source were passed through: %s", raw)
	}
	if len(st.Plans) != len(jobs.UploadPlanVersions()) {
		t.Fatalf("plans %+v", st.Plans)
	}
	for _, v := range []string{jobs.P2SemanticV2PlanVersion, jobs.P2SemanticV3PlanVersion} {
		if p := planByVersion(t, st, v); p.Available || !strings.Contains(p.Reason, "profiles.compare.model: is required") {
			t.Errorf("plan %+v", p)
		}
	}
	if st.DefaultPlan != jobs.P1StorageMetadataPlanVersion {
		t.Errorf("default_plan %q", st.DefaultPlan)
	}
	// Wire shape: the documented field names, and nothing that names a
	// credential, a key file or an endpoint.
	for _, field := range []string{`"enabled":true`, `"generated_at":"2026-12-06T12:00:00Z"`, `"capabilities":[`, `"plans":[`,
		`"default_plan":"p1-storage-v2"`, `"search":{`, `"text_query":true`, `"space_id":`, `"query_profile_id":`, `"rerank_profile_id":`,
		`"budget":[`, `"blocked_code":"budget_exhausted"`, `"blocked_reason":`, `"profile_id":`, `"connection":"reranker"`,
		`"cap_usd":"5.000000000"`, `"settled_usd":`, `"reserved_usd":`, `"unresolved_usd":`, `"remaining_usd":"4.880000000"`,
		`"attempts":12`, `"max_attempts":5000`, `"open_reservations":0`, `"unknown_reservations":1`, `"available":true`, `"ai":true`} {
		if !strings.Contains(raw, field) {
			t.Errorf("response lacks %s: %s", field, raw)
		}
	}
	lower := strings.ToLower(raw)
	for _, forbidden := range []string{"api_key", "base_url", "secret", "authorization", "bearer", "http://", "https://", "password"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("response contains %q: %s", forbidden, raw)
		}
	}
}

// A source that reports nothing still yields arrays, never null.
func TestSystemAIEmptySourceAndErrors(t *testing.T) {
	src := &fakeAI{st: views.AIStatus{Enabled: true}}
	h := newHarness(t, func(o *Options) { o.AI = src })
	st, raw := getAI(t, h, adminToken)
	if !st.Enabled || !strings.Contains(raw, `"capabilities":[]`) || !strings.Contains(raw, `"budget":[]`) || strings.Contains(raw, "null") {
		t.Fatalf("empty source: %s", raw)
	}
	if len(st.Plans) == 0 || st.DefaultPlan == "" {
		t.Fatalf("plans not filled: %s", raw)
	}
	// A failing source is an error of the request; its text is not exposed.
	for name, tc := range map[string]struct {
		err  error
		want int
	}{
		"internal":  {errors.New("pq: password authentication failed for user booeluo_api"), http.StatusInternalServerError},
		"retryable": {jobs.ErrRetryable, http.StatusServiceUnavailable},
	} {
		src.err = tc.err
		rec := h.do("GET", aiPath, clientToken, "", nil)
		if rec.Code != tc.want {
			t.Errorf("%s: %d, want %d (%s)", name, rec.Code, tc.want, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "password") || strings.Contains(rec.Body.String(), `"capabilities"`) {
			t.Errorf("%s: body %s", name, rec.Body)
		}
	}
}
