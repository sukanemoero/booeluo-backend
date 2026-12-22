package postgres

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationAIRegistryCandidatePreview(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	s := NewAIRegistryIdentityStore(pool)
	releases := NewAIRegistryReleaseStore(pool)
	if _, err := pool.Exec(ctx, "INSERT INTO budget_accounts (id,cap_usd,smoke_cap_usd,max_attempts) VALUES ('registry-preview',0,0,1)"); err != nil {
		t.Fatal(err)
	}
	c, err := s.RegisterConnection(ctx, "example", 0, AIConnectionIdentity{Dialect: "openai_compatible", Target: "custom", BudgetAccount: "registry-preview"})
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.RegisterModel(ctx, "model", 0, AIModelIdentity{Connection: c, Name: "vision", Revision: "unpinned"})
	if err != nil {
		t.Fatal(err)
	}
	p := jobs.Profile{ID: "vision-preview-v1", Capability: jobs.CapabilityVision, Provider: "custom",
		Model: "vision", ModelRevision: "unpinned", Connection: "example",
		PreprocessingFingerprint: "raw-v1", ContractVersion: "vision-v1"}
	if _, err := NewProfileStore(pool).Register(ctx, p); err != nil {
		t.Fatal(err)
	}
	pr, err := s.RegisterProfile(ctx, "vision", 0, AIProfileIdentity{Model: m, Binding: "vision", Execution: p})
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.RegisterStrategy(ctx, "fixed", 0, AIStrategyIdentity{Binding: "vision", Primary: pr})
	if err != nil {
		t.Fatal(err)
	}
	rev, err := releases.CreateCandidate(ctx, CandidateRelease{
		Actor: "admin",
		Profiles: []ReleaseProfile{{Profile: pr, Binding: "vision", Priority: 5}},
		Strategies: []ReleaseStrategy{{Strategy: st, Binding: "vision", Primary: pr}},
		Bindings: []ReleaseBinding{{Binding: "vision", Default: airegistry.Selection{Strategy: &st}, AutoFirst: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := releases.LoadCandidateView(ctx, rev, "vision")
	if err != nil || !v.Complete || v.Revision != rev || len(v.Profiles) != 1 || len(v.Strategies) != 1 {
		t.Fatalf("preview view: %+v %v", v, err)
	}
	req := airegistry.Requirement{Binding: "vision", Contract: "vision-v1"}
	if _, err := airegistry.Resolve(req, airegistry.Selection{}, v); !errors.Is(err, airegistry.ErrNotAllowed) {
		t.Fatalf("unapproved view resolved: %v", err)
	}
	// Synthetic, trusted policy input for testing the pure resolver only.
	v.Profiles[0].PolicyAllowed = true
	got, err := airegistry.Resolve(req, airegistry.Selection{}, v)
	if err != nil || got.Profile != pr || got.Strategy != st || got.ExecutionID != p.ID || got.Source != "strategy" {
		t.Fatalf("resolution: %+v %v", got, err)
	}
	empty, err := releases.LoadCandidateView(ctx, rev, "embedding")
	if err != nil || !empty.Complete || len(empty.Profiles) != 0 || empty.AutoFirst {
		t.Fatalf("empty binding: %+v %v", empty, err)
	}
	if _, err := releases.LoadCandidateView(ctx, rev, "unknown"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("unknown binding: %v", err)
	}
	if _, err := releases.LoadCandidateView(ctx, rev+10000, "vision"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("missing release: %v", err)
	}
}
