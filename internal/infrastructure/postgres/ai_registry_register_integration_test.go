package postgres

import (
	"errors"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestIntegrationAIRegistryRegister(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	s := NewAIRegistryIdentityStore(pool)
	if _, err := pool.Exec(ctx, "INSERT INTO budget_accounts (id,cap_usd,smoke_cap_usd,max_attempts) VALUES ('registry-test',0,0,1)"); err != nil {
		t.Fatal(err)
	}
	connection := AIConnectionIdentity{Dialect: "openai_compatible", Target: "custom", BudgetAccount: "registry-test"}
	c1, err := s.RegisterConnection(ctx, "example", 0, connection)
	if err != nil || c1 != (airegistry.Ref{ID: "example", Revision: 1}) {
		t.Fatalf("create connection: %+v %v", c1, err)
	}
	if _, err := s.RegisterConnection(ctx, "example", 0, connection); !IsAIRegistryConflict(err) {
		t.Fatalf("duplicate create: %v", err)
	}
	model := AIModelIdentity{Connection: c1, Name: "vision", Revision: "unpinned"}
	m1, err := s.RegisterModel(ctx, "model", 0, model)
	if err != nil {
		t.Fatal(err)
	}
	p := jobs.Profile{ID: "vision-registry-v1", Capability: jobs.CapabilityVision, Provider: "custom",
		Model: "vision", ModelRevision: "unpinned", Connection: "example",
		PreprocessingFingerprint: "raw-v1", ContractVersion: "vision-v1"}
	if _, err := NewProfileStore(pool).Register(ctx, p); err != nil {
		t.Fatal(err)
	}
	invalid := p
	invalid.ContractVersion = "different-contract"
	if _, err := s.RegisterProfile(ctx, "vision", 0, AIProfileIdentity{Model: m1, Binding: "vision", Execution: invalid}); !IsAIRegistryConflict(err) {
		t.Fatalf("changed physical fingerprint: %v", err)
	}
	// Failed first revision did not strand a parent row.
	pr, err := s.RegisterProfile(ctx, "vision", 0, AIProfileIdentity{Model: m1, Binding: "vision", Execution: p})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RegisterStrategy(ctx, "wrong", 0, AIStrategyIdentity{Binding: "compare", Primary: pr}); err == nil {
		t.Fatal("strategy accepted incompatible binding")
	}
	if _, err := s.RegisterStrategy(ctx, "fixed", 0, AIStrategyIdentity{Binding: "vision", Primary: pr}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.RegisterConnection(ctx, "example", 1, connection)
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case IsAIRegistryConflict(err):
			conflicts++
		default:
			t.Fatalf("concurrent edit: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("successes=%d conflicts=%d", successes, conflicts)
	}
	if _, err := s.RegisterConnection(ctx, "missing", 1, connection); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("edit missing identity: %v", err)
	}
	got, err := s.GetExecutionIdentity(ctx, p.ID)
	if err != nil || got.Connection != c1 || got.Model != m1 || got.Profile != pr {
		t.Fatalf("historical identity changed: %+v %v", got, err)
	}
}
