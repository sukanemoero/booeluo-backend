package postgres

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestValidateCandidateRelease(t *testing.T) {
	profile := airegistry.Ref{ID: "vision", Revision: 1}
	strategy := airegistry.Ref{ID: "fixed", Revision: 2}
	valid := func() CandidateRelease {
		return CandidateRelease{
			Actor: "admin",
			Profiles: []ReleaseProfile{{Profile: profile, Binding: "vision"}},
			Strategies: []ReleaseStrategy{{Strategy: strategy, Binding: "vision", Primary: profile}},
			Bindings: []ReleaseBinding{{Binding: "vision", Default: airegistry.Selection{Strategy: &strategy}}},
		}
	}
	for _, tc := range []struct {
		name string
		edit func(*CandidateRelease)
		want error
	}{
		{name: "valid"},
		{name: "empty allowed", edit: func(r *CandidateRelease) { r.Profiles = nil; r.Strategies = nil; r.Bindings = nil }},
		{name: "missing primary", edit: func(r *CandidateRelease) { r.Profiles = nil }, want: jobs.ErrInvalidArgument},
		{name: "mixed revision", edit: func(r *CandidateRelease) { r.Strategies[0].Primary.Revision++ }, want: jobs.ErrInvalidArgument},
		{name: "duplicate logical profile", edit: func(r *CandidateRelease) { r.Profiles = append(r.Profiles, r.Profiles[0]) }, want: jobs.ErrConflict},
		{name: "conflicting defaults", edit: func(r *CandidateRelease) { r.Bindings[0].Default.Profile = &profile }, want: jobs.ErrInvalidArgument},
		{name: "wrong binding", edit: func(r *CandidateRelease) { r.Bindings[0].Binding = "embedding" }, want: jobs.ErrInvalidArgument},
		{name: "duplicate binding", edit: func(r *CandidateRelease) { r.Bindings = append(r.Bindings, r.Bindings[0]) }, want: jobs.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := valid()
			if tc.edit != nil {
				tc.edit(&r)
			}
			if err := validateCandidateRelease(r); !errors.Is(err, tc.want) {
				t.Fatalf("validation = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestIntegrationAIRegistryCandidateRelease(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	s := NewAIRegistryReleaseStore(pool)
	// An empty candidate is legitimate; it does not activate AI.
	first, err := s.CreateCandidate(ctx, CandidateRelease{Actor: "admin"})
	if err != nil || first <= 0 {
		t.Fatalf("empty candidate: %d, %v", first, err)
	}
	var sealed bool
	if err := pool.QueryRow(ctx, "SELECT sealed FROM ai_registry_releases WHERE revision = $1", first).Scan(&sealed); err != nil || !sealed {
		t.Fatalf("not sealed: %v, %v", sealed, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO ai_registry_release_bindings (release_revision, binding) VALUES ($1, 'vision')", first); err == nil {
		t.Fatal("sealed release accepted a new member")
	}
	if _, err := pool.Exec(ctx, "UPDATE ai_registry_releases SET sealed = false WHERE revision = $1", first); err == nil {
		t.Fatal("sealed release was reopened")
	}
	// A bad database FK must roll back the header and every member.
	bad := CandidateRelease{Actor: "admin", Profiles: []ReleaseProfile{
		{Profile: airegistry.Ref{ID: "missing", Revision: 1}, Binding: "vision"},
	}}
	if rev, err := s.CreateCandidate(ctx, bad); err == nil || rev != 0 {
		t.Fatalf("invalid release: %d, %v", rev, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ai_registry_releases").Scan(&count); err != nil || count != 1 {
		t.Fatalf("partial candidate persisted: %d, %v", count, err)
	}
	second, err := s.CreateCandidate(ctx, CandidateRelease{Actor: "admin", Bindings: []ReleaseBinding{{Binding: "vision"}}})
	if err != nil || second <= first {
		t.Fatalf("next release: %d, %v", second, err)
	}
}
