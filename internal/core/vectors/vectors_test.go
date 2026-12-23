package vectors

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const art = "00000000-0000-4000-8000-0000000000a1"

func src() *content.RevisionRef {
	return &content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
}

func TestInputScopes(t *testing.T) {
	good := []Input{
		{Scope: ScopeFull, Source: src()},
		{Scope: ScopeRegion, Source: src(), ArtifactID: art},
		{Scope: ScopeText, TextDigest: [32]byte{9}, TextKind: TextQuery},
		{Scope: ScopeEnriched, Source: src(), SnapshotID: "00000000-0000-4000-8000-0000000000e1", TextDigest: [32]byte{8}, TextKind: TextSnapshot},
	}
	keys := map[[32]byte]bool{}
	for _, in := range good {
		if err := in.Validate(); err != nil {
			t.Fatalf("%s: %v", in.Scope, err)
		}
		keys[in.Key()] = true
	}
	if len(keys) != len(good) {
		t.Error("input keys collide across scopes")
	}
	bad := []Input{
		{Scope: ScopeFull},
		{Scope: ScopeRegion, Source: src()},
		{Scope: ScopeText, TextDigest: [32]byte{9}},
		{Scope: ScopeText, TextDigest: [32]byte{9}, TextKind: TextQuery, ArtifactID: art},
		{Scope: ScopeEnriched, Source: src()},
		{Scope: "mixed", Source: src()},
	}
	for _, in := range bad {
		if err := in.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%+v accepted", in)
		}
	}
}

func TestSpaceEmbeddingQuery(t *testing.T) {
	s := Space{ID: "gemini-emb2-1536", Dimension: 3, Metric: Cosine, Normalization: NormL2}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	e := Embedding{SpaceID: s.ID, ProfileID: "emb-v1", Input: Input{Scope: ScopeFull, Source: src()}, Vector: []float32{0, 1, 0}}
	if err := e.Validate(s); err != nil {
		t.Fatalf("vector with zero components rejected: %v", err)
	}
	e.Vector = []float32{0, 0, 0}
	if err := e.Validate(s); !errors.Is(err, jobs.ErrInvalidVector) {
		t.Error("zero vector accepted")
	}
	q := Query{SpaceID: s.ID, ProfileID: "emb-v1", Vector: []float32{1, 0, 0}, TopK: 5}
	if err := q.Validate(s); err != nil {
		t.Fatal(err)
	}
	q.TopK = MaxTopK + 1
	if err := q.Validate(s); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("unbounded top-k accepted")
	}
	m := Member{SpaceID: s.ID, ProfileID: "emb-v1", Role: RoleBoth, Scopes: []InputScope{ScopeFull, ScopeFull}}
	if err := m.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("duplicate scope accepted")
	}
	t2 := s
	t2.Metric = L2
	if s.Fingerprint() == t2.Fingerprint() {
		t.Error("space fingerprint ignores the metric")
	}
}
