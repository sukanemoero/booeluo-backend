package aiwire

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

func TestServesQueryProfileChecksVisualAndRepresentationBindings(t *testing.T) {
	// The preflight must not use the provider adapter or the budget gate.
	// Zero-value test instances are sufficient to detect an accidental call.
	binding := func(id string) EmbeddingBinding {
		return EmbeddingBinding{Binding: Binding{Profile: jobs.Profile{ID: id}, Conn: &Conn{Gate: &budget.Gate{}}},
			Adapter: &providers.Embeddings{}}
	}
	visual := binding("visual-query")
	semantic := binding("semantic-query")
	affective := binding("affective-query")
	q := &QueryEmbedder{B: &visual, Representations: []RepresentationBinding{
		{Name: "semantic", EmbeddingBinding: semantic},
		{Name: "affective", EmbeddingBinding: affective},
	}}
	for _, id := range []string{"visual-query", "semantic-query", "affective-query"} {
		if !q.ServesQueryProfile(id) || q.queryBinding(id).Profile.ID != id {
			t.Fatalf("missing exact binding %s", id)
		}
	}
	if q.ServesQueryProfile("historical-query") {
		t.Fatal("a historical profile is not served")
	}
	q.B = nil
	q.Representations[1].Conn.Gate = nil
	if q.ServesQueryProfile("visual-query") || q.ServesQueryProfile("affective-query") || !q.ServesQueryProfile("semantic-query") {
		t.Fatal("preflight did not respect the configured runtime")
	}
	q.Representations[0].Adapter = nil
	if q.ServesQueryProfile("semantic-query") || (*QueryEmbedder)(nil).ServesQueryProfile("semantic-query") {
		t.Fatal("a missing adapter or runtime cannot serve a query")
	}
}
