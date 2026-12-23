package aiwire

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"slices"
)

// AdaptiveTargets exposes only the currently served profile/space bindings.
// No guessed IDs, cross-space aliasing, credentials or provider calls.
func (q *QueryEmbedder) AdaptiveTargets() []knowledge.AdaptiveTarget {
	if q == nil {
		return nil
	}
	out := make([]knowledge.AdaptiveTarget, 0, knowledge.MaxAdaptiveSpaces)
	add := func(role string, b *EmbeddingBinding, scope vectors.InputScope) {
		if b == nil || !q.ServesQueryProfile(b.Profile.ID) || !slices.Contains(b.Member.Scopes, vectors.ScopeText) || !slices.Contains(b.Member.Scopes, scope) {
			return
		}
		out = append(out, knowledge.AdaptiveTarget{Role: role, TextTarget: knowledge.TextTarget{Space: knowledge.SpaceRef{SpaceID: b.Space.ID, QueryProfileID: b.Profile.ID}, Scopes: []vectors.InputScope{scope}}})
	}
	add("visual", q.B, vectors.ScopeFull)
	for i := range q.Representations {
		rep := &q.Representations[i]
		scope := vectors.ScopeText
		switch rep.Name {
		case "region":
			scope = vectors.ScopeRegion
		case "enriched":
			scope = vectors.ScopeEnriched
		}
		add(rep.Name, &rep.EmbeddingBinding, scope)
	}
	return out
}
