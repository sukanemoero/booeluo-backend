package retrieval

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// QueryProfileAvailability is an optional, local-only preflight of the
// configured query port. It makes no provider request. A historical DB member
// need not be served by the currently configured runtime.
type QueryProfileAvailability interface {
	ServesQueryProfile(profileID string) bool
}

// multiTargets validates the entire request before any paid call. Use
// explicit document scopes; a region hit is a different retrieval unit and
// is not silently treated as an image-level representation in this version.
func multiTargets(req knowledge.TextSearch) ([]knowledge.TextTarget, error) {
	bad := func(reason string) ([]knowledge.TextTarget, error) {
		return nil, fmt.Errorf("%w: multi-space text search: %s", jobs.ErrInvalidArgument, reason)
	}
	if req.Space != (knowledge.SpaceRef{}) || len(req.Scopes) != 0 {
		return bad("targets cannot be combined with single-space fields")
	}
	if len(req.Targets) < 2 || len(req.Targets) > knowledge.MaxTextTargets {
		return bad("targets must contain 2..4 distinct spaces")
	}
	if err := knowledge.ValidateQueryText(req.Text); err != nil {
		return nil, err
	}
	if req.Rerank != nil && req.Rerank.WithImages {
		return bad("rerank is text-only")
	}
	targets := slices.Clone(req.Targets)
	seen := make(map[string]bool, len(targets))
	for i := range targets {
		t := &targets[i]
		if seen[t.Space.SpaceID] {
			return bad("a space may be selected only once")
		}
		seen[t.Space.SpaceID] = true
		if len(t.Scopes) == 0 || len(t.Scopes) > 3 {
			return bad("each target needs 1..3 image-level document scopes")
		}
		t.Scopes = slices.Clone(t.Scopes)
		slices.Sort(t.Scopes)
		for j, sc := range t.Scopes {
			if sc != vectors.ScopeFull && sc != vectors.ScopeText && sc != vectors.ScopeEnriched {
				return bad("target scopes must be full, text or enriched")
			}
			if j > 0 && t.Scopes[j-1] == sc {
				return bad("duplicate target scope")
			}
		}
	}
	// Stable execution order also makes floating point summation and tie
	// breaking independent of target ordering in the request.
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].Space.SpaceID < targets[j].Space.SpaceID
	})
	return targets, nil
}

// imageLevelRanking keeps the first (nearest) hit per asset revision in
// this ranking. A whole-image derivative has an artifact id, while a text
// document usually does not. Strip the artifact from the CANDIDATE key,
// not from its immutable embedding evidence, so both refer to one image.
// A duplicate document in one space must never cast a second RRF vote.
func imageLevelRanking(r ranking) ranking {
	out := ranking{use: r.use, hits: make([]vectors.Hit, 0, len(r.hits))}
	seen := make(map[candKey]bool, len(r.hits))
	for _, h := range r.hits {
		key := candKey{asset: h.AssetID, revision: h.Revision}
		if seen[key] {
			continue
		}
		seen[key] = true
		h.ArtifactID = ""
		out.hits = append(out.hits, h)
	}
	return out
}

// searchMultiText performs a bounded, all-or-nothing multi-space text
// query. Every selected space is verified before the first embedding call.
// Calls are sequential to respect the existing shared paid-call budget;
// the same exact query profile may reuse its vector within THIS request.
// A failed target is not silently dropped. An empty ranking is valid.
func (s *Service) searchMultiText(ctx context.Context, v knowledge.Viewer, req knowledge.TextSearch, k int) (knowledge.SearchResult, error) {
	targets, err := multiTargets(req)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	if err := s.precheck(ctx, req.Rerank, req.Text, false); err != nil {
		return knowledge.SearchResult{}, err
	}
	plans := make([]textRankingPlan, len(targets))
	uses := make([]knowledge.SpaceUse, len(targets))
	var scopes []vectors.InputScope
	for i, target := range targets {
		plan, err := s.prepareTextRanking(ctx, knowledge.TextSearch{Space: target.Space, Text: req.Text, Scopes: target.Scopes})
		if err != nil {
			return knowledge.SearchResult{}, err
		}
		plan.use.Scopes = slices.Clone(target.Scopes)
		plans[i], uses[i] = plan, plan.use
		scopes = append(scopes, target.Scopes...)
	}
	slices.Sort(scopes)
	scopes = slices.Compact(scopes)

	cache := make(map[string][]float32, len(plans))
	rs := make([]ranking, 0, len(plans))
	for _, plan := range plans {
		if err := ctx.Err(); err != nil {
			return knowledge.SearchResult{}, err
		}
		id := plan.use.QueryProfileID
		vec, ok := cache[id]
		if !ok {
			vec, err = s.embedTextQuery(ctx, id, req.Text)
			if err != nil {
				return knowledge.SearchResult{}, err
			}
			cache[id] = vec
		}
		r, err := s.runTextRanking(ctx, v, plan, vec, k)
		if err != nil {
			return knowledge.SearchResult{}, err
		}
		rs = append(rs, imageLevelRanking(r))
	}
	d := queryDigest(req.Text)
	set, err := s.st.SaveCandidateSet(ctx, knowledge.NewCandidateSet{Principal: v.Principal, QueryKind: "text", QueryDigest: &d,
		Spaces: uses, TopK: k, Scopes: scopes, Fusion: "rrf", Candidates: fuse(rs, k)})
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	// Sequential searches can span a correction, deletion or ownership
	// change. Read through the current visibility/component checks before
	// exposing or reranking the new immutable set. If a component became
	// stale, fail explicitly (409) instead of changing its historical score.
	current := func() (knowledge.CandidateSet, error) {
		fresh, hidden, err := s.st.CandidateSet(ctx, v, set.ID)
		if err != nil {
			return knowledge.CandidateSet{}, err
		}
		if hidden != 0 {
			return knowledge.CandidateSet{}, fmt.Errorf("%w: multi-space candidates changed during search", jobs.ErrInputInvalidated)
		}
		return fresh, nil
	}
	fresh, err := current()
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	res, err := s.withRerank(ctx, v, fresh, req.Rerank, req.Text)
	if err != nil || req.Rerank == nil {
		return res, err
	}
	// Reranking can take longer than the retrieval itself. Revalidate
	// again after it; the saved candidate set and rerank remain auditable.
	fresh, err = current()
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	res.Set = fresh
	return res, nil
}
