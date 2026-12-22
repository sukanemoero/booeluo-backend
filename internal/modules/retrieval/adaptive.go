package retrieval

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/constraints"
	"github.com/sukanemoero/booeluo-backend/internal/modules/queryplan"
	"github.com/sukanemoero/booeluo-backend/internal/modules/scoring"
)

// AdaptiveCatalog publishes local, served representation bindings, not
// historical database aliases. No provider call is made by discovery.
type AdaptiveCatalog interface {
	AdaptiveTargets() []knowledge.AdaptiveTarget
}

// AdaptiveStore is a separate optional branch; existing Store implementers
// and legacy searches need not implement it. SQL adapters enforce visibility
// and current revision independently at recall, completion and readback.
type AdaptiveStore interface {
	AdaptiveNearest(context.Context, vectors.Query, knowledge.Viewer, int) ([]vectors.Hit, error)
	AdaptiveDistances(context.Context, vectors.Query, knowledge.Viewer, []knowledge.AdaptiveInput, bool) ([]vectors.Hit, error)
	AdaptiveRecallTags(context.Context, knowledge.Viewer, []string, int) ([]knowledge.RevisionKey, error)
	AdaptiveRecallSubjects(context.Context, knowledge.Viewer, knowledge.SubjectRequirement, int) ([]knowledge.RevisionKey, error)
	AdaptiveEvidence(context.Context, knowledge.Viewer, []knowledge.RevisionKey) ([]knowledge.AdaptiveEvidence, error)
}

type adaptiveTarget struct {
	role      string
	plan      textRankingPlan
	query     vectors.Query
	transform scoring.Transform
}
type measuredSignal struct {
	score     float64
	order     float64 // higher is better, raw negative distance or lexical coverage
	rank      int
	transform string
	hit       *vectors.Hit
}
type adaptiveCandidate struct {
	key      knowledge.RevisionKey
	snapshot string
	evidence constraints.Result
	signals  map[string]measuredSignal
}

func keyLess(a, b knowledge.RevisionKey) bool {
	if a.AssetID != b.AssetID {
		return a.AssetID < b.AssetID
	}
	return a.Revision < b.Revision
}

// searchAdaptiveText is the composition root, not a math implementation.
// Each branch is bounded. The union is completed with exact distances,
// so missing a recall window does not become a fake zero similarity.
func (s *Service) searchAdaptiveText(ctx context.Context, v knowledge.Viewer, req knowledge.TextSearch, k int) (knowledge.SearchResult, error) {
	var zero knowledge.SearchResult
	if req.Targets != nil || req.Space != (knowledge.SpaceRef{}) || len(req.Scopes) > 0 {
		return zero, fmt.Errorf("%w: adaptive cannot be combined with explicit legacy targets/space/scopes", jobs.ErrInvalidArgument)
	}
	st, ok := s.st.(AdaptiveStore)
	if !ok {
		return zero, fmt.Errorf("%w: adaptive store is not configured", knowledge.ErrCapabilityUnavailable)
	}
	var catalog []knowledge.AdaptiveTarget
	if port,ok:=s.emb.(interface{AdaptiveTargetsContext(context.Context)[]knowledge.AdaptiveTarget});ok{
        catalog=port.AdaptiveTargetsContext(ctx)
    }else if port, ok := s.emb.(AdaptiveCatalog); ok {
		catalog = port.AdaptiveTargets()
	}
	p, err := queryplan.Resolve(req.Text, *req.Adaptive, catalog, k, nil)
	if err != nil {
		return zero, err
	}
	if req.Rerank != nil && req.Rerank.WithImages {
		return zero, fmt.Errorf("%w: adaptive rerank is text-only", jobs.ErrInvalidArgument)
	}
	if err := s.precheck(ctx, req.Rerank, req.Text, false); err != nil {
		return zero, err
	}
	f, err := scoring.NewFusion(p.Record.Strategy)
	if err != nil {
		return zero, err
	}
	// Validate all active roles, memberships and calibration identities
	// before the first paid embedding. Spaces remain independent.
	var targets []adaptiveTarget
	uses := make([]knowledge.SpaceUse, 0, len(p.Targets))
	var allScopes []vectors.InputScope
	for i, t := range p.Targets {
		plan, e := s.prepareTextRanking(ctx, knowledge.TextSearch{Space: t.Space, Text: req.Text, Scopes: t.Scopes})
		if e != nil {
			return zero, e
		}
		plan.use.Scopes = slices.Clone(t.Scopes)
		transform := scoring.Transform(scoring.MetricTransform(plan.space.Metric))
		if c := p.Record.Channels[i].Calibration; c != nil {
			if c.SpaceFingerprint != plan.use.Fingerprint || c.QueryProfileID != plan.use.QueryProfileID {
				return zero, fmt.Errorf("%w: calibration does not bind current space and profile", knowledge.ErrIncompatibleSpace)
			}
			transform = scoring.Logistic{Slope: c.Slope, Midpoint: c.Midpoint}
		}
		uses = append(uses, plan.use)
		allScopes = append(allScopes, t.Scopes...)
		targets = append(targets, adaptiveTarget{role: t.Role, plan: plan, transform: transform})
	}
	slices.Sort(allScopes)
	allScopes = slices.Compact(allScopes)
	w := p.Record.CandidateWindow
	union := map[knowledge.RevisionKey]bool{}
	add := func(key knowledge.RevisionKey) error {
		union[key] = true
		if len(union) > knowledge.MaxAdaptiveUnion {
			return fmt.Errorf("%w: adaptive candidate union exceeded bound", jobs.ErrInvalidArgument)
		}
		return nil
	}
	// Local exact-tag and structured recall can admit images with no
	// embeddings at all. Both operate only on current Processing snapshots.
	if len(p.Tags) > 0 {
		keys, e := st.AdaptiveRecallTags(ctx, v, p.Tags, w)
		if e != nil {
			return zero, e
		}
		if len(keys) > w {
			return zero, fmt.Errorf("adaptive tag recall exceeds bound")
		}
		for _, key := range keys {
			if e := add(key); e != nil {
				return zero, e
			}
		}
	}
	if p.Subject != nil {
		keys, e := st.AdaptiveRecallSubjects(ctx, v, *p.Subject, w)
		if e != nil {
			return zero, e
		}
		if len(keys) > w {
			return zero, fmt.Errorf("adaptive subject recall exceeds bound")
		}
		for _, key := range keys {
			if e := add(key); e != nil {
				return zero, e
			}
		}
	}
	cache := map[string][]float32{}
	for i := range targets {
		t := &targets[i]
		if e := ctx.Err(); e != nil {
			return zero, e
		}
		id := t.plan.use.QueryProfileID
		vec, ok := cache[id]
		if !ok {
			vec, err = s.embedTextQuery(ctx, id, req.Text)
			if err != nil {
				return zero, err
			}
			cache[id] = vec
		}
		t.query = vectors.Query{SpaceID: t.plan.space.ID, ProfileID: id, Vector: vec, TopK: k, Scopes: t.plan.scopes}
		if e := t.query.Validate(t.plan.space); e != nil {
			return zero, fmt.Errorf("%w: incompatible adaptive query vector", knowledge.ErrIncompatibleSpace)
		}
		hits, e := st.AdaptiveNearest(ctx, t.query, v, w)
		if e != nil {
			return zero, e
		}
		if len(hits) > w {
			return zero, fmt.Errorf("adaptive vector recall exceeds bound")
		}
		for _, h := range hits {
			if e := add(knowledge.RevisionKey{AssetID: h.AssetID, Revision: h.Revision}); e != nil {
				return zero, e
			}
		}
	}
	keys := make([]knowledge.RevisionKey, 0, len(union))
	for key := range union {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	p.Record.UnionCount = len(keys)
	materials, err := st.AdaptiveEvidence(ctx, v, keys)
	if err != nil {
		return zero, err
	}
	byKey := make(map[knowledge.RevisionKey]*adaptiveCandidate, len(materials))
	var inputs []knowledge.AdaptiveInput
	for _, m := range materials {
		if !union[m.Key] || byKey[m.Key] != nil {
			return zero, fmt.Errorf("adaptive evidence store returned unexpected revision")
		}
		r, e := constraints.Evaluate(m, p.Tags, p.RequiredTags, p.Subject)
		if e != nil {
			return zero, e
		}
		if !r.Eligible() {
			continue
		}
		c := &adaptiveCandidate{key: m.Key, snapshot: m.SnapshotID, evidence: r, signals: map[string]measuredSignal{}}
		if r.TagScore != nil {
			c.signals["tag"] = measuredSignal{score: *r.TagScore, order: *r.TagScore, transform: "recorded_tag_coverage.v1"}
		}
		if p.Record.Intent == "structured" {
			c.signals["constraint"] = measuredSignal{score: 1, order: 1, transform: "subject_predicate_match.v1"}
		}
		byKey[m.Key] = c
		inputs = append(inputs, knowledge.AdaptiveInput{Key: m.Key, SubjectRefs: r.Evidence.MatchedSubjectRefs})
	}
	p.Record.EligibleCount = len(inputs)
	// No provider call here. Recompute distances for ALL eligible image
	// revisions in each selected space. A required subject predicate also
	// restricts that role's vector to matching observation-local subjects.
	for _, t := range targets {
		if e := ctx.Err(); e != nil {
			return zero, e
		}
		if len(inputs) == 0 {
			break
		}
		hits, e := st.AdaptiveDistances(ctx, t.query, v, inputs, p.Subject != nil && t.role == "subject")
		if e != nil {
			return zero, e
		}
		for _, h := range hits {
			key := knowledge.RevisionKey{AssetID: h.AssetID, Revision: h.Revision}
			c := byKey[key]
			if c == nil {
				return zero, fmt.Errorf("adaptive completion returned unexpected revision")
			}
			if _, ok := c.signals[t.role]; ok {
				return zero, fmt.Errorf("adaptive completion returned duplicate image")
			}
			if h.SnapshotID != "" && h.SnapshotID != c.snapshot {
				return zero, fmt.Errorf("%w: snapshot changed during adaptive search", jobs.ErrInputInvalidated)
			}
			if t.role == "subject" && p.Subject != nil && !slices.Contains(c.evidence.Evidence.MatchedSubjectRefs, h.SubjectRef) {
				return zero, fmt.Errorf("%w: subject vector is outside matching evidence", jobs.ErrInputInvalidated)
			}
			if _, e := scoring.MetricTransform(t.plan.space.Metric).Score(h.Distance); e != nil {
				return zero, fmt.Errorf("%w: invalid adaptive metric result", knowledge.ErrIncompatibleSpace)
			}
			score, e := t.transform.Score(h.Distance)
			if e != nil {
				return zero, fmt.Errorf("%w: invalid adaptive metric result", knowledge.ErrIncompatibleSpace)
			}
			hit := h
			c.signals[t.role] = measuredSignal{score: score, order: -h.Distance, transform: t.transform.Name(), hit: &hit}
		}
	}
	candidates, err := rankAdaptive(p.Record, uses, byKey, f, k)
	if err != nil {
		return zero, err
	}
	d := queryDigest(req.Text)
	set, err := s.st.SaveCandidateSet(ctx, knowledge.NewCandidateSet{Principal: v.Principal, QueryKind: "text", QueryDigest: &d, Spaces: uses, TopK: k, Scopes: allScopes, Fusion: "adaptive_" + p.Record.Strategy, Adaptive: &p.Record, Candidates: candidates})
	if err != nil {
		return zero, err
	}
	return s.finishAdaptive(ctx, v, set, req.Rerank, req.Text)
}

// rankAdaptive computes competition ranks over the eligible completed union.
// Ties in distance do not arbitrarily change rank utility; UUID only breaks
// final ordering ties. Missing signals never get a synthetic distance.
func rankAdaptive(p knowledge.AdaptivePlan, uses []knowledge.SpaceUse, byKey map[knowledge.RevisionKey]*adaptiveCandidate, f scoring.Fusion, k int) ([]knowledge.Candidate, error) {
	all := make([]*adaptiveCandidate, 0, len(byKey))
	for _, c := range byKey {
		all = append(all, c)
	}
	useBySpace := map[string]knowledge.SpaceUse{}
	for _, u := range uses {
		useBySpace[u.SpaceID] = u
	}
	for _, ch := range p.Channels {
		var present []*adaptiveCandidate
		for _, c := range all {
			if x, ok := c.signals[ch.Role]; ok && (ch.Role != "tag" || x.score > 0) {
				present = append(present, c)
			}
		}
		sort.Slice(present, func(i, j int) bool {
			a, b := present[i].signals[ch.Role], present[j].signals[ch.Role]
			if a.order != b.order {
				return a.order > b.order
			}
			return keyLess(present[i].key, present[j].key)
		})
		rank := 0
		var last float64
		for i, c := range present {
			x := c.signals[ch.Role]
			if i == 0 || x.order != last {
				rank = i + 1
			}
			last = x.order
			x.rank = rank
			c.signals[ch.Role] = x
		}
	}
	out := make([]knowledge.Candidate, 0, len(all))
	for _, c := range all {
		a := &knowledge.CandidateAssessment{SnapshotID: c.snapshot, Constraints: c.evidence.Evidence, Signals: make([]knowledge.AdaptiveSignal, 0, len(p.Channels))}
		var xs []scoring.Signal
		components := make([]knowledge.Component, 0, len(uses))
		for _, ch := range p.Channels {
			x, ok := c.signals[ch.Role]
			sig := knowledge.AdaptiveSignal{Role: ch.Role, State: "missing"}
			if ok {
				score := x.score
				sig.State = "measured"
				sig.Score = &score
				sig.Transform = x.transform
				if x.rank > 0 {
					r := x.rank
					sig.Rank = &r
				}
				if x.hit != nil {
					h := x.hit
					u := useBySpace[ch.SpaceID]
					components = append(components, knowledge.Component{Origin: "text", SpaceID: u.SpaceID, EmbeddingID: h.EmbeddingID, Scope: h.Scope, Rank: x.rank - 1, Distance: h.Distance, Metric: u.Metric, SubjectRef: h.SubjectRef, SnapshotID: h.SnapshotID})
				}
			}
			a.Signals = append(a.Signals, sig)
			xs = append(xs, scoring.Signal{Weight: ch.Weight, Measured: ok, Score: x.score, Rank: x.rank})
		}
		iv, e := f.Combine(xs)
		if e != nil {
			return nil, e
		}
		a.RankingScore, a.UpperBound, a.Coverage = iv.Lower, iv.Upper, iv.Coverage
		if p.MinScore != nil && a.RankingScore < *p.MinScore {
			continue
		}
		if len(components) == 0 && a.Constraints.TagMatches == 0 && a.Constraints.SubjectState != constraints.Matched {
			continue
		}
		score := a.RankingScore
		out = append(out, knowledge.Candidate{AssetID: c.key.AssetID, Revision: c.key.Revision, Components: components, FusionScore: &score, Assessment: a})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Assessment.RankingScore != b.Assessment.RankingScore {
			return a.Assessment.RankingScore > b.Assessment.RankingScore
		}
		if a.Assessment.Coverage != b.Assessment.Coverage {
			return a.Assessment.Coverage > b.Assessment.Coverage
		}
		if a.AssetID != b.AssetID {
			return a.AssetID < b.AssetID
		}
		return a.Revision < b.Revision
	})
	return out[:min(len(out), k)], nil
}

func (s *Service) finishAdaptive(ctx context.Context, v knowledge.Viewer, set knowledge.CandidateSet, o *knowledge.RerankOptions, text string) (knowledge.SearchResult, error) {
	current := func() (knowledge.CandidateSet, error) {
		fresh, hidden, e := s.st.CandidateSet(ctx, v, set.ID)
		if e == nil && hidden != 0 {
			e = fmt.Errorf("%w: adaptive evidence changed during search", jobs.ErrInputInvalidated)
		}
		return fresh, e
	}
	fresh, e := current()
	if e != nil {
		return knowledge.SearchResult{}, e
	}
	res, e := s.withRerank(ctx, v, fresh, o, text)
	if e != nil || o == nil {
		return res, e
	}
	fresh, e = current()
	if e != nil {
		return knowledge.SearchResult{}, e
	}
	res.Set = fresh
	return res, nil
}

// Adaptive reranking is an explicit, separate provider operation. The
// existing reranker receives only text. Check every actual material asset
// before sending it, including when reranking an already saved set.
func (s *Service) adaptiveRerankMaterial(ctx context.Context, v knowledge.Viewer, set knowledge.CandidateSet, mats []knowledge.RerankMaterial) error {
	if set.Adaptive == nil || len(mats) == 0 {
		return nil
	}
	checker, ok := s.st.(transfer.Checker)
	if !ok {
		return fmt.Errorf("%w: adaptive rerank transfer checker is unavailable", knowledge.ErrCapabilityUnavailable)
	}
	ids := make([]string, 0, len(mats))
	keys := make([]knowledge.RevisionKey, 0, len(mats))
	byID := map[string]*knowledge.CandidateAssessment{}
	for _, c := range set.Candidates {
		byID[c.ID] = c.Assessment
	}
	for _, m := range mats {
		ids = append(ids, m.Ref.AssetID)
		keys = append(keys, knowledge.RevisionKey{AssetID: m.Ref.AssetID, Revision: m.Ref.Revision})
	}
	st, ok := s.st.(AdaptiveStore)
	if !ok {
		return fmt.Errorf("%w: adaptive rerank evidence is unavailable", knowledge.ErrCapabilityUnavailable)
	}
	materials, e := st.AdaptiveEvidence(ctx, v, keys)
	if e != nil {
		return e
	}
	byKey := map[knowledge.RevisionKey]knowledge.AdaptiveEvidence{}
	for _, m := range materials {
		byKey[m.Key] = m
	}
	for i, m := range mats {
		a := byID[m.CandidateID]
		evidence, ok := byKey[keys[i]]
		if a == nil || !ok || evidence.SnapshotID != a.SnapshotID {
			return fmt.Errorf("%w: adaptive rerank evidence changed", jobs.ErrInputInvalidated)
		}
		// Matched subjects first, then the existing caption/tag document.
		// The supplement labels model facts as unverified.
		extra, e := constraints.RerankSupplement(evidence, a.Constraints.MatchedSubjectRefs)
		if e != nil {
			return e
		}
		mats[i].Caption = strings.TrimSpace(extra + "\n" + m.Caption)
	}
	if e := transfer.Require(ctx, checker, ids...); e != nil {
		return fmt.Errorf("%w: adaptive text rerank requires active transfer approval for every candidate", knowledge.ErrCapabilityUnavailable)
	}
	return nil
}
