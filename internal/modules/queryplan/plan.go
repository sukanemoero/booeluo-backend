// Package queryplan maps a text query and explicit constraints to bounded
// retrieval branches. It makes no model calls and never turns prose or a
// model guess into a hard predicate. Intent detection is a replaceable,
// versioned heuristic; explicit structured criteria remain authoritative.
package queryplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/scoring"
)

var roles = []string{"visual", "semantic", "affective", "subject", "region", "enriched"}

// Plan is ephemeral. Only Record (not the raw criteria) is persisted.
type Plan struct {
	Record             knowledge.AdaptivePlan
	Targets            []knowledge.AdaptiveTarget
	Tags, RequiredTags []string
	Subject            *knowledge.SubjectRequirement
}

func bad(reason string) error {
	return fmt.Errorf("%w: adaptive search: %s", jobs.ErrInvalidArgument, reason)
}
func containsAny(s string, words ...string) bool {
	for _, w := range words {
		if strings.Contains(s, w) {
			return true
		}
	}
	return false
}

// IntentClassifier is independent of the mathematical ranking strategy.
type IntentClassifier interface {
	Classify(text string, subject *knowledge.SubjectRequirement) string
}
type LexicalIntent struct{}

func (LexicalIntent) Classify(text string, s *knowledge.SubjectRequirement) string {
	if s != nil {
		if s.Relation != nil {
			return "relationship"
		}
		return "appearance"
	}
	q := strings.ToLower(text)
	// Conservative route hints only. Multilingual coverage is incomplete.
	switch {
	case containsAny(q, "氛圍", "意境", "孤獨", "寂寞", "情感", "憂鬱", "melanchol", "atmosphere", "lonely", "mood", "serene", "emotion"):
		return "mood"
	case containsAny(q, "髮", "頭發", "頭发", "眼睛", "眼色", "紅眼", "服裝", "衣服", "髮色", "hair", "eyes", "clothing", "outfit", "dress"):
		return "appearance"
	case containsAny(q, "構圖", "色調", "光影", "composition", "palette", "lighting", "visual"):
		return "visual"
	case containsAny(q, "互動", "關係", "擁抱", "抱著", "interaction", "holding", "relationship", "embracing"):
		return "relationship"
	default:
		return "general"
	}
}

type weightedRole struct {
	name   string
	weight float64
}

func defaults(intent string) []weightedRole {
	switch intent {
	case "appearance":
		return []weightedRole{{"subject", 5}, {"semantic", 3}, {"region", 2}, {"visual", 1}}
	case "relationship":
		return []weightedRole{{"subject", 4}, {"semantic", 4}, {"enriched", 2}, {"visual", 1}}
	case "mood":
		return []weightedRole{{"affective", 5}, {"semantic", 2}, {"enriched", 2}, {"visual", 1}}
	case "visual":
		return []weightedRole{{"visual", 5}, {"region", 2}, {"enriched", 2}, {"semantic", 1}}
	case "comprehensive":
		return []weightedRole{{"visual", 1}, {"semantic", 1}, {"affective", 1}, {"subject", 1}, {"region", 1}, {"enriched", 1}}
	case "general":
		return []weightedRole{{"semantic", 4}, {"visual", 3}, {"enriched", 2}, {"affective", 1}}
	default:
		return nil
	}
}
func normalizeTags(tags []string) ([]string, error) {
	if len(tags) > knowledge.MaxAdaptiveTerms {
		return nil, bad("too many tag terms")
	}
	var out []string
	for _, raw := range tags {
		t, e := provider.NormalizeTag(raw)
		if e != nil {
			return nil, e
		}
		out = append(out, t)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
func normalizePredicate(in knowledge.SubjectPredicate) (knowledge.SubjectPredicate, error) {
	p := in
	if p.Kind != "" && !slices.Contains(provider.SubjectKinds, p.Kind) {
		return p, bad("unknown subject kind")
	}
	if len(p.Features) > knowledge.MaxAdaptiveTerms || (p.Kind == "" && len(p.Features) == 0) {
		return p, bad("invalid subject predicate bounds")
	}
	p.Features = slices.Clone(p.Features)
	seen := map[knowledge.FeatureRequirement]bool{}
	for i, f := range p.Features {
		if !slices.Contains(provider.SubjectDimensions, f.Dimension) {
			return p, bad("unknown subject dimension")
		}
		t, e := provider.NormalizeTag(f.Tag)
		if e != nil {
			return p, e
		}
		f.Tag = t
		if seen[f] {
			return p, bad("duplicate subject feature")
		}
		seen[f] = true
		p.Features[i] = f
	}
	slices.SortFunc(p.Features, func(a, b knowledge.FeatureRequirement) int {
		if a.Dimension != b.Dimension {
			return strings.Compare(a.Dimension, b.Dimension)
		}
		return strings.Compare(a.Tag, b.Tag)
	})
	return p, nil
}
func normalizeSubject(in *knowledge.SubjectRequirement) (*knowledge.SubjectRequirement, error) {
	if in == nil {
		return nil, nil
	}
	s := *in
	var e error
	s.SubjectPredicate, e = normalizePredicate(in.SubjectPredicate)
	if e != nil {
		return nil, e
	}
	if s.ProfileID != "" && !jobs.ValidProfileID(s.ProfileID) {
		return nil, bad("invalid subject profile id")
	}
	if s.Relation != nil {
		r := *s.Relation
		if !slices.Contains(provider.SubjectRelationKinds, r.Kind) {
			return nil, bad("unknown relation kind")
		}
		r.To, e = normalizePredicate(r.To)
		if e != nil {
			return nil, e
		}
		s.Relation = &r
	}
	return &s, nil
}

// Resolve validates all user options and selects only known, currently served
// roles. No explicit request is silently downgraded. Auto routes may omit
// unavailable optional representations, recorded in UnavailableRoles.
func Resolve(text string, in knowledge.AdaptiveOptions, catalog []knowledge.AdaptiveTarget, k int, classifier IntentClassifier) (Plan, error) {
	var p Plan
	if k < 1 || k > vectors.MaxTopK {
		return p, bad("invalid top_k")
	}
	var e error
	p.RequiredTags, e = normalizeTags(in.RequiredTags)
	if e != nil {
		return p, e
	}
	p.Tags, e = normalizeTags(in.TagHints)
	if e != nil {
		return p, e
	}
	p.Tags = append(p.Tags, p.RequiredTags...)
	slices.Sort(p.Tags)
	p.Tags = slices.Compact(p.Tags)
	if len(p.Tags) > knowledge.MaxAdaptiveTerms {
		return p, bad("combined tag terms exceed bound")
	}
	p.Subject, e = normalizeSubject(in.Subject)
	if e != nil {
		return p, e
	}
	intent := in.Intent
	if classifier == nil {
		classifier = LexicalIntent{}
	}
	if intent == "" || intent == "auto" {
		if strings.TrimSpace(text) == "" {
			if p.Subject != nil {
				intent = "structured"
			} else if len(p.Tags) > 0 {
				intent = "tags"
			} else {
				return p, bad("query is empty")
			}
		} else {
			intent = classifier.Classify(text, p.Subject)
		}
	}
	localOnly := intent == "tags" || intent == "structured"
	if !localOnly {
		if e := knowledge.ValidateQueryText(text); e != nil {
			return p, e
		}
		if defaults(intent) == nil {
			return p, bad("unknown intent")
		}
	}
	if localOnly && text != "" {
		if e := knowledge.ValidateQueryText(text); e != nil {
			return p, e
		}
	}
	if intent == "tags" && len(p.Tags) == 0 {
		return p, bad("tags intent needs tag terms")
	}
	if intent == "structured" && p.Subject == nil {
		return p, bad("structured intent needs a subject predicate")
	}
	if localOnly && (len(in.Roles) > 0 || len(in.Calibrations) > 0) {
		return p, bad("local-only intent cannot select vector roles or calibration")
	}
	strategy := in.Strategy
	if strategy == "" {
		strategy = "weighted_rrf"
	}
	if localOnly && in.Strategy == "" {
		strategy = "weighted_score"
	}
	if _, e := scoring.NewFusion(strategy); e != nil {
		return p, bad("unknown strategy")
	}
	if strategy == "rrf" && len(in.Weights) != 0 {
		return p, bad("equal-weight rrf does not accept weights")
	}
	if len(in.Calibrations) > 0 && strategy != "weighted_score" && strategy != "product_distance" {
		return p, bad("calibration requires a score strategy")
	}
	w := in.CandidateWindow
	if w == 0 {
		w = min(knowledge.MaxAdaptiveWindow, max(k*2, 40))
	}
	if w < k || w > knowledge.MaxAdaptiveWindow {
		return p, bad("candidate_window must be top_k..128")
	}
	if in.MinScore != nil && (!finite(*in.MinScore) || *in.MinScore < 0 || *in.MinScore > 1) {
		return p, bad("min_score must be 0..1")
	}
	p.Record = knowledge.AdaptivePlan{Version: knowledge.AdaptivePolicyVersion, Intent: intent, Strategy: strategy, CandidateWindow: w, MinScore: in.MinScore}
	available := map[string]knowledge.AdaptiveTarget{}
	for _, t := range catalog {
		if !slices.Contains(roles, t.Role) {
			return p, bad("catalog has unknown role")
		}
		if _, ok := available[t.Role]; ok {
			return p, bad("catalog has duplicate role")
		}
		available[t.Role] = t
	}
	selected := defaults(intent)
	if len(in.Roles) > 0 {
		if len(in.Roles) > knowledge.MaxAdaptiveSpaces {
			return p, bad("too many roles")
		}
		selected = nil
		seen := map[string]bool{}
		for _, role := range in.Roles {
			if !slices.Contains(roles, role) || seen[role] {
				return p, bad("invalid or duplicate role")
			}
			seen[role] = true
			weight := 1.
			for _, x := range defaults(intent) {
				if x.name == role {
					weight = x.weight
					break
				}
			}
			selected = append(selected, weightedRole{role, weight})
		}
	}
	// Stable execution order, independently of client map/array order.
	slices.SortFunc(selected, func(a, b weightedRole) int { return strings.Compare(a.name, b.name) })
	usedSpace := map[string]bool{}
	usedWeights := map[string]bool{}
	usedCal := map[string]bool{}
	channel := func(role, space string, weight float64, cal *knowledge.LogisticCalibration) error {
		if v, ok := in.Weights[role]; ok {
			weight = v
			usedWeights[role] = true
		}
		if strategy == "rrf" {
			weight = 1
		}
		if !finite(weight) || weight < 1e-9 || weight > 1e6 {
			return bad("invalid channel weight")
		}
		p.Record.Channels = append(p.Record.Channels, knowledge.AdaptiveChannel{Role: role, SpaceID: space, Weight: weight, Calibration: cal})
		return nil
	}
	for _, x := range selected {
		t, ok := available[x.name]
		if !ok {
			if len(in.Roles) > 0 {
				return p, fmt.Errorf("%w: requested adaptive role %s is not served", knowledge.ErrCapabilityUnavailable, x.name)
			}
			p.Record.UnavailableRoles = append(p.Record.UnavailableRoles, x.name)
			continue
		}
		if usedSpace[t.Space.SpaceID] {
			return p, bad("adaptive roles must have distinct spaces")
		}
		usedSpace[t.Space.SpaceID] = true
		var cal *knowledge.LogisticCalibration
		if c, ok := in.Calibrations[x.name]; ok {
			if c.QueryProfileID != t.Space.QueryProfileID || !jobs.ValidProfileID(c.SampleID) || len(c.SpaceFingerprint) != 64 {
				return p, bad("calibration identity mismatch")
			}
			if _, e := hex.DecodeString(c.SpaceFingerprint); e != nil {
				return p, bad("invalid calibration fingerprint")
			}
			if e := (scoring.Logistic{Slope: c.Slope, Midpoint: c.Midpoint}).Validate(); e != nil {
				return p, bad("invalid calibration")
			}
			cal = &c
			usedCal[x.name] = true
		}
		if e := channel(x.name, t.Space.SpaceID, x.weight, cal); e != nil {
			return p, e
		}
		p.Targets = append(p.Targets, t)
	}
	if !localOnly && len(p.Targets) == 0 {
		return p, fmt.Errorf("%w: no compatible adaptive vector roles are served", knowledge.ErrCapabilityUnavailable)
	}
	if len(in.Calibrations) > 0 && len(usedCal) != len(p.Targets) {
		return p, bad("supplied calibration must cover every selected vector role")
	}
	if len(p.Tags) > 0 {
		if e := channel("tag", "", 3, nil); e != nil {
			return p, e
		}
	}
	if intent == "structured" {
		if e := channel("constraint", "", 1, nil); e != nil {
			return p, e
		}
	}
	if len(usedWeights) != len(in.Weights) || len(usedCal) != len(in.Calibrations) {
		return p, bad("weight or calibration names an unselected channel")
	}
	// Persist normalized weights, not arbitrary raw inputs.
	var total float64
	for _, c := range p.Record.Channels {
		total += c.Weight
	}
	for i := range p.Record.Channels {
		p.Record.Channels[i].Weight /= total
	}
	criteria, err := json.Marshal(struct {
		Tags, Required []string
		Subject        *knowledge.SubjectRequirement
	}{p.Tags, p.RequiredTags, p.Subject})
	if err != nil {
		return p, err
	}
	sum := sha256.Sum256(criteria)
	p.Record.CriteriaDigest = hex.EncodeToString(sum[:])
	return p, nil
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
