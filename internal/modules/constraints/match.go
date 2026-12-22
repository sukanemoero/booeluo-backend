// Package constraints implements evidence-aware Boolean inference over one
// current semantic snapshot. No numeric score can compensate a required
// predicate. Open-world semantics: lack of a tag or relation is unknown,
// not proof of absence. Model claims are not verified identities.
package constraints

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

const (
	NotRequested = "not_requested"
	Matched      = "matched"
	Contradicted = "contradicted"
	Unknown      = "unknown"
)

type Result struct {
	Evidence knowledge.ConstraintEvidence
	TagScore *float64
}

func (r Result) Eligible() bool {
	return (r.Evidence.TagState == Matched || r.Evidence.TagState == NotRequested) &&
		(r.Evidence.SubjectState == Matched || r.Evidence.SubjectState == NotRequested)
}

// Evaluate uses exact canonical general tags in the authoritative/adopted
// source/human states. Model candidates, readback-only and policy-accepted
// tags do not become strict source-tag facts. Tags describe the local
// snapshot, not a live query of Moebooru. Tag score is query coverage of
// recorded tags, not proof about what is physically present in an image.
func Evaluate(material knowledge.AdaptiveEvidence, tags, required []string, subject *knowledge.SubjectRequirement) (Result, error) {
	r := Result{Evidence: knowledge.ConstraintEvidence{TagState: NotRequested, SubjectState: NotRequested, TagTerms: len(tags)}}
	if len(required) > 0 {
		r.Evidence.TagState = Unknown
	}
	if subject != nil {
		r.Evidence.SubjectState = Unknown
	}
	if material.SnapshotID == "" {
		if len(material.Content) != 0 {
			return r, fmt.Errorf("%w: snapshot content without id", jobs.ErrInvalidArgument)
		}
		return r, nil
	}
	if !content.ValidUUID(material.SnapshotID) || len(material.Content) == 0 || len(material.Content) > 128<<10 {
		return r, fmt.Errorf("%w: invalid adaptive evidence", jobs.ErrInvalidArgument)
	}
	var compact bytes.Buffer
	if e := json.Compact(&compact, material.Content); e != nil {
		return r, fmt.Errorf("%w: invalid snapshot JSON", jobs.ErrInvalidArgument)
	}
	var snapshot semantic.Content
	if e := json.Unmarshal(compact.Bytes(), &snapshot); e != nil {
		return r, fmt.Errorf("%w: invalid snapshot content", jobs.ErrInvalidArgument)
	}
	rejected := map[string]bool{}
	for _, t := range snapshot.Suppressed {
		if t.State == semantic.StateRejectedByHuman {
			if tag, e := provider.NormalizeTag(t.Tag); e == nil {
				rejected[tag] = true
			}
		}
	}
	known := map[string]semantic.Tag{}
	for _, t := range snapshot.Tags {
		if t.Namespace != "general" || (t.State != semantic.StateBooruSource && t.State != semantic.StateHumanConfirmed) {
			continue
		}
		if !rejected[t.Tag] {
			known[t.Tag] = t
		}
	}
	if len(tags) > 0 {
		for _, tag := range tags {
			if t, ok := known[tag]; ok {
				r.Evidence.TagMatches++
				for _, e := range t.Evidence {
					if content.ValidUUID(e.ObservationID) && (e.SourceKind == "booru_source" || e.SourceKind == "human") && e.Independent {
						r.Evidence.TagObservationIDs = append(r.Evidence.TagObservationIDs, e.ObservationID)
						break
					}
				}
			}
		}
		v := float64(r.Evidence.TagMatches) / float64(len(tags))
		r.TagScore = &v
	}
	if len(required) > 0 {
		r.Evidence.TagState = Matched
		for _, tag := range required {
			if rejected[tag] {
				r.Evidence.TagState = Contradicted
				break
			}
			if _, ok := known[tag]; !ok {
				r.Evidence.TagState = Unknown
			}
		}
	}
	slices.Sort(r.Evidence.TagObservationIDs)
	r.Evidence.TagObservationIDs = slices.Compact(r.Evidence.TagObservationIDs)
	if subject == nil {
		return r, nil
	}
	for _, f := range subject.Features {
		if rejected[f.Tag] {
			r.Evidence.SubjectState = Contradicted
			return r, nil
		}
	}
	if subject.Relation != nil {
		for _, f := range subject.Relation.To.Features {
			if rejected[f.Tag] {
				r.Evidence.SubjectState = Contradicted
				return r, nil
			}
		}
	}
	sources, e := provider.SubjectSources(compact.Bytes())
	if e != nil {
		return r, e
	}
	var source *provider.SubjectSource
	for i := range sources {
		if subject.ProfileID != "" && sources[i].ProfileID != subject.ProfileID {
			continue
		}
		if source != nil {
			return r, nil
		}
		source = &sources[i]
	}
	if source == nil {
		return r, nil
	}
	// No union across observations. A relation's endpoints and attributes
	// must come from this same subject analysis and distinct local IDs.
	locals := map[string]provider.LocalSubject{}
	for _, s := range source.Analysis.Subjects {
		locals[s.ID] = s
	}
	for _, s := range source.Analysis.Subjects {
		if predicate(s, subject.SubjectPredicate, rejected) != Matched {
			continue
		}
		ref := provider.SubjectRef(source.ObservationID, s.ID)
		if subject.Relation != nil {
			found := false
			for _, rel := range source.Analysis.Relations {
				if rel.From != s.ID || rel.Kind != subject.Relation.Kind || rel.From == rel.To {
					continue
				}
				to, ok := locals[rel.To]
				if !ok || predicate(to, subject.Relation.To, rejected) != Matched {
					continue
				}
				found = true
				r.Evidence.MatchedRelations = append(r.Evidence.MatchedRelations, knowledge.RelationEvidence{From: ref, To: provider.SubjectRef(source.ObservationID, to.ID), Kind: rel.Kind})
			}
			if !found {
				continue
			}
		}
		r.Evidence.MatchedSubjectRefs = append(r.Evidence.MatchedSubjectRefs, ref)
	}
	if len(r.Evidence.MatchedSubjectRefs) > 0 {
		r.Evidence.SubjectState = Matched
	}
	// No match across a bounded/open-world analysis is still unknown.
	return r, nil
}

// predicate is three-valued at the LOCAL subject level. Even a present
// facet is not an exhaustive vocabulary of all true tags.
func predicate(s provider.LocalSubject, p knowledge.SubjectPredicate, rejected map[string]bool) string {
	if p.Kind != "" && p.Kind != s.Kind {
		return Contradicted
	}
	state := Matched
	for _, f := range p.Features {
		if rejected[f.Tag] {
			return Contradicted
		}
		found := false
		for _, facet := range s.Facets {
			if facet.Dimension != f.Dimension {
				continue
			}
			if facet.State == "absent" {
				return Contradicted
			}
			if facet.State == "present" && slices.Contains(facet.Tags, f.Tag) {
				found = true
			}
			break
		}
		if !found {
			state = Unknown
		}
	}
	return state
}
