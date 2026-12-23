// Package semantic fuses source-aware observations into immutable
// semantic snapshots, resolves entity mentions, proposes reviews and
// invalidates only the downstream outputs a change affects.
//
// Fusion is an explainable, versioned rule, not a calibrated probability:
//
//   - Each evidence item keeps its source kind, score kind and raw score.
//     A threshold applies per score kind; scores of different kinds are
//     never averaged or combined arithmetically.
//   - Human corrections prevail: a human reject suppresses a tag or entity
//     whatever the models say; a human assert confirms it. The latest
//     human observation for a subject wins.
//   - booru_source tags are source facts; pipeline_readback tags (tags
//     this pipeline wrote to the Booru and read back) are never
//     independent evidence and alone never adopt anything.
//   - Entity mentions resolve through namespaced aliases; unknown
//     mentions may stay anonymous candidates. Same-entity judgments only
//     create review proposals between two entities; nothing is merged
//     automatically, so A~B and B~C never merge A and C.
//   - Snapshot content excludes the policy version, so a policy change
//     that does not change the adopted result creates no new snapshot and
//     invalidates nothing.
package semantic

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

// Threshold decides whether one raw score of its kind passes.
type Threshold struct {
	Value float64
	// LowerIsBetter is set for distance-like kinds.
	LowerIsBetter bool
}

func (t Threshold) passes(x float64) bool {
	if t.LowerIsBetter {
		return x <= t.Value
	}
	return x >= t.Value
}

// Policy is a versioned fusion policy.
type Policy struct {
	Version string
	// Thresholds per score kind. A scored observation whose kind has no
	// threshold never adopts a tag by itself (it stays a candidate).
	Thresholds map[evidence.ScoreKind]Threshold
	// AcceptComputedUnscored adopts unscored computed (objective,
	// algorithmic) technical tags.
	AcceptComputedUnscored bool
	// RetrieveModelUnscored labels tags whose only support is unscored
	// model evidence (e.g. vision tag candidates) StateModelUnscored: they
	// may feed retrieval and rerank text, but they stay candidates: never
	// adopted, never in Fused.Adopted, never written back to the Booru and
	// never used for identity without human review.
	RetrieveModelUnscored bool
	// Labels maps "namespace:tag" to a canonical "namespace:tag" label.
	Labels map[string]string
}

// Validate checks the policy.
func (p Policy) Validate() error {
	if !content.ValidVersion(p.Version) {
		return fmt.Errorf("%w: policy version is invalid", jobs.ErrInvalidArgument)
	}
	for k := range p.Thresholds {
		if !k.Valid() || k == evidence.ScoreNone {
			return fmt.Errorf("%w: threshold for unknown score kind %q", jobs.ErrInvalidArgument, k)
		}
	}
	for from, to := range p.Labels {
		if !strings.Contains(from, ":") || !strings.Contains(to, ":") {
			return fmt.Errorf("%w: labels map namespace:tag to namespace:tag", jobs.ErrInvalidArgument)
		}
	}
	return nil
}

// Obs is an active observation with its creation time.
type Obs = knowledge.Obs

// Tag states.
const (
	StateHumanConfirmed   = "human_confirmed"
	StateBooruSource      = "booru_source"
	StateAcceptedByPolicy = "accepted_by_policy"
	StateCandidate        = "candidate"
	// StateModelUnscored is a candidate supported by unscored model
	// evidence that the policy allows in retrieval/rerank text only.
	StateModelUnscored   = "model_unscored"
	StateReadbackOnly    = "readback_only"
	StateRejectedByHuman = "rejected_by_human"
)

func adoptedState(s string) bool {
	return s == StateHumanConfirmed || s == StateBooruSource || s == StateAcceptedByPolicy
}

// RetrievalState reports whether a tag in state s may be used in retrieval
// and rerank text: adopted tags, and model_unscored candidates. It never
// implies adoption (writeback and identity use adopted tags only).
func RetrievalState(s string) bool { return adoptedState(s) || s == StateModelUnscored }

// Evidence is one contribution to a fused entry.
type Evidence struct {
	ObservationID string   `json:"observation_id"`
	SourceKind    string   `json:"source_kind"`
	SourceRef     string   `json:"source_ref"`
	ScoreKind     string   `json:"score_kind"`
	RawScore      *float64 `json:"raw_score,omitempty"`
	Independent   bool     `json:"independent"`
	Passes        bool     `json:"passes"`
	// These fields are populated only for active, validated moderation evidence.
	Origin         string `json:"origin,omitempty"`
	Category       string `json:"category,omitempty"`
	CategorySource string `json:"category_source,omitempty"`
	NormalizedFrom string `json:"normalized_from,omitempty"`
}

// Tag is a fused tag.
type Tag struct {
	Namespace string     `json:"namespace"`
	Tag       string     `json:"tag"`
	State     string     `json:"state"`
	Evidence  []Evidence `json:"evidence"`
}

// Caption is the adopted caption with its provenance.
type Caption struct {
	Text          string `json:"text"`
	ObservationID string `json:"observation_id"`
	SourceKind    string `json:"source_kind"`
	SourceRef     string `json:"source_ref"`
}

// Mention is a fused entity mention.
type Mention struct {
	Ref            knowledge.EntityRef `json:"ref"`
	State          string              `json:"state"`
	ObservationIDs []string            `json:"observation_ids"`
}

// Judgment is a same/different entity judgment between two references.
type Judgment struct {
	Dimension     string              `json:"dimension"`
	Verdict       string              `json:"verdict"`
	A             knowledge.EntityRef `json:"a"`
	B             knowledge.EntityRef `json:"b"`
	ObservationID string              `json:"observation_id"`
}

// Classification is a passthrough classification observation.
type Classification struct {
	ObservationID string          `json:"observation_id"`
	SourceKind    string          `json:"source_kind"`
	SourceRef     string          `json:"source_ref"`
	Value         json.RawMessage `json:"value"`
}

// Fused is the pure fusion result before entity resolution.
type Fused struct {
	Tags            []Tag
	Caption         *Caption
	Mentions        []Mention
	Judgments       []Judgment
	Classifications []Classification
	NSFW            *contentrating.Summary
	// Adopted are the observation IDs the result is built from (never
	// pipeline_readback).
	Adopted []string
}

type tagValue struct {
	Tag            string `json:"tag"`
	Namespace      string `json:"namespace"`
	Action         string `json:"action"`
	Origin         string `json:"origin"`
	CategorySource string `json:"category_source"`
	NormalizedFrom string `json:"normalized_from"`
}

// captionValue is a caption observation's value. Human and API captions
// carry "text"; the vision step records {"caption", "untrusted_text"}
// (internal/modules/vision): both are accepted, "text" first.
type captionValue struct {
	Text    string `json:"text"`
	Caption string `json:"caption"`
}

func (v captionValue) text() string {
	if v.Text != "" {
		return v.Text
	}
	return v.Caption
}

type entityValue struct {
	knowledge.EntityRef
	Action string `json:"action"`
}

type comparisonValue struct {
	Dimension string              `json:"dimension"`
	Verdict   string              `json:"verdict"`
	A         knowledge.EntityRef `json:"a"`
	B         knowledge.EntityRef `json:"b"`
}

func (p Policy) label(ns, tag string) (string, string) {
	key := ns + ":" + tag
	if to, ok := p.Labels[key]; ok {
		ns, tag, _ = strings.Cut(to, ":")
	}
	return ns, tag
}

// latestFirst orders observations newest first (ties by ID).
func latestFirst(obs []Obs) []Obs {
	out := slices.Clone(obs)
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})
	return out
}

// Fuse applies the policy to the active observations of one revision.
// Malformed values are skipped (they were schema-validated on write; a
// value of an unexpected shape never becomes evidence).
func Fuse(obs []Obs, p Policy) Fused {
	type tagAcc struct {
		ns, tag  string
		human    string // latest human action: assert | reject
		humanObs string
		ev       []Evidence
	}
	tags := map[string]*tagAcc{}
	var tagOrder []string
	type mentionAcc struct {
		ref      knowledge.EntityRef
		human    string
		humanObs string
		source   bool
		obs      []string
	}
	mentions := map[string]*mentionAcc{}
	var mentionOrder []string
	var f Fused
	var caption, humanCaption *Caption
	classifications := map[string]Classification{}

	ordered := latestFirst(obs)
	ratingRequests := currentRatingRequests(ordered)
	for _, o := range ordered {
		switch o.Kind {
		case evidence.KindTag, evidence.KindTechnicalTag:
			var v tagValue
			if json.Unmarshal(o.Value, &v) != nil || v.Tag == "" || len(v.Tag) > 256 {
				continue
			}
			if v.Origin == "content_rating" && o.SourceKind == evidence.SourceModel &&
				!currentRatingTag(o, v, ratingRequests) {
				continue
			}
			if v.Namespace == "" {
				v.Namespace = "general"
			}
			ns, tag := p.label(v.Namespace, v.Tag)
			key := ns + "\x00" + tag
			a := tags[key]
			if a == nil {
				a = &tagAcc{ns: ns, tag: tag}
				tags[key] = a
				tagOrder = append(tagOrder, key)
			}
			if o.SourceKind == evidence.SourceHuman {
				if a.human == "" { // newest human observation wins
					a.human, a.humanObs = v.Action, o.ID
					if a.human == "" {
						a.human = "assert"
					}
				}
				continue
			}
			e := Evidence{ObservationID: o.ID, SourceKind: string(o.SourceKind), SourceRef: o.SourceRef,
				ScoreKind: string(o.ScoreKind), RawScore: o.RawScore, Independent: o.SourceKind != evidence.SourcePipelineReadback}
			if v.Origin == "content_rating" && o.SourceKind == evidence.SourceModel {
				// The active-request and category validation above has passed.
				retainRatingProvenance(&e, v)
			}
			switch {
			case !e.Independent:
			case o.SourceKind == evidence.SourceBooru:
				e.Passes = true
			case o.RawScore == nil:
				e.Passes = o.SourceKind == evidence.SourceComputed && p.AcceptComputedUnscored
			default:
				if t, ok := p.Thresholds[o.ScoreKind]; ok {
					e.Passes = t.passes(*o.RawScore)
				}
			}
			a.ev = append(a.ev, e)
		case evidence.KindCaption:
			var v captionValue
			if json.Unmarshal(o.Value, &v) != nil || strings.TrimSpace(v.text()) == "" || len(v.text()) > 4096 {
				continue
			}
			c := &Caption{Text: v.text(), ObservationID: o.ID, SourceKind: string(o.SourceKind), SourceRef: o.SourceRef}
			switch {
			case o.SourceKind == evidence.SourceHuman && humanCaption == nil:
				humanCaption = c
			case (o.SourceKind == evidence.SourceModel || o.SourceKind == evidence.SourceBooru) && caption == nil:
				caption = c
			}
		case evidence.KindEntityCandidate:
			var v entityValue
			if json.Unmarshal(o.Value, &v) != nil || v.EntityRef.Validate() != nil || o.SourceKind == evidence.SourcePipelineReadback {
				continue
			}
			key := refKey(v.EntityRef)
			a := mentions[key]
			if a == nil {
				a = &mentionAcc{ref: v.EntityRef}
				mentions[key] = a
				mentionOrder = append(mentionOrder, key)
			}
			if o.SourceKind == evidence.SourceHuman {
				if a.human == "" {
					a.human, a.humanObs = v.Action, o.ID
					if a.human == "" {
						a.human = "assert"
					}
				}
				continue
			}
			a.source = a.source || o.SourceKind == evidence.SourceBooru
			a.obs = append(a.obs, o.ID)
		case evidence.KindComparison:
			var v comparisonValue
			if json.Unmarshal(o.Value, &v) != nil || v.A.Validate() != nil || v.B.Validate() != nil ||
				refKey(v.A) == refKey(v.B) || o.SourceKind == evidence.SourcePipelineReadback {
				continue
			}
			switch v.Verdict {
			case "likely_same", "likely_different", "inconclusive":
			default:
				continue
			}
			if v.Dimension != "character" && v.Dimension != "work" {
				continue
			}
			f.Judgments = append(f.Judgments, Judgment{Dimension: v.Dimension, Verdict: v.Verdict, A: v.A, B: v.B, ObservationID: o.ID})
		case evidence.KindClassification:
			if o.SourceKind == evidence.SourcePipelineReadback {
				continue
			}
			if _, ok := classifications[o.SourceRef]; !ok { // newest per source
				classifications[o.SourceRef] = Classification{ObservationID: o.ID, SourceKind: string(o.SourceKind),
					SourceRef: o.SourceRef, Value: o.Value}
			}
		}
	}

	adopted := map[string]bool{}
	if s, o := latestIndependentRating(ordered); s != nil {
		f.NSFW = s
		adopted[o.ID] = true
	}
	for _, key := range tagOrder {
		a := tags[key]
		t := Tag{Namespace: a.ns, Tag: a.tag, Evidence: a.ev}
		switch {
		case a.human == "reject":
			t.State = StateRejectedByHuman
		case a.human == "assert":
			t.State = StateHumanConfirmed
		default:
			t.State = StateReadbackOnly
			for _, e := range a.ev {
				if !e.Independent {
					continue
				}
				switch {
				case e.SourceKind == string(evidence.SourceBooru):
					t.State = StateBooruSource
				case e.Passes && t.State != StateBooruSource:
					t.State = StateAcceptedByPolicy
				case t.State == StateReadbackOnly:
					t.State = StateCandidate
				}
			}
			if t.State == StateCandidate && p.RetrieveModelUnscored {
				for _, e := range a.ev {
					if e.Independent && e.SourceKind == string(evidence.SourceModel) && e.RawScore == nil {
						t.State = StateModelUnscored
						break
					}
				}
			}
		}
		if a.humanObs != "" {
			adopted[a.humanObs] = true
		}
		if adoptedState(t.State) {
			for _, e := range a.ev {
				if e.Independent && (e.Passes || t.State == StateHumanConfirmed) {
					adopted[e.ObservationID] = true
				}
			}
		}
		if t.Evidence == nil {
			t.Evidence = []Evidence{}
		}
		f.Tags = append(f.Tags, t)
	}
	if humanCaption != nil {
		f.Caption = humanCaption
	} else {
		f.Caption = caption
	}
	if f.Caption != nil {
		adopted[f.Caption.ObservationID] = true
	}
	for _, key := range mentionOrder {
		a := mentions[key]
		m := Mention{Ref: a.ref, ObservationIDs: slices.Clone(a.obs)}
		switch {
		case a.human == "reject":
			m.State = StateRejectedByHuman
		case a.human == "assert":
			m.State = StateHumanConfirmed
		case a.source:
			m.State = StateBooruSource
		default:
			m.State = StateCandidate
		}
		if a.humanObs != "" {
			m.ObservationIDs = append(m.ObservationIDs, a.humanObs)
		}
		if m.State != StateRejectedByHuman {
			for _, id := range a.obs {
				adopted[id] = true
			}
		}
		if a.humanObs != "" {
			adopted[a.humanObs] = true
		}
		if len(m.ObservationIDs) > 0 {
			slices.Sort(m.ObservationIDs)
			f.Mentions = append(f.Mentions, m)
		}
	}
	for _, j := range f.Judgments {
		adopted[j.ObservationID] = true
	}
	srcs := make([]string, 0, len(classifications))
	for k := range classifications {
		srcs = append(srcs, k)
	}
	slices.Sort(srcs)
	for _, k := range srcs {
		f.Classifications = append(f.Classifications, classifications[k])
		adopted[classifications[k].ObservationID] = true
	}
	sort.Slice(f.Tags, func(i, j int) bool {
		if f.Tags[i].Namespace != f.Tags[j].Namespace {
			return f.Tags[i].Namespace < f.Tags[j].Namespace
		}
		return f.Tags[i].Tag < f.Tags[j].Tag
	})
	sort.Slice(f.Mentions, func(i, j int) bool { return refKey(f.Mentions[i].Ref) < refKey(f.Mentions[j].Ref) })
	sort.Slice(f.Judgments, func(i, j int) bool { return f.Judgments[i].ObservationID < f.Judgments[j].ObservationID })
	for _, t := range f.Tags {
		slices.SortFunc(t.Evidence, func(a, b Evidence) int { return strings.Compare(a.ObservationID, b.ObservationID) })
	}
	for id := range adopted {
		f.Adopted = append(f.Adopted, id)
	}
	slices.Sort(f.Adopted)
	return f
}

func refKey(r knowledge.EntityRef) string {
	return r.EntityType + "\x00" + r.Namespace + "\x00" + r.Name + "\x00" + r.AnonymousKey
}

// Entity is a resolved mention in snapshot content.
type Entity struct {
	NodeID         string              `json:"node_id,omitempty"`
	Ref            knowledge.EntityRef `json:"ref"`
	State          string              `json:"state"`
	ObservationIDs []string            `json:"observation_ids"`
	// Ambiguous lists the candidate nodes when the alias matched several
	// entities (no edge is created; a human decides).
	Ambiguous []string `json:"ambiguous,omitempty"`
}

// Content is the canonical snapshot content (policy version excluded).
type Content struct {
	Tags            []Tag            `json:"tags"`
	TagCandidates   []Tag            `json:"tag_candidates"`
	Suppressed      []Tag            `json:"suppressed_tags"`
	Caption         *Caption         `json:"caption,omitempty"`
	Entities        []Entity         `json:"entities"`
	Judgments       []Judgment       `json:"entity_judgments"`
	Classifications []Classification `json:"classifications"`
	NSFW            *contentrating.Metadata `json:"nsfw,omitempty"`
}

// BuildContent splits fused tags into adopted, candidate and suppressed
// lists and attaches resolved entities.
func BuildContent(f Fused, entities []Entity) Content {
	c := Content{Tags: []Tag{}, TagCandidates: []Tag{}, Suppressed: []Tag{}, Caption: f.Caption, Entities: entities,
		Judgments: f.Judgments, Classifications: f.Classifications}
	for _, t := range f.Tags {
		switch {
		case adoptedState(t.State):
			c.Tags = append(c.Tags, t)
		case t.State == StateRejectedByHuman:
			c.Suppressed = append(c.Suppressed, t)
		default:
			c.TagCandidates = append(c.TagCandidates, t)
		}
	}
	if c.Entities == nil {
		c.Entities = []Entity{}
	}
	if c.Judgments == nil {
		c.Judgments = []Judgment{}
	}
	if c.Classifications == nil {
		c.Classifications = []Classification{}
	}
	rating := f.NSFW
	if rating == nil {
		// Keep the legacy projection until a dedicated rating is available.
		for _, classification := range c.Classifications {
			if classification.SourceKind != string(evidence.SourceModel) {
				continue
			}
			rating = contentrating.Prefer(rating, contentrating.FromClassification(classification.Value))
		}
	}
	if rating != nil {
		metadata := contentrating.NewMetadata(*rating, projectedRatingCategories(c))
		c.NSFW = &metadata
	}
	return c
}

// RelationFor maps an entity type to the image->entity relation.
func RelationFor(entityType string) string {
	switch entityType {
	case "work":
		return "appears_in"
	case "artist":
		return "created_by"
	case "style":
		return "has_style"
	}
	return "depicts"
}
