package semantic

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

var (
	subject = content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	t0      = time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	seq     int
)

func ob(kind evidence.Kind, src evidence.SourceKind, ref string, value any, sk evidence.ScoreKind, score *float64) Obs {
	seq++
	raw, _ := json.Marshal(value)
	return Obs{Observation: evidence.Observation{ID: fmt.Sprintf("00000000-0000-4000-8000-%012d", seq), Subject: subject,
		Kind: kind, SourceKind: src, SourceRef: ref, Value: raw, ScoreKind: sk, RawScore: score}, CreatedAt: t0.Add(time.Duration(seq) * time.Second)}
}

func f(x float64) *float64 { return &x }

func policy() Policy {
	return Policy{Version: "fusion.v1", AcceptComputedUnscored: true, Thresholds: map[evidence.ScoreKind]Threshold{
		evidence.ScoreModelConfidence:   {Value: 0.7},
		evidence.ScoreTaggerProbability: {Value: 0.35},
	}}
}

func tagState(t *testing.T, fu Fused, ns, tag string) Tag {
	t.Helper()
	for _, x := range fu.Tags {
		if x.Namespace == ns && x.Tag == tag {
			return x
		}
	}
	t.Fatalf("tag %s:%s missing in %+v", ns, tag, fu.Tags)
	return Tag{}
}

func TestFuseKeepsScoreKindsSeparate(t *testing.T) {
	// A VLM confidence of 0.6 (below 0.7) and a tagger probability of 0.3
	// (below 0.35) must not be averaged or summed into an acceptance.
	obs := []Obs{
		ob(evidence.KindTag, evidence.SourceModel, "vlm-a", map[string]string{"tag": "cat"}, evidence.ScoreModelConfidence, f(0.6)),
		ob(evidence.KindTag, evidence.SourceModel, "tagger-b", map[string]string{"tag": "cat"}, evidence.ScoreTaggerProbability, f(0.3)),
		// An unknown-kind score (no threshold) never adopts by itself.
		ob(evidence.KindTag, evidence.SourceModel, "rr", map[string]string{"tag": "dog"}, evidence.ScoreRerankRelevance, f(99)),
		// One passing kind adopts.
		ob(evidence.KindTag, evidence.SourceModel, "tagger-b", map[string]string{"tag": "sky"}, evidence.ScoreTaggerProbability, f(0.4)),
	}
	fu := Fuse(obs, policy())
	cat := tagState(t, fu, "general", "cat")
	if cat.State != StateCandidate || len(cat.Evidence) != 2 {
		t.Fatalf("cat %+v", cat)
	}
	for _, e := range cat.Evidence {
		if e.Passes || e.RawScore == nil {
			t.Fatalf("evidence %+v", e)
		}
	}
	if tagState(t, fu, "general", "dog").State != StateCandidate {
		t.Fatal("unthresholded score kind adopted a tag")
	}
	if tagState(t, fu, "general", "sky").State != StateAcceptedByPolicy {
		t.Fatal("passing tagger score not adopted")
	}
	// Only the passing evidence is adopted.
	if len(fu.Adopted) != 1 || fu.Adopted[0] != obs[3].ID {
		t.Fatalf("adopted %v", fu.Adopted)
	}
}

func TestFuseReadbackIsNotIndependentEvidence(t *testing.T) {
	obs := []Obs{
		ob(evidence.KindTag, evidence.SourcePipelineReadback, "booru:readback", map[string]string{"tag": "cat"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourcePipelineReadback, "booru:readback", map[string]string{"tag": "sky"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceModel, "vlm-a", map[string]string{"tag": "sky"}, evidence.ScoreModelConfidence, f(0.8)),
		ob(evidence.KindTag, evidence.SourceBooru, "booru:source", map[string]string{"tag": "artist_x", "namespace": "artist"}, evidence.ScoreNone, nil),
	}
	fu := Fuse(obs, policy())
	cat := tagState(t, fu, "general", "cat")
	if cat.State != StateReadbackOnly || cat.Evidence[0].Independent {
		t.Fatalf("readback-only tag %+v", cat)
	}
	sky := tagState(t, fu, "general", "sky")
	if sky.State != StateAcceptedByPolicy {
		t.Fatalf("sky %+v", sky)
	}
	if tagState(t, fu, "artist", "artist_x").State != StateBooruSource {
		t.Fatal("booru source tag")
	}
	for _, id := range fu.Adopted {
		if id == obs[0].ID || id == obs[1].ID {
			t.Fatal("a readback observation was adopted")
		}
	}
	c := BuildContent(fu, nil)
	if len(c.Tags) != 2 || len(c.TagCandidates) != 1 || c.TagCandidates[0].Tag != "cat" {
		t.Fatalf("content %+v", c)
	}
}

func TestFuseHumanCorrectionsPrevail(t *testing.T) {
	obs := []Obs{
		ob(evidence.KindTag, evidence.SourceModel, "vlm-a", map[string]string{"tag": "cat"}, evidence.ScoreModelConfidence, f(0.99)),
		ob(evidence.KindTag, evidence.SourceHuman, "principal:owner", map[string]string{"tag": "cat", "action": "reject"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceModel, "vlm-a", map[string]string{"tag": "fox"}, evidence.ScoreModelConfidence, f(0.1)),
		ob(evidence.KindTag, evidence.SourceHuman, "principal:owner", map[string]string{"tag": "fox", "action": "assert"}, evidence.ScoreNone, nil),
		ob(evidence.KindCaption, evidence.SourceModel, "vlm-a", map[string]string{"text": "a model caption"}, evidence.ScoreNone, nil),
		ob(evidence.KindCaption, evidence.SourceHuman, "principal:owner", map[string]string{"text": "the human caption"}, evidence.ScoreNone, nil),
		ob(evidence.KindCaption, evidence.SourceModel, "vlm-a", map[string]string{"text": "a newer model caption"}, evidence.ScoreNone, nil),
	}
	fu := Fuse(obs, policy())
	if s := tagState(t, fu, "general", "cat").State; s != StateRejectedByHuman {
		t.Fatalf("cat %s", s)
	}
	if s := tagState(t, fu, "general", "fox").State; s != StateHumanConfirmed {
		t.Fatalf("fox %s", s)
	}
	if fu.Caption == nil || fu.Caption.Text != "the human caption" || fu.Caption.SourceKind != "human" {
		t.Fatalf("caption %+v", fu.Caption)
	}
	c := BuildContent(fu, nil)
	if len(c.Suppressed) != 1 || c.Suppressed[0].Tag != "cat" || len(c.Tags) != 1 || c.Tags[0].Tag != "fox" {
		t.Fatalf("content %+v", c)
	}
	// The latest human action wins: a later assert overrides the reject.
	obs = append(obs, ob(evidence.KindTag, evidence.SourceHuman, "principal:owner", map[string]string{"tag": "cat", "action": "assert"}, evidence.ScoreNone, nil))
	if s := tagState(t, Fuse(obs, policy()), "general", "cat").State; s != StateHumanConfirmed {
		t.Fatalf("latest human action: %s", s)
	}
}

func TestFuseLabelsAndPolicyChangeOnlyAffectsThreshold(t *testing.T) {
	obs := []Obs{
		ob(evidence.KindTechnicalTag, evidence.SourceComputed, "attributes.v1", map[string]string{"tag": "dark", "namespace": "technical"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceModel, "tagger-b", map[string]string{"tag": "sky"}, evidence.ScoreTaggerProbability, f(0.5)),
	}
	p := policy()
	before, _ := json.Marshal(BuildContent(Fuse(obs, p), nil))
	p.Version = "fusion.v2"
	same, _ := json.Marshal(BuildContent(Fuse(obs, p), nil))
	if string(before) != string(same) {
		t.Fatal("a version bump alone changed the content")
	}
	p.Labels = map[string]string{"technical:dark": "technical:dark_image"}
	fu := Fuse(obs, p)
	if tagState(t, fu, "technical", "dark_image").State != StateAcceptedByPolicy {
		t.Fatal("label rename")
	}
	p.Thresholds[evidence.ScoreTaggerProbability] = Threshold{Value: 0.6}
	if tagState(t, Fuse(obs, p), "general", "sky").State != StateCandidate {
		t.Fatal("threshold change")
	}
}

func TestFuseEntitiesAndJudgments(t *testing.T) {
	a := knowledge.EntityRef{EntityType: "character", Namespace: "work:alpha", Name: "Aki"}
	b := knowledge.EntityRef{EntityType: "character", Namespace: "work:beta", Name: "Aki"}
	anon := knowledge.EntityRef{EntityType: "character", Namespace: "anonymous", AnonymousKey: "cluster-7"}
	obs := []Obs{
		ob(evidence.KindEntityCandidate, evidence.SourceModel, "vlm-a", a, evidence.ScoreModelConfidence, f(0.5)),
		ob(evidence.KindEntityCandidate, evidence.SourceModel, "vlm-a", anon, evidence.ScoreNone, nil),
		ob(evidence.KindEntityCandidate, evidence.SourcePipelineReadback, "booru", b, evidence.ScoreNone, nil),
		ob(evidence.KindComparison, evidence.SourceModel, "cmp", map[string]any{"dimension": "character", "verdict": "likely_same", "a": a, "b": anon}, evidence.ScoreNone, nil),
		ob(evidence.KindComparison, evidence.SourceModel, "cmp", map[string]any{"dimension": "work", "verdict": "bogus", "a": a, "b": b}, evidence.ScoreNone, nil),
		ob(evidence.KindEntityCandidate, evidence.SourceHuman, "principal:owner", map[string]any{"entity_type": "character", "namespace": "anonymous", "anonymous_key": "cluster-7", "action": "reject"}, evidence.ScoreNone, nil),
	}
	fu := Fuse(obs, policy())
	if len(fu.Mentions) != 2 {
		t.Fatalf("mentions %+v (readback mention must be ignored)", fu.Mentions)
	}
	for _, m := range fu.Mentions {
		switch m.Ref.Anonymous() {
		case true:
			if m.State != StateRejectedByHuman {
				t.Fatalf("anon %+v", m)
			}
		default:
			if m.State != StateCandidate || m.Ref.Namespace != "work:alpha" {
				t.Fatalf("named %+v", m)
			}
		}
	}
	if len(fu.Judgments) != 1 || fu.Judgments[0].Verdict != "likely_same" {
		t.Fatalf("judgments %+v", fu.Judgments)
	}
}

func TestPolicyValidate(t *testing.T) {
	bad := []Policy{
		{Version: ""},
		{Version: "v1", Thresholds: map[evidence.ScoreKind]Threshold{"bogus": {}}},
		{Version: "v1", Thresholds: map[evidence.ScoreKind]Threshold{evidence.ScoreNone: {}}},
		{Version: "v1", Labels: map[string]string{"dark": "x:y"}},
	}
	for _, p := range bad {
		if p.Validate() == nil {
			t.Errorf("%+v accepted", p)
		}
	}
	if err := policy().Validate(); err != nil {
		t.Fatal(err)
	}
}

// The vision step's caption value ({"caption", "untrusted_text"}) is
// adopted like a "text" caption (C1 smoke finding).
func TestFuseVisionCaptionValue(t *testing.T) {
	obs := []Obs{ob(evidence.KindCaption, evidence.SourceModel, "or-qwen4-vision-v1",
		map[string]any{"caption": "a red square", "untrusted_text": true}, evidence.ScoreNone, nil)}
	fu := Fuse(obs, policy())
	if fu.Caption == nil || fu.Caption.Text != "a red square" {
		t.Fatalf("caption %+v", fu.Caption)
	}
}

// TestFuseModelUnscoredForRetrievalOnly: unscored vision tags are labeled
// model_unscored candidates (retrieval/rerank text) under a policy that
// allows it, and are never adopted (writeback/identity) nor listed in
// Adopted; computed technical tags are adopted.
func TestFuseModelUnscoredForRetrievalOnly(t *testing.T) {
	obs := []Obs{
		ob(evidence.KindTag, evidence.SourceModel, "or-qwen4-vision-v1", map[string]string{"tag": "hill", "namespace": "general", "origin": "vision"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceModel, "tagger-b", map[string]string{"tag": "cat"}, evidence.ScoreTaggerProbability, f(0.1)),
		ob(evidence.KindTechnicalTag, evidence.SourceComputed, "attributes-policy.v1", map[string]any{"tag": "tech_landscape", "namespace": "technical"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourcePipelineReadback, "booru", map[string]string{"tag": "sea"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceModel, "or-qwen4-vision-v1", map[string]string{"tag": "sky"}, evidence.ScoreNone, nil),
		ob(evidence.KindTag, evidence.SourceHuman, "alice", map[string]string{"tag": "sky", "action": "reject"}, evidence.ScoreNone, nil),
	}
	p := DefaultPolicy()
	fu := Fuse(obs, p)
	if s := tagState(t, fu, "general", "hill").State; s != StateModelUnscored || !RetrievalState(s) || adoptedState(s) {
		t.Fatalf("hill state %s", s)
	}
	if tagState(t, fu, "general", "cat").State != StateCandidate {
		t.Fatal("scored below-threshold model tag must stay a plain candidate")
	}
	if tagState(t, fu, "technical", "tech_landscape").State != StateAcceptedByPolicy {
		t.Fatal("computed technical tag not adopted")
	}
	if tagState(t, fu, "general", "sea").State != StateReadbackOnly {
		t.Fatal("readback-only tag must not become model_unscored")
	}
	if tagState(t, fu, "general", "sky").State != StateRejectedByHuman {
		t.Fatal("human reject must win over model_unscored")
	}
	for _, id := range fu.Adopted {
		if id == obs[0].ID || id == obs[4].ID {
			t.Fatalf("unscored model tag adopted: %v", fu.Adopted)
		}
	}
	c := BuildContent(fu, nil)
	for _, x := range c.Tags {
		if x.State == StateModelUnscored {
			t.Fatal("model_unscored tag in adopted tags")
		}
	}
	found := false
	for _, x := range c.TagCandidates {
		found = found || (x.Tag == "hill" && x.State == StateModelUnscored)
	}
	if !found {
		t.Fatalf("hill missing from candidates: %+v", c.TagCandidates)
	}
	// Without the policy flag the same tag is a plain candidate.
	p.RetrieveModelUnscored = false
	if tagState(t, Fuse(obs, p), "general", "hill").State != StateCandidate {
		t.Fatal("flag off")
	}
}
