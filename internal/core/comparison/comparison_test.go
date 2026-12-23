package comparison

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

const (
	o  = "00000000-0000-4000-8000-000000000001"
	c1 = "00000000-0000-4000-8000-000000000002"
	c2 = "00000000-0000-4000-8000-000000000003"
	c3 = "00000000-0000-4000-8000-000000000004"
)

func TestPlanPairsBoundedNoSelfNoDuplicates(t *testing.T) {
	origin := ImageRef{AssetID: o, Revision: 1}
	cands := []Candidate{
		{CandidateID: "x1", Image: ImageRef{AssetID: o, Revision: 1}}, // self
		{CandidateID: "x2", Image: ImageRef{AssetID: c1, Revision: 1}},
		{CandidateID: "x3", Image: ImageRef{AssetID: c1, Revision: 1}}, // duplicate
		{CandidateID: "x4", Image: ImageRef{AssetID: "bad", Revision: 1}},
		{CandidateID: "x5", Image: ImageRef{AssetID: c2, Revision: 2}},
		{CandidateID: "x6", Image: ImageRef{AssetID: c3, Revision: 1}},
	}
	pairs, skipped, err := PlanPairs(origin, cands, 2)
	if err != nil || len(pairs) != 2 || skipped != 4 {
		t.Fatalf("%+v %d %v", pairs, skipped, err)
	}
	if pairs[0].Key != "p01" || pairs[0].B.AssetID != c1 || pairs[1].B.AssetID != c2 || pairs[1].CandidateID != "x5" {
		t.Fatalf("%+v", pairs)
	}
	for _, p := range pairs {
		if p.A != origin {
			t.Fatal("every pair starts at the origin (no candidate-candidate pairs)")
		}
	}
	if _, _, err := PlanPairs(origin, cands, MaxPairs+1); err == nil {
		t.Fatal("pair bound")
	}
}

func j(d Dimension, v Verdict) Judgment { return Judgment{Dimension: d, Verdict: v} }

func TestApplyPolicy(t *testing.T) {
	styleOnly := Result{Character: j(DimCharacter, LikelySame), Work: j(DimWork, LikelySame), Evidence: []Evidence{
		{Dimension: DimCharacter, Relation: Supporting, Cue: "art_style", Image: "both"},
		{Dimension: DimWork, Relation: Supporting, Cue: "background", Image: "both"},
	}}
	p := ApplyPolicy(styleOnly)
	if p.Character.Verdict != Inconclusive || p.Character.Adjustment != "style_or_background_only" || p.Character.ModelVerdict != LikelySame ||
		p.Work.Verdict != Inconclusive || p.Work.Adjustment != "no_work_specific_support" {
		t.Fatalf("%+v", p)
	}
	// Same character via hair does not make the same work.
	charOnly := Result{Character: j(DimCharacter, LikelySame), Work: j(DimWork, LikelySame), Evidence: []Evidence{
		{Dimension: DimCharacter, Relation: Supporting, Cue: "hair", Image: "both"},
		{Dimension: DimWork, Relation: Supporting, Cue: "outfit", Image: "both"},
	}}
	p = ApplyPolicy(charOnly)
	if p.Character.Verdict != LikelySame || p.Work.Verdict != Inconclusive {
		t.Fatalf("%+v", p)
	}
	conflict := Result{Character: j(DimCharacter, LikelySame), Work: j(DimWork, LikelySame), Evidence: []Evidence{
		{Dimension: DimCharacter, Relation: Supporting, Cue: "hair", Image: "both"},
		{Dimension: DimCharacter, Relation: Conflicting, Cue: "eyes", Image: "b"},
		{Dimension: DimWork, Relation: Supporting, Cue: "franchise_marker", Image: "both"},
	}}
	p = ApplyPolicy(conflict)
	if p.Character.Adjustment != "conflicting_evidence" || p.Work.Verdict != LikelySame {
		t.Fatalf("%+v", p)
	}
	diff := ApplyPolicy(Result{Character: j(DimCharacter, LikelyDifferent), Work: j(DimWork, Inconclusive)})
	if diff.Character.Verdict != LikelyDifferent || diff.Character.Adjustment != "" {
		t.Fatalf("%+v", diff)
	}
	if err := ValidateResult(p); err != nil {
		t.Fatal(err)
	}
	bad := p
	bad.Evidence = append(bad.Evidence, Evidence{Dimension: "artist", Relation: Supporting, Cue: "hair", Image: "a"})
	if ValidateResult(bad) == nil {
		t.Fatal("unknown dimension")
	}
}

func TestCleanNote(t *testing.T) {
	n := CleanNote("a\nb\x00c " + strings.Repeat("x", 300))
	if strings.ContainsAny(n, "\n\x00") || len([]rune(n)) != MaxNoteRunes {
		t.Fatalf("%q", n)
	}
}

func TestTransferRequire(t *testing.T) {
	ctx := context.Background()
	if err := transfer.Require(ctx, transfer.Static{o: true, c1: true}, o, c1); err != nil {
		t.Fatal(err)
	}
	if err := transfer.Require(ctx, transfer.Static{o: true}, o, c1); !errors.Is(err, transfer.ErrNotApproved) {
		t.Fatal(err)
	}
	if err := transfer.Require(ctx, nil, o); !errors.Is(err, transfer.ErrNotApproved) {
		t.Fatal("nil checker denies")
	}
}

func TestNormalizeEvidenceDropsRepeatsAndCaps(t *testing.T) {
	hair := Evidence{Dimension: DimCharacter, Relation: Supporting, Cue: "hair", Image: "both", Note: "long white hair"}
	// The live failure: one identical item repeated up to the bound.
	var raw []Evidence
	for range MaxEvidence {
		raw = append(raw, hair)
	}
	out, drop := NormalizeEvidence(raw)
	if len(out) != 1 || out[0] != hair || drop.Duplicates != MaxEvidence-1 || drop.OverCap != 0 {
		t.Fatalf("%+v %+v", out, drop)
	}
	// A different note, relation or image side is a different item.
	other := hair
	other.Note = "white hair"
	side := hair
	side.Image = "a"
	out, drop = NormalizeEvidence([]Evidence{hair, other, side, hair})
	if len(out) != 3 || drop.Duplicates != 1 || drop.Total() != 1 {
		t.Fatalf("%+v %+v", out, drop)
	}
	// Distinct items beyond the per-dimension cap are dropped in model
	// order; the other dimension keeps its own budget.
	raw = nil
	for i := range 9 {
		raw = append(raw, Evidence{Dimension: DimCharacter, Relation: Unobservable, Cue: "eyes", Image: "a", Note: string(rune('a' + i))})
	}
	work := Evidence{Dimension: DimWork, Relation: Supporting, Cue: "franchise_marker", Image: "both", Note: "logo"}
	raw = append(raw, work, work)
	out, drop = NormalizeEvidence(raw)
	if len(out) != MaxEvidencePerDimension+1 || drop.OverCap != 3 || drop.Duplicates != 1 || out[0].Note != "a" ||
		out[MaxEvidencePerDimension-1].Note != "f" || out[MaxEvidencePerDimension] != work {
		t.Fatalf("%+v %+v", out, drop)
	}
	if err := ValidateResult(Result{Character: Judgment{Dimension: DimCharacter, Verdict: Inconclusive},
		Work: Judgment{Dimension: DimWork, Verdict: Inconclusive}, Evidence: out, Dropped: drop}); err != nil {
		t.Fatal(err)
	}
}

func TestNormalizeEvidenceKeepsPolicyDecidingItems(t *testing.T) {
	// Seven weak character items come first; the strong supporting and
	// conflicting items at the end must survive the cap so the policy
	// decides as on the full list.
	var raw []Evidence
	for i := range 7 {
		raw = append(raw, Evidence{Dimension: DimCharacter, Relation: Supporting, Cue: "art_style", Image: "both", Note: string(rune('a' + i))})
	}
	sup := Evidence{Dimension: DimCharacter, Relation: Supporting, Cue: "hair", Image: "both", Note: "same hair"}
	con := Evidence{Dimension: DimCharacter, Relation: Conflicting, Cue: "eyes", Image: "b", Note: "different eyes"}
	raw = append(raw, sup, con)
	res := Result{Character: Judgment{Dimension: DimCharacter, Verdict: LikelySame},
		Work: Judgment{Dimension: DimWork, Verdict: Inconclusive}, Evidence: raw}
	full := ApplyPolicy(res)
	out, drop := NormalizeEvidence(raw)
	if len(out) != MaxEvidencePerDimension || drop.OverCap != 3 {
		t.Fatalf("%+v %+v", out, drop)
	}
	if !slicesContains(out, sup) || !slicesContains(out, con) {
		t.Fatalf("policy-deciding items dropped: %+v", out)
	}
	// Kept items stay in model order.
	if out[len(out)-2] != sup || out[len(out)-1] != con {
		t.Fatalf("order %+v", out)
	}
	res.Evidence = out
	norm := ApplyPolicy(res)
	if norm.Character != full.Character || full.Character.Adjustment != "conflicting_evidence" {
		t.Fatalf("full %+v normalized %+v", full.Character, norm.Character)
	}
	// Work: a work-cue supporting item survives behind weak items.
	raw = nil
	for i := range 8 {
		raw = append(raw, Evidence{Dimension: DimWork, Relation: Supporting, Cue: "background", Image: "both", Note: string(rune('a' + i))})
	}
	logo := Evidence{Dimension: DimWork, Relation: Supporting, Cue: "text_or_logo", Image: "both", Note: "same logo"}
	raw = append(raw, logo)
	out, _ = NormalizeEvidence(raw)
	res = Result{Character: Judgment{Dimension: DimCharacter, Verdict: Inconclusive},
		Work: Judgment{Dimension: DimWork, Verdict: LikelySame}, Evidence: out}
	if !slicesContains(out, logo) || ApplyPolicy(res).Work.Verdict != LikelySame {
		t.Fatalf("%+v", out)
	}
}

func slicesContains(s []Evidence, e Evidence) bool {
	for _, x := range s {
		if x == e {
			return true
		}
	}
	return false
}

// Regression (live round 2, fx3 vs fx4/fx5): the model said work
// likely_different (0.9) with only character evidence (hair, eyes,
// accessory). A different character does not establish a different work.
func TestWorkLikelyDifferentNeedsWorkSpecificConflict(t *testing.T) {
	charOnly := Result{Character: j(DimCharacter, LikelyDifferent), Work: j(DimWork, LikelyDifferent), Evidence: []Evidence{
		{Dimension: DimCharacter, Relation: Conflicting, Cue: "hair", Image: "both"},
		{Dimension: DimCharacter, Relation: Conflicting, Cue: "eyes", Image: "both"},
		{Dimension: DimWork, Relation: Conflicting, Cue: "art_style", Image: "both"},
	}}
	p := ApplyPolicy(charOnly)
	if p.Character.Verdict != LikelyDifferent || p.Work.Verdict != Inconclusive ||
		p.Work.Adjustment != "no_work_specific_conflict" || p.Work.ModelVerdict != LikelyDifferent {
		t.Fatalf("%+v", p)
	}
	logo := charOnly
	logo.Evidence = append(append([]Evidence(nil), charOnly.Evidence...),
		Evidence{Dimension: DimWork, Relation: Conflicting, Cue: "franchise_marker", Image: "both"})
	if p := ApplyPolicy(logo); p.Work.Verdict != LikelyDifferent || p.Work.Adjustment != "" {
		t.Fatalf("%+v", p)
	}
	// The deciding work-cue conflict survives the evidence cap.
	var raw []Evidence
	for i := range 8 {
		raw = append(raw, Evidence{Dimension: DimWork, Relation: Conflicting, Cue: "outfit", Image: "both", Note: string(rune('a' + i))})
	}
	marker := Evidence{Dimension: DimWork, Relation: Conflicting, Cue: "text_or_logo", Image: "both", Note: "different logo"}
	raw = append(raw, marker)
	out, _ := NormalizeEvidence(raw)
	res := Result{Character: j(DimCharacter, Inconclusive), Work: j(DimWork, LikelyDifferent), Evidence: out}
	if !slicesContains(out, marker) || ApplyPolicy(res).Work.Verdict != LikelyDifferent {
		t.Fatalf("%+v", out)
	}
}
