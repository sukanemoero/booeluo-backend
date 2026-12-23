package retrieval

import (
	"math"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

const (
	a1 = "00000000-0000-4000-8000-0000000000a1"
	a2 = "00000000-0000-4000-8000-0000000000a2"
	a3 = "00000000-0000-4000-8000-0000000000a3"
)

func hit(id, asset, artifact string, d float64, sc vectors.InputScope) vectors.Hit {
	return vectors.Hit{EmbeddingID: id, AssetID: asset, Revision: 1, ArtifactID: artifact, Distance: d, Scope: sc}
}

func TestGroupKeepsOneCandidatePerImageAndRawComponents(t *testing.T) {
	r := ranking{use: knowledge.SpaceUse{Origin: "text", SpaceID: "s", Metric: vectors.Cosine}, hits: []vectors.Hit{
		hit("e1", a1, "", 0.1, vectors.ScopeFull), hit("e2", a1, "", 0.2, vectors.ScopeEnriched),
		hit("e3", a2, "", 0.3, vectors.ScopeFull), hit("e4", a2, a3, 0.4, vectors.ScopeRegion),
	}}
	c := single(r, 10)
	if len(c) != 3 || len(c[0].Components) != 2 || c[0].Components[1].Distance != 0.2 || c[2].ArtifactID != a3 {
		t.Fatalf("%+v", c)
	}
	if c[1].Components[0].Rank != 1 || c[2].Components[0].Rank != 2 || c[0].FusionScore != nil {
		t.Fatalf("ranks %+v", c)
	}
	if got := single(r, 1); len(got) != 1 {
		t.Fatal("top-k bound")
	}
}

func TestFuseUsesRanksNotDistances(t *testing.T) {
	// Text space distances are tiny, image space distances large: an
	// average of raw distances would be meaningless; RRF uses ranks only.
	text := ranking{use: knowledge.SpaceUse{Origin: "text", SpaceID: "t"}, hits: []vectors.Hit{
		hit("t1", a1, "", 0.001, vectors.ScopeFull), hit("t2", a2, "", 0.002, vectors.ScopeFull)}}
	img := ranking{use: knowledge.SpaceUse{Origin: "image", SpaceID: "i"}, hits: []vectors.Hit{
		hit("i1", a2, "", 50, vectors.ScopeFull), hit("i2", a3, "", 60, vectors.ScopeFull)}}
	c := fuse([]ranking{text, img}, 10)
	if len(c) != 3 || c[0].AssetID != a2 {
		t.Fatalf("a2 appears in both rankings and must lead: %+v", c)
	}
	if want := 1/float64(62) + 1/float64(61); math.Abs(*c[0].FusionScore-want) > 1e-12 || len(c[0].Components) != 2 {
		t.Fatalf("fusion %+v", c[0])
	}
	if c[1].AssetID != a1 || c[2].AssetID != a3 {
		t.Fatalf("tie order %+v", c)
	}
	if c[0].Components[0].Distance != 0.002 || c[0].Components[1].Distance != 50 {
		t.Fatal("raw distances must be preserved per component")
	}
}
