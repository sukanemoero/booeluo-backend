package mock

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func embed(t *testing.T, p jobs.Profile, data string) []float32 {
	t.Helper()
	e, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.Embed(context.Background(), []byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestProfilePinned(t *testing.T) {
	p := Profile()
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if p.ID != jobs.P0EmbeddingProfileID || p.Dimension != Dimension || p.Capability != jobs.CapabilityEmbedding {
		t.Fatalf("profile = %+v", p)
	}
}

func TestDeterministicAndValid(t *testing.T) {
	a := embed(t, Profile(), "fixture bytes")
	b := embed(t, Profile(), "fixture bytes")
	if !slices.Equal(a, b) {
		t.Fatalf("same bytes and profile gave different vectors:\n%v\n%v", a, b)
	}
	if err := jobs.ValidateVector(a, Dimension); err != nil {
		t.Fatal(err)
	}
	var norm float64
	for _, x := range a {
		if x == 0 || math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			t.Fatalf("component %v", x)
		}
		norm += float64(x) * float64(x)
	}
	if math.Abs(norm-1) > 1e-5 {
		t.Fatalf("norm^2 = %v, want unit length", norm)
	}
}

// Golden vector: the algorithm is versioned; an accidental change must be
// caught because stored embeddings would silently stop matching reruns.
func TestGoldenVector(t *testing.T) {
	got := embed(t, Profile(), "booeluo")
	again := embed(t, Profile(), "booeluo")
	if !slices.Equal(got, again) {
		t.Fatal("not deterministic")
	}
	want := goldenBooeluo
	if !slices.Equal(got, want) {
		t.Fatalf("golden vector changed:\n got %#v\nwant %#v", got, want)
	}
}

func TestDifferentInputsAndProfilesDiffer(t *testing.T) {
	base := embed(t, Profile(), "fixture bytes")
	if slices.Equal(base, embed(t, Profile(), "fixture bytez")) {
		t.Fatal("different bytes gave the same vector")
	}
	other := Profile()
	other.ModelRevision = "v2"
	if slices.Equal(base, embed(t, other, "fixture bytes")) {
		t.Fatal("different profile gave the same vector")
	}
	wide := Profile()
	wide.Dimension = 1536
	v := embed(t, wide, "fixture bytes")
	if err := jobs.ValidateVector(v, 1536); err != nil {
		t.Fatal(err)
	}
}

func TestRejectsBadInput(t *testing.T) {
	e, err := New(Profile())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Embed(context.Background(), nil); err == nil {
		t.Fatal("empty input accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.Embed(ctx, []byte("x")); err == nil {
		t.Fatal("canceled context ignored")
	}
	bad := Profile()
	bad.Dimension = 0
	if _, err := New(bad); err == nil {
		t.Fatal("invalid profile accepted")
	}
}

// goldenBooeluo is the mock-embedding-v1 vector of the bytes "booeluo",
// cross-checked with an independent implementation of the documented
// algorithm.
var goldenBooeluo = []float32{0.49815282, 0.47028437, -0.336623, 0.12015482, -0.09929767, -0.32049122, 0.40149096, 0.35938075}
