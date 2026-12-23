package graph

import (
	"math"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

func TestPCA2DDeterministicAndDegenerate(t *testing.T) {
	vs := []knowledge.SpaceVector{
		{Vector: []float32{1, 0, 0, 0}}, {Vector: []float32{2, 0.1, 0, 0}}, {Vector: []float32{3, -0.1, 0, 0}},
		{Vector: []float32{4, 0.2, 0, 0}}, {Vector: []float32{5, 0, 0, 0}},
	}
	a, ok := PCA2D(vs)
	if !ok {
		t.Fatal("no projection")
	}
	b, _ := PCA2D(vs)
	for i := range a {
		if a[i] != b[i] {
			t.Fatal("not deterministic")
		}
	}
	// The first axis follows the dominant direction (x) in order.
	for i := 1; i < len(a); i++ {
		if a[i][0] <= a[i-1][0] {
			t.Fatalf("first component order %v", a)
		}
	}
	for _, p := range a {
		if math.IsNaN(p[0]) || math.IsNaN(p[1]) {
			t.Fatal("NaN")
		}
	}
	same := []knowledge.SpaceVector{{Vector: []float32{1, 1}}, {Vector: []float32{1, 1}}, {Vector: []float32{1, 1}}}
	if _, ok := PCA2D(same); ok {
		t.Fatal("zero-variance data produced a projection")
	}
}
