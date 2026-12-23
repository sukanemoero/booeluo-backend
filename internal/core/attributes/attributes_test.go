package attributes

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestReduceAndOrientation(t *testing.T) {
	for _, c := range []struct{ w, h, n, d int }{{3000, 2000, 3, 2}, {1920, 1080, 16, 9}, {7, 7, 1, 1}, {100, 300, 1, 3}} {
		if n, d := ReduceAspect(c.w, c.h); n != c.n || d != c.d {
			t.Errorf("%dx%d -> %d:%d", c.w, c.h, n, d)
		}
	}
	if OrientationOf(2, 1) != Landscape || OrientationOf(1, 2) != Portrait || OrientationOf(3, 3) != Square {
		t.Error("orientation")
	}
}

func TestMeasurement(t *testing.T) {
	m := Measurement{Source: content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1,
		StoredSHA256: [32]byte{1}}, AlgorithmVersion: "luma.v1", ExifOrientation: 1, OrientedWidth: 100, OrientedHeight: 300,
		AspectNum: 1, AspectDen: 3, AspectRatio: 1.0 / 3.0, Orientation: Portrait, AlphaMode: AlphaOpaque, OpaqueFraction: 1,
		Color: ColorSRGB, Brightness: &Brightness{Mean: 0.1, Median: 0.1, P05: 0, P95: 0.3, StdDev: 0.05}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	transparent := m
	transparent.AlphaMode, transparent.OpaqueFraction, transparent.Brightness = AlphaExcluded, 0, nil
	if err := transparent.Validate(); err != nil {
		t.Fatalf("fully transparent image rejected: %v", err)
	}
	for name, mut := range map[string]func(m *Measurement){
		"unreduced":          func(m *Measurement) { m.AspectNum, m.AspectDen = 2, 6 },
		"ratio value":        func(m *Measurement) { m.AspectRatio = 0.33 },
		"orientation":        func(m *Measurement) { m.Orientation = Landscape },
		"opaque fraction":    func(m *Measurement) { m.OpaqueFraction = 0.5 },
		"missing brightness": func(m *Measurement) { m.Brightness = nil },
		"out of range":       func(m *Measurement) { m.Brightness = &Brightness{Mean: 1.5} },
		"unordered":          func(m *Measurement) { m.Brightness = &Brightness{Mean: 0.5, Median: 0.5, P05: 0.6, P95: 0.7} },
		"extra not object":   func(m *Measurement) { m.Extra = []byte(`1`) },
	} {
		x := m
		mut(&x)
		if err := x.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s: accepted", name)
		}
	}
	c := Classification{MeasurementID: "00000000-0000-4000-8000-000000000002", PolicyVersion: "brightness.v1",
		Brightness: Dark, Orientation: Portrait, TechnicalTags: []string{"dark", "portrait"}}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.TechnicalTags = []string{"dark", "dark"}
	if err := c.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("duplicate tag accepted")
	}
}
