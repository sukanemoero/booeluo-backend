package content

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const uuid1 = "00000000-0000-4000-8000-000000000001"

func ref() RevisionRef {
	return RevisionRef{AssetID: uuid1, Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
}

func TestArtifact(t *testing.T) {
	a := Artifact{Source: ref(), PreprocessProfile: "region-crop.v1", RegionKey: "r0001",
		Transform: Transform{SourceWidth: 100, SourceHeight: 50, ExifOrientation: 6, Crop: &Rect{X: 10, Y: 10, W: 20, H: 20},
			PaddingPx: 2, OutputWidth: 224, OutputHeight: 224},
		Synthetic: true, MediaType: "image/png", SHA256: [32]byte{2}, Size: 10, StorageRef: "artifacts/a.png"}
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
	b := a
	b.RegionKey = "r0002"
	if a.InputKey() == b.InputKey() {
		t.Error("input key ignores the region")
	}
	for name, mut := range map[string]func(a *Artifact){
		"crop outside":    func(a *Artifact) { a.Transform.Crop = &Rect{X: 90, Y: 0, W: 20, H: 10} },
		"padding no crop": func(a *Artifact) { a.Transform.Crop = nil },
		"orientation":     func(a *Artifact) { a.Transform.ExifOrientation = 9 },
		"media":           func(a *Artifact) { a.MediaType = "image/gif" },
		"abs path":        func(a *Artifact) { a.StorageRef = "/etc/x" },
		"no digest":       func(a *Artifact) { a.Source.StoredSHA256 = [32]byte{} },
		"region key":      func(a *Artifact) { a.RegionKey = "R 1" },
	} {
		x := a
		if x.Transform.Crop != nil {
			c := *x.Transform.Crop
			x.Transform.Crop = &c
		}
		mut(&x)
		if err := x.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s: accepted", name)
		}
	}
	p := PreprocessProfile{ID: "whole.v1", Kind: KindWhole, AlgorithmVersion: "lanczos.v1", Params: []byte(`{"long_edge":1024}`)}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	p.Params = []byte(`[1]`)
	if err := p.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("non-object params accepted")
	}
}
