package evidence

import (
	"errors"
	"math"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func subject() content.RevisionRef {
	return content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
}

func TestObservation(t *testing.T) {
	score := 0.7
	o := Observation{Subject: subject(), Kind: KindTag, SourceKind: SourceModel, SourceRef: "vision-v1",
		Value: []byte(`{"tag":"cat"}`), ScoreKind: ScoreModelConfidence, RawScore: &score}
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	nan := math.NaN()
	for name, mut := range map[string]func(o *Observation){
		"score without kind": func(o *Observation) { o.ScoreKind = ScoreNone },
		"kind without score": func(o *Observation) { o.RawScore = nil },
		"nan":                func(o *Observation) { o.RawScore = &nan },
		"value not object":   func(o *Observation) { o.Value = []byte(`"cat"`) },
		"no value":           func(o *Observation) { o.Value = nil },
		"unknown source":     func(o *Observation) { o.SourceKind = "llm" },
	} {
		x := o
		mut(&x)
		if err := x.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := (Link{Relation: Conflicting, RefKind: RefObservation, RefID: "x"}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (Link{Relation: "maybe", RefKind: RefObservation, RefID: "x"}).Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("unknown relation accepted")
	}
}

func TestSnapshot(t *testing.T) {
	a, b := "00000000-0000-4000-8000-0000000000d1", "00000000-0000-4000-8000-0000000000d2"
	s := Snapshot{Subject: subject(), Version: 1, PolicyVersion: "fusion.v1", ObservationIDs: []string{a, b},
		Content: []byte(`{"tags":["cat"]}`)}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	r := s
	r.ObservationIDs = []string{b, a}
	if s.InputDigest() != r.InputDigest() {
		t.Error("digest depends on observation order")
	}
	r.PolicyVersion = "fusion.v2"
	if s.InputDigest() == r.InputDigest() {
		t.Error("digest ignores the policy")
	}
	s.Version = 2
	if err := s.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Error("version 2 without previous snapshot accepted")
	}
}
