package events

import (
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestEvent(t *testing.T) {
	e := Event{Stream: StreamAssets, Type: "attributes.measured", SubjectKind: SubjectAsset,
		SubjectID: "00000000-0000-4000-8000-000000000001", Payload: []byte(`{"revision":1}`)}
	if err := e.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(e *Event){
		"stream":  func(e *Event) { e.Stream = "Assets" },
		"type":    func(e *Event) { e.Type = "Attributes" },
		"subject": func(e *Event) { e.SubjectKind = "image" },
		"job":     func(e *Event) { e.JobID = "nope" },
		"payload": func(e *Event) { e.Payload = []byte(`[]`) },
	} {
		x := e
		mut(&x)
		if err := x.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s: accepted", name)
		}
	}
}
