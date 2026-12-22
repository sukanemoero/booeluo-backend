package messaging

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const (
	msgID   = "0b6f0b1e-7c8a-4a8e-9d0e-2f1f6b0d9a01"
	jobID   = "1b6f0b1e-7c8a-4a8e-9d0e-2f1f6b0d9a02"
	stepID  = "2b6f0b1e-7c8a-4a8e-9d0e-2f1f6b0d9a03"
	assetID = "3b6f0b1e-7c8a-4a8e-9d0e-2f1f6b0d9a04"
	traceID = "4b6f0b1e-7c8a-4a8e-9d0e-2f1f6b0d9a05"
)

func dispatch() jobs.Dispatch {
	return jobs.Dispatch{MessageID: msgID, JobID: jobID, StepID: stepID, StepName: "embedding",
		AssetID: assetID, AssetRevision: 1, ProfileID: "mock-embedding-v1", DispatchGeneration: 1}
}

func validJSON(t *testing.T) []byte {
	t.Helper()
	env, err := NewDispatch(dispatch(), traceID)
	if err != nil {
		t.Fatal(err)
	}
	b, err := env.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDispatchRoundTrip(t *testing.T) {
	b := validJSON(t)
	want := `{"schema_version":1,"message_id":"` + msgID + `","job_id":"` + jobID + `","step_id":"` + stepID +
		`","asset_id":"` + assetID + `","asset_revision":1,"dispatch_generation":1,"step":"embedding","profile_id":"mock-embedding-v1","trace_id":"` + traceID + `"}`
	if string(b) != want {
		t.Fatalf("encoded = %s\nwant      %s", b, want)
	}
	d, err := DecodeDispatch("imagegraph.jobs.embedding", b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if d.MessageID != msgID || d.DispatchGeneration != 1 || d.Subject() != "imagegraph.jobs.embedding" || d.TraceID != traceID {
		t.Fatalf("decoded = %+v", d)
	}
}

func TestNewDispatchGeneratesTraceID(t *testing.T) {
	a, err := NewDispatch(dispatch(), "")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewDispatch(dispatch(), "")
	if !ValidUUID(a.TraceID) || a.TraceID == b.TraceID {
		t.Fatalf("trace ids %q %q", a.TraceID, b.TraceID)
	}
	bad := dispatch()
	bad.DispatchGeneration = 0
	if _, err := NewDispatch(bad, ""); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("invalid dispatch accepted: %v", err)
	}
}

func TestDecodeDispatchRejects(t *testing.T) {
	base := validJSON(t)
	mutate := func(f func(m map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(base, &m); err != nil {
			t.Fatal(err)
		}
		f(m)
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	raw := func(s string) []byte { return []byte(s) }
	replace := func(old, new string) []byte {
		if !strings.Contains(string(base), old) {
			t.Fatalf("fixture lacks %q", old)
		}
		return []byte(strings.Replace(string(base), old, new, 1))
	}

	tests := []struct {
		name    string
		subject string
		data    []byte
		target  error
		want    string
	}{
		{"empty", "", nil, ErrInvalidMessage, "1..4096"},
		{"oversized", "", append(append([]byte{}, base[:len(base)-1]...), []byte(`,"x":"`+strings.Repeat("a", MaxEnvelopeBytes)+`"}`)...), ErrInvalidMessage, "1..4096"},
		{"not json", "", raw("not json"), ErrInvalidMessage, "JSON object"},
		{"array", "", raw(`[1]`), ErrInvalidMessage, "JSON object"},
		{"trailing data", "", append(append([]byte{}, base...), []byte(` {}`)...), ErrInvalidMessage, "trailing"},
		{"unknown field", "", mutate(func(m map[string]any) { m["image_bytes"] = "AAAA" }), ErrInvalidMessage, "unknown field"},
		{"url field", "", mutate(func(m map[string]any) { m["url"] = "http://x" }), ErrInvalidMessage, "unknown field"},
		{"case variant alongside", "", replace(`"job_id":`, `"JOB_ID":"`+traceID+`","job_id":`), ErrInvalidMessage, "unknown fields"},
		{"case variant instead", "", replace(`"job_id":`, `"Job_Id":`), ErrInvalidMessage, "unknown fields"},
		{"uppercase version key", "", replace(`"schema_version":1`, `"SCHEMA_VERSION":1`), ErrInvalidMessage, "schema_version"},
		{"missing field", "", mutate(func(m map[string]any) { delete(m, "trace_id") }), ErrInvalidMessage, "missing fields trace_id"},
		{"null field", "", mutate(func(m map[string]any) { m["job_id"] = nil }), ErrInvalidMessage, "must not be null"},
		{"nested value", "", mutate(func(m map[string]any) { m["step"] = map[string]any{"a": 1} }), ErrInvalidMessage, "scalar"},
		{"vector", "", mutate(func(m map[string]any) { m["profile_id"] = []float64{0.1} }), ErrInvalidMessage, "scalar"},
		{"duplicate key", "", replace(`"step":"embedding"`, `"step":"embedding","step":"other"`), ErrInvalidMessage, "duplicate field"},
		{"future version", "", mutate(func(m map[string]any) { m["schema_version"] = 2; m["new"] = 1 }), ErrUnsupportedVersion, "2"},
		{"version zero", "", mutate(func(m map[string]any) { m["schema_version"] = 0 }), ErrUnsupportedVersion, "0"},
		{"version string", "", mutate(func(m map[string]any) { m["schema_version"] = "1" }), ErrInvalidMessage, "schema_version"},
		{"version fraction", "", mutate(func(m map[string]any) { m["schema_version"] = 1.5 }), ErrInvalidMessage, "schema_version"},
		{"uppercase uuid", "", mutate(func(m map[string]any) { m["job_id"] = strings.ToUpper(jobID) }), ErrInvalidMessage, "job_id must be a lowercase UUID"},
		{"bad uuid", "", mutate(func(m map[string]any) { m["message_id"] = "dispatch-uuid" }), ErrInvalidMessage, "message_id"},
		{"zero generation", "", mutate(func(m map[string]any) { m["dispatch_generation"] = 0 }), ErrInvalidMessage, "dispatch_generation"},
		{"negative generation", "", mutate(func(m map[string]any) { m["dispatch_generation"] = -3 }), ErrInvalidMessage, "dispatch_generation"},
		{"fractional revision", "", mutate(func(m map[string]any) { m["asset_revision"] = 1.5 }), ErrInvalidMessage, ""},
		{"zero revision", "", mutate(func(m map[string]any) { m["asset_revision"] = 0 }), ErrInvalidMessage, "asset_revision"},
		{"bad step", "imagegraph.jobs.Bad", mutate(func(m map[string]any) { m["step"] = "Bad" }), ErrInvalidMessage, "step must be"},
		{"embedding without profile", "", mutate(func(m map[string]any) { m["profile_id"] = "" }), ErrInvalidMessage, "profile_id is required"},
		{"subject mismatch", "imagegraph.jobs.other", base, ErrInvalidMessage, "does not match step"},
		{"events subject", "imagegraph.events.job", base, ErrInvalidMessage, "does not match step"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subject := tt.subject
			if subject == "" {
				subject = "imagegraph.jobs.embedding"
			}
			_, err := DecodeDispatch(subject, tt.data)
			if !errors.Is(err, tt.target) {
				t.Fatalf("err = %v, want %v", err, tt.target)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestStepWithoutProfile(t *testing.T) {
	d := dispatch()
	d.StepName, d.ProfileID = "metadata", ""
	env, err := NewDispatch(d, traceID)
	if err != nil {
		t.Fatalf("step without profile: %v", err)
	}
	b, _ := env.Marshal()
	if _, err := DecodeDispatch("imagegraph.jobs.metadata", b); err != nil {
		t.Fatal(err)
	}
}

func TestValidateOutboxRecord(t *testing.T) {
	b := validJSON(t)
	ok := OutboxRecord{ID: 1, MessageID: msgID, Subject: "imagegraph.jobs.embedding", SchemaVersion: 1, Payload: b, JobID: jobID, StepID: stepID}
	if err := ValidateOutboxRecord(ok); err != nil {
		t.Fatalf("valid record: %v", err)
	}
	for name, r := range map[string]OutboxRecord{
		"events subject":  func() OutboxRecord { r := ok; r.Subject = "imagegraph.events.x"; return r }(),
		"row version":     func() OutboxRecord { r := ok; r.SchemaVersion = 2; return r }(),
		"message id":      func() OutboxRecord { r := ok; r.MessageID = traceID; return r }(),
		"job id":          func() OutboxRecord { r := ok; r.JobID = traceID; return r }(),
		"missing step id": func() OutboxRecord { r := ok; r.StepID = ""; return r }(),
		"subject step":    func() OutboxRecord { r := ok; r.Subject = "imagegraph.jobs.other"; return r }(),
		"garbage":         func() OutboxRecord { r := ok; r.Payload = []byte(`{"a":1}`); return r }(),
	} {
		err := ValidateOutboxRecord(r)
		if !errors.Is(err, ErrInvalidMessage) && !errors.Is(err, ErrUnsupportedVersion) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

// Plan/step validation and the envelope apply the same profile rule
// (jobs.StepRequiresProfile), so an accepted plan can always be dispatched
// and a step the envelope rejects is rejected at plan validation.
func TestProfileRuleAgreesWithPlanValidation(t *testing.T) {
	for _, name := range []string{"embedding", "decode", "post", "thumbnail"} {
		planErr := jobs.ValidateSteps([]jobs.StepSpec{{Name: name, MaxAttempts: 1}})
		d := dispatch()
		d.StepName, d.ProfileID = name, ""
		_, envErr := NewDispatch(d, traceID)
		if (planErr == nil) != (envErr == nil) {
			t.Errorf("step %q without profile: plan validation %v, envelope %v", name, planErr, envErr)
		}
		if (planErr != nil) != jobs.StepRequiresProfile(name) {
			t.Errorf("step %q: StepRequiresProfile disagrees with validation", name)
		}
	}
}
