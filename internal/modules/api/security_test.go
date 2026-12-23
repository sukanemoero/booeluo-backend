package api

import (
	"context"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
)

type fakeSecurity struct {
	mu       sync.Mutex
	verdicts map[string]uploadsec.Verdict
	previews map[string]bool
}

func (f *fakeSecurity) Latest(_ context.Context, assetID string, _ int) (uploadsec.Verdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.verdicts[assetID]
	if !ok {
		return uploadsec.Verdict{}, jobs.ErrNotFound
	}
	return v, nil
}

func (f *fakeSecurity) Preview(_ context.Context, id string) (uploadsec.Preview, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.previews[id] {
		return uploadsec.Preview{}, jobs.ErrNotFound
	}
	return uploadsec.Preview{MediaType: "image/jpeg"}, nil
}

func TestJobSecurityDimensions(t *testing.T) {
	h, _ := storageHarness(t, newFakeStorage(), nil)
	sec := &fakeSecurity{verdicts: map[string]uploadsec.Verdict{}, previews: map[string]bool{}}
	h.srv.st.Security = sec
	rec := h.uploadTo(p1Path, clientToken, "sec-a", "image/png", pngBytes(t, 4, 3))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("upload = %d %s", rec.Code, rec.Body)
	}
	var up uploadResponse
	decode(t, rec, &up)
	get := func() jobSnapshot {
		t.Helper()
		r := h.do("GET", "/v1/jobs/"+up.ID, clientToken, "", nil)
		if r.Code != http.StatusOK {
			t.Fatalf("get = %d %s", r.Code, r.Body)
		}
		var s jobSnapshot
		decode(t, r, &s)
		return s
	}
	s := get()
	d := s.Dimensions
	if d == nil || d.Acceptance != "staged" || d.Security == nil || d.Security.State != "pending" || d.Ingestion == nil ||
		*d.Ingestion != "queued" || d.AI != "disabled" || d.Attributes != nil {
		t.Fatalf("dimensions = %+v", d)
	}
	assetID := h.store.jobs[up.ID].AssetID
	sec.verdicts[assetID] = uploadsec.Verdict{ID: "v1", State: uploadsec.StateRejectedMalware, Code: "malware_detected",
		Signature: "Eicar-Test-Signature", DecidedAt: time.Now(),
		Engine: malware.Engine{Name: "ClamAV 1.5.5", SignatureVersion: 28203, SignatureTime: time.Now()}}
	s = get()
	if sv := s.Dimensions.Security; sv.State != "rejected_malware" || sv.Code == nil || *sv.Code != "malware_detected" ||
		sv.SignatureVersion == nil || sv.PreviewAvailable || sv.Message != uploadsec.StateRejectedMalware.Message() {
		t.Fatalf("security = %+v", sv)
	}
	// The scanner signature name is not exposed to clients.
	if r := h.do("GET", "/v1/jobs/"+up.ID, clientToken, "", nil); strings.Contains(r.Body.String(), "Eicar") {
		t.Fatal("signature name leaked into the job view")
	}
	sec.verdicts[assetID] = uploadsec.Verdict{ID: "v2", State: uploadsec.StatePassed, Code: "passed", DecidedAt: time.Now()}
	sec.previews["v2"] = true
	if sv := get().Dimensions.Security; sv.State != "passed" || !sv.PreviewAvailable {
		t.Fatalf("passed = %+v", sv)
	}
}

// TestSemanticAIDimension (C1 finding 2): semantic plans report the AI
// dimension per capability instead of "disabled".
func TestSemanticAIDimension(t *testing.T) {
	st := func(name string, s jobs.State) jobs.Step { return jobs.Step{Name: name, State: s} }
	cases := []struct {
		name     string
		steps    []jobs.Step
		terminal bool
		ai       string
		caps     map[string]string
	}{
		{"live run 1", []jobs.Step{st("vision", jobs.StateFailed), st("embed_image", jobs.StateSucceeded), st("index", jobs.StateSucceeded),
			st("snapshot", jobs.StateSucceeded), st("attributes", jobs.StateSucceeded)}, true, "partial",
			map[string]string{"vision": "failed", "embed_image": "succeeded", "index": "succeeded", "snapshot": "succeeded"}},
		{"all ok", []jobs.Step{st("vision", jobs.StateSucceeded), st("embed_image", jobs.StateSucceeded), st("index", jobs.StateSucceeded),
			st("snapshot", jobs.StateSucceeded)}, true, "succeeded",
			map[string]string{"vision": "succeeded", "embed_image": "succeeded", "index": "succeeded", "snapshot": "succeeded"}},
		{"running", []jobs.Step{st("vision", jobs.StateRunning), st("embed_image", jobs.StateQueued), st("index", jobs.StatePending),
			st("snapshot", jobs.StatePending)}, false, "pending",
			map[string]string{"vision": "pending", "embed_image": "pending", "index": "pending", "snapshot": "pending"}},
		{"job failed early", []jobs.Step{st("vision", jobs.StatePending), st("embed_image", jobs.StateCanceled), st("index", jobs.StatePending),
			st("snapshot", jobs.StatePending)}, true, "failed",
			map[string]string{"vision": "missing", "embed_image": "missing", "index": "missing", "snapshot": "missing"}},
		{"no index step", []jobs.Step{st("vision", jobs.StateSucceeded), st("embed_image", jobs.StateFailed), st("snapshot", jobs.StateSucceeded)},
			true, "partial", map[string]string{"vision": "succeeded", "embed_image": "failed", "index": "missing", "snapshot": "succeeded"}},
	}
	for _, tc := range cases {
		d := &dimensionsView{AI: "disabled"}
		semanticAI(d, tc.steps, tc.terminal)
		if d.AI != tc.ai || !maps.Equal(d.AICapabilities, tc.caps) {
			t.Errorf("%s: ai=%s caps=%v", tc.name, d.AI, d.AICapabilities)
		}
	}
}
