package api

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"testing"
)

func TestWritebackReplayIdentity(t *testing.T) {
	p := jobs.P2SemanticV3Plan()
	sum := [32]byte{9}
	h, err := p.UploadHashWithWriteback(sum, 10, "png", true)
	if err != nil {
		t.Fatal(err)
	}
	// The persisted plan, not today's provider binding, is the replay authority.
	doc, err := p.Document()
	if err != nil {
		t.Fatal(err)
	}
	j := jobs.Job{PlanVersion: p.Version, Plan: doc, RequestHash: h, WritebackOptOut: true}
	if !sameUpload(j, p.Version, sum, 10, "png", true) {
		t.Fatal("identical opt-out must replay")
	}
	if sameUpload(j, p.Version, sum, 10, "png", false) {
		t.Fatal("changed opt-out must conflict")
	}
}
