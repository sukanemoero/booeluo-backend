// Package securitytest provides a test double of the upload security gate
// for module tests that are not about security (it clears every subject
// whose bytes match its digest). Never use it outside tests.
package securitytest

import (
	"context"
	"crypto/sha256"
	"sync/atomic"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
)

// PassGate passes every subject whose bytes match its digest and size.
type PassGate struct {
	// Calls counts Clear calls.
	Calls atomic.Int64
}

// Clear implements ingestion.Gate.
func (g *PassGate) Clear(_ context.Context, _ jobs.Lease, sub uploadsec.Subject, data []byte) (uploadsec.Verdict, error) {
	g.Calls.Add(1)
	if sha256.Sum256(data) != sub.SHA256 || int64(len(data)) != sub.Size {
		return uploadsec.Verdict{}, uploadsec.ErrContentMismatch
	}
	return uploadsec.Verdict{ID: "00000000-0000-4000-8000-000000000000", Subject: sub, State: uploadsec.StatePassed, Code: "passed"}, nil
}
