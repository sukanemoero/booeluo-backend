// Package mock is a deterministic, offline Reranker for tests. Its scores
// are synthetic (token overlap for text documents, a digest for image
// documents) and prove nothing about ranking quality.
package mock

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"sync"

	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// Reranker is the mock port.
type Reranker struct {
	Caps rerank.Capabilities
	// CapsErr / Err make Capabilities / Rerank fail.
	CapsErr error
	Err     error
	// Respond overrides the response (e.g. to return invalid indexes).
	Respond func(rerank.Request) rerank.Response

	mu       sync.Mutex
	Requests []rerank.Request
}

// Capabilities implements rerank.Reranker.
func (m *Reranker) Capabilities(context.Context, string) (rerank.Capabilities, error) {
	if m.CapsErr != nil {
		return rerank.Capabilities{}, m.CapsErr
	}
	return m.Caps, nil
}

// Rerank implements rerank.Reranker.
func (m *Reranker) Rerank(_ context.Context, r rerank.Request) (rerank.Response, error) {
	m.mu.Lock()
	m.Requests = append(m.Requests, r)
	m.mu.Unlock()
	if m.Err != nil {
		return rerank.Response{}, m.Err
	}
	if m.Respond != nil {
		return m.Respond(r), nil
	}
	q := tokens(r.Query)
	res := make([]rerank.Result, len(r.Documents))
	for i, d := range r.Documents {
		var s float64
		for _, t := range tokens(d.Text) {
			for _, u := range q {
				if t == u {
					s++
				}
			}
		}
		if d.Image != nil {
			h := sha256.Sum256([]byte(r.Query + "\x00" + d.Image.AssetID + "\x00" + d.ArtifactID))
			s += float64(binary.BigEndian.Uint16(h[:2])) / 65536
		}
		res[i] = rerank.Result{Index: i, Score: s}
	}
	// Return the top N in descending score order (stable).
	for i := 1; i < len(res); i++ {
		for j := i; j > 0 && res[j].Score > res[j-1].Score; j-- {
			res[j], res[j-1] = res[j-1], res[j]
		}
	}
	if r.TopN > 0 && r.TopN < len(res) {
		res = res[:r.TopN]
	}
	return rerank.Response{Results: res}, nil
}

func tokens(s string) []string { return strings.Fields(strings.ToLower(s)) }
