package regions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	tAsset    = "11111111-1111-4111-8111-111111111111"
	tArtifact = "22222222-2222-4222-8222-222222222222"
)

// countLedger is an in-memory budget.Ledger counting reservations.
type countLedger struct {
	mu sync.Mutex
	n  int
}

func (l *countLedger) Reserve(context.Context, budget.ReserveRequest) (budget.Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n++
	return budget.Reservation{ID: fmt.Sprintf("res-%016x", l.n), Attempt: 1, ReservedUSD: "0.100000"}, nil
}
func (l *countLedger) Settle(context.Context, budget.SettleRequest) error { return nil }
func (l *countLedger) Status(context.Context) (budget.Status, error)      { return budget.Status{}, nil }

// netDetector is a remote detector whose Detect really posts to an HTTP
// endpoint: the test counts what reached the network.
type netDetector struct {
	url  string
	hits *atomic.Int64
}

func (d netDetector) Info() regions.DetectorInfo {
	return regions.DetectorInfo{ID: "or-qwen4-detect-v1", Kind: regions.KindVLM, Version: "t1", Remote: true}
}
func (d netDetector) Estimate(int, int) string { return "0.0004" }
func (d netDetector) Detect(ctx context.Context, r regions.DetectRequest) (regions.DetectResult, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, d.url, bytes.NewReader(r.Image.Data))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return regions.DetectResult{}, err
	}
	resp.Body.Close()
	return regions.DetectResult{}, nil
}

type tRevisions struct{}

func (tRevisions) StoredRevision(_ context.Context, a string, r int) (content.RevisionRef, error) {
	return content.RevisionRef{AssetID: a, Revision: r, Generation: 1, StoredSHA256: sha256.Sum256([]byte("stored"))}, nil
}

type tDerivatives struct{}

func (tDerivatives) WholeImage(_ context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	data := []byte("derivative-bytes")
	a := content.Artifact{ID: tArtifact, Source: ref, PreprocessProfile: "remote-whole-1536",
		Transform: content.Transform{SourceWidth: 2048, SourceHeight: 1536, ExifOrientation: 1, OutputWidth: 1536, OutputHeight: 1152},
		MediaType: "image/jpeg", SHA256: sha256.Sum256(data), Size: int64(len(data)), StorageRef: "artifacts/x.jpg"}
	return providerstep.Derivative{Artifact: a, Data: data}, nil
}

type tProfiles struct{ p jobs.Profile }

func (f tProfiles) Get(_ context.Context, id string) (jobs.Profile, error) {
	if id != f.p.ID {
		return jobs.Profile{}, jobs.ErrNotFound
	}
	return f.p, nil
}

type tCommit struct{ n int }

func (c *tCommit) CommitDetection(_ context.Context, _ jobs.Lease, s regions.Set) (regions.Set, error) {
	c.n++
	return s, nil
}

// TestRemoteDetectWithoutTransferApprovalMakesNoNetworkCall: region
// detection of an unapproved asset fails with the typed, non-retryable
// transfer_not_approved failure; no reservation is made and no request
// reaches the network. With an approval the same handler does send.
func TestRemoteDetectWithoutTransferApprovalMakesNoNetworkCall(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	p := jobs.Profile{ID: jobs.P2DetectProfileID, Capability: jobs.CapabilityDetection, Provider: "openrouter",
		Model: "qwen/qwen4-35b-a3b", ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: "openrouter", ContractVersion: "region-detect.v1"}
	task := worker.Task{
		Job:   jobs.Job{ID: "33333333-3333-4333-8333-333333333333", AssetID: tAsset, AssetRevision: 1, AssetGeneration: 1},
		Step:  jobs.Step{ID: "44444444-4444-4444-8444-444444444444", Name: DetectStep, ProfileID: p.ID},
		Lease: jobs.Lease{Attempt: 1, FencingToken: 1},
	}
	build := func(tc transfer.Checker) (*DetectHandler, *countLedger, *tCommit) {
		l := &countLedger{}
		g, err := budget.NewGate(l, budget.PhaseSmoke, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := &tCommit{}
		h, err := NewDetectHandler(DetectOptions{Mode: regions.ModeAlways, Policy: regions.DefaultPolicy(),
			Detector: netDetector{url: srv.URL, hits: &hits}, Profile: &p, Profiles: tProfiles{p}, Revisions: tRevisions{},
			Derivatives: tDerivatives{}, Transfer: tc, Guard: providerstep.Guard{Gate: g, Connection: "openrouter", Dialect: "openrouter"},
			Commit: c})
		if err != nil {
			t.Fatal(err)
		}
		return h, l, c
	}

	if _, err := NewDetectHandler(DetectOptions{Mode: regions.ModeAlways, Policy: regions.DefaultPolicy(),
		Detector: netDetector{url: srv.URL, hits: &hits}, Profile: &p, Profiles: tProfiles{p}, Revisions: tRevisions{},
		Derivatives: tDerivatives{}, Guard: providerstep.Guard{Gate: &budget.Gate{}, Connection: "c", Dialect: "d"},
		Commit: &tCommit{}}); err == nil {
		t.Fatal("remote detector without a transfer checker accepted")
	}

	h, l, c := build(transfer.Static{})
	_, err := h.Handle(context.Background(), task)
	var f *worker.Failure
	if !errors.As(err, &f) || f.Code != CodeTransferNotApproved || f.Class != jobs.ClassBlockedAuthPaymentConfig ||
		f.Category == jobs.CategoryTransient {
		t.Fatalf("err %v", err)
	}
	if hits.Load() != 0 || l.n != 0 || c.n != 0 {
		t.Fatalf("unapproved: %d network calls, %d reservations, %d commits", hits.Load(), l.n, c.n)
	}

	// Control: the same handler with an approval reaches the network.
	h, l, _ = build(transfer.Static{tAsset: true})
	if _, err := h.Handle(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 || l.n != 1 {
		t.Fatalf("approved: %d network calls, %d reservations", hits.Load(), l.n)
	}
}
