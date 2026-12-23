package comparison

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

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	tAssetA = "11111111-1111-4111-8111-111111111111"
	tAssetB = "55555555-5555-4555-8555-555555555555"
	tPairID = "66666666-6666-4666-8666-666666666666"
)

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

// netComparer really posts both images to an HTTP endpoint: the test
// counts what reached the network.
type netComparer struct{ url string }

func (c netComparer) Estimate(int, int, int, int) string { return "0.0008" }
func (c netComparer) Compare(ctx context.Context, r comparison.Request) (comparison.Result, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(append(r.A.Data, r.B.Data...)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return comparison.Result{}, err
	}
	resp.Body.Close()
	return comparison.Result{}, nil
}

type tRevisions struct{}

func (tRevisions) StoredRevision(_ context.Context, a string, r int) (content.RevisionRef, error) {
	return content.RevisionRef{AssetID: a, Revision: r, Generation: 1, StoredSHA256: sha256.Sum256([]byte(a))}, nil
}

type tDerivatives struct{}

func (tDerivatives) WholeImage(_ context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	data := []byte("derivative-" + ref.AssetID)
	sum := sha256.Sum256([]byte("artifact-" + ref.AssetID))
	a := content.Artifact{ID: fmt.Sprintf("%x-%x-4%x-8%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])[:36],
		Source: ref, PreprocessProfile: "remote-whole-1536",
		Transform: content.Transform{SourceWidth: 1024, SourceHeight: 1024, ExifOrientation: 1, OutputWidth: 1024, OutputHeight: 1024},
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

// tStore serves one whole-image pair; nothing else is expected.
type tStore struct {
	comparison.Store
	completed int
}

func (s *tStore) Pair(_ context.Context, id string) (comparison.PairView, error) {
	if id != tPairID {
		return comparison.PairView{}, jobs.ErrNotFound
	}
	return comparison.PairView{Pair: comparison.Pair{ID: tPairID, Key: "k",
		A: comparison.ImageRef{AssetID: tAssetA, Revision: 1}, B: comparison.ImageRef{AssetID: tAssetB, Revision: 1}}, State: "pending"}, nil
}

func (s *tStore) CompletePair(context.Context, jobs.Lease, comparison.ResultCommit) error {
	s.completed++
	return nil
}

// TestPairWithoutTransferApprovalMakesNoNetworkCall: a pair where either
// image lacks an external transfer approval fails with the typed,
// non-retryable transfer_not_approved failure; no reservation is made and
// no request reaches the network. Both approved: the comparer is called.
func TestPairWithoutTransferApprovalMakesNoNetworkCall(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	p := jobs.Profile{ID: jobs.P2CompareProfileID, Capability: jobs.CapabilityComparison, Provider: "openrouter",
		Model: "qwen/qwen4-35b-a3b", ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: "openrouter", ContractVersion: "acg-compare.v1"}
	task := worker.Task{
		Job: jobs.Job{ID: "33333333-3333-4333-8333-333333333333", AssetID: tAssetA, AssetRevision: 1, AssetGeneration: 1},
		Step: jobs.Step{ID: "44444444-4444-4444-8444-444444444444", Name: PairStep, ProfileID: p.ID,
			ParentStepID: "77777777-7777-4777-8777-777777777777", BranchInputRef: tPairID},
		Lease: jobs.Lease{Attempt: 1, FencingToken: 1},
	}
	build := func(tc transfer.Checker) (*PairHandler, *countLedger, *tStore) {
		l := &countLedger{}
		g, err := budget.NewGate(l, budget.PhaseSmoke, nil)
		if err != nil {
			t.Fatal(err)
		}
		st := &tStore{}
		h, err := NewPairHandler(PairOptions{Profile: p, Profiles: tProfiles{p}, Revisions: tRevisions{}, Derivatives: tDerivatives{},
			Transfer: tc, Comparer: netComparer{url: srv.URL}, Store: st,
			Guard: providerstep.Guard{Gate: g, Connection: "openrouter", Dialect: "openrouter"}})
		if err != nil {
			t.Fatal(err)
		}
		return h, l, st
	}

	if _, err := NewPairHandler(PairOptions{Profile: p, Profiles: tProfiles{p}, Revisions: tRevisions{}, Derivatives: tDerivatives{},
		Comparer: netComparer{url: srv.URL}, Store: &tStore{},
		Guard: providerstep.Guard{Gate: &budget.Gate{}, Connection: "c", Dialect: "d"}}); err == nil {
		t.Fatal("pair handler without a transfer checker accepted")
	}

	for name, tc := range map[string]transfer.Checker{
		"neither": transfer.Static{},
		"only a":  transfer.Static{tAssetA: true},
		"only b":  transfer.Static{tAssetB: true},
	} {
		t.Run(name, func(t *testing.T) {
			h, l, st := build(tc)
			_, err := h.Handle(context.Background(), task)
			var f *worker.Failure
			if !errors.As(err, &f) || f.Code != CodeTransferNotApproved || f.Class != jobs.ClassBlockedAuthPaymentConfig ||
				f.Category == jobs.CategoryTransient {
				t.Fatalf("err %v", err)
			}
			if hits.Load() != 0 || l.n != 0 || st.completed != 0 {
				t.Fatalf("%d network calls, %d reservations, %d commits", hits.Load(), l.n, st.completed)
			}
		})
	}

	// Control: both approved, the comparer reaches the network (its empty
	// answer is then rejected as invalid output, which is not a transfer
	// refusal).
	h, l, _ := build(transfer.Static{tAssetA: true, tAssetB: true})
	_, err := h.Handle(context.Background(), task)
	var f *worker.Failure
	if errors.As(err, &f) && f.Code == CodeTransferNotApproved {
		t.Fatalf("approved pair refused: %v", err)
	}
	if hits.Load() != 1 || l.n != 1 {
		t.Fatalf("approved: %d network calls, %d reservations", hits.Load(), l.n)
	}
}
