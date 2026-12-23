package embedding

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	rAsset    = "11111111-1111-4111-8111-111111111111"
	rArtifact = "22222222-2222-4222-8222-222222222222"
)

type rLedger struct {
	mu      sync.Mutex
	n       int
	settled []budget.SettleRequest
}

func (l *rLedger) Reserve(context.Context, budget.ReserveRequest) (budget.Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n++
	return budget.Reservation{ID: fmt.Sprintf("res-%016x", l.n), Attempt: 1, ReservedUSD: "0.100000"}, nil
}

func (l *rLedger) Settle(_ context.Context, s budget.SettleRequest) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.settled = append(l.settled, s)
	return nil
}

func (l *rLedger) Status(context.Context) (budget.Status, error) { return budget.Status{}, nil }

type rRevisions struct{}

func (rRevisions) StoredRevision(_ context.Context, a string, r int) (content.RevisionRef, error) {
	return content.RevisionRef{AssetID: a, Revision: r, Generation: 1, StoredSHA256: sha256.Sum256([]byte("s"))}, nil
}

type rDerivatives struct{}

func (rDerivatives) WholeImage(_ context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	data := []byte("jpeg")
	return providerstep.Derivative{Data: data, Artifact: content.Artifact{ID: rArtifact, Source: ref, PreprocessProfile: "remote-whole-1536",
		Transform: content.Transform{SourceWidth: 600, SourceHeight: 849, ExifOrientation: 1, OutputWidth: 600, OutputHeight: 849},
		MediaType: "image/jpeg", SHA256: sha256.Sum256(data), Size: 4, StorageRef: "artifacts/a.jpg"}}, nil
}

type rProfiles struct{ p jobs.Profile }

func (r rProfiles) Get(context.Context, string) (jobs.Profile, error) { return r.p, nil }

type rEmbedder struct {
	dim   int
	items []provider.EmbedItem
}

func (e *rEmbedder) Embed(_ context.Context, req provider.EmbedRequest) (provider.EmbedResult, error) {
	e.items = req.Items
	v := make([]float32, e.dim)
	v[1] = 0.5
	return provider.EmbedResult{Vectors: [][]float32{v}, Dimension: e.dim,
		Info: provider.CallInfo{RequestID: "embd-1", HTTPStatus: 200, Usage: provider.Usage{Cost: "0.0001"}}}, nil
}

func (e *rEmbedder) Estimate([]provider.EmbedItem) string { return "0.0005" }

type rCommit struct{ got vectors.Embedding }

func (c *rCommit) CompleteVector(_ context.Context, _ jobs.Lease, e vectors.Embedding) error {
	c.got = e
	return nil
}

func realSetup(t *testing.T, dim int) (*VectorHandler, *rEmbedder, *rCommit, *rLedger) {
	t.Helper()
	return realSetupWith(t, dim, transfer.Static{rAsset: true})
}

func realSetupWith(t *testing.T, dim int, tc transfer.Checker) (*VectorHandler, *rEmbedder, *rCommit, *rLedger) {
	t.Helper()
	p := jobs.Profile{ID: "or-gemini-embed2-1536", Capability: jobs.CapabilityEmbedding, Provider: "openrouter",
		Model: "google/gemini-embedding-2", ModelRevision: "unpinned", Dimension: 1536, PreprocessingFingerprint: "remote-whole-1536",
		Connection: "openrouter", ContractVersion: "embeddings-v1", Params: `{"dimensions":1536}`}
	l := &rLedger{}
	g, _ := budget.NewGate(l, budget.PhaseSmoke, nil)
	emb := &rEmbedder{dim: dim}
	cm := &rCommit{}
	h, err := NewVectorHandler(VectorOptions{Profile: p,
		Space:     vectors.Space{ID: "gemini-embed2-1536-cos", Dimension: 1536, Metric: vectors.Cosine, Normalization: vectors.NormNone},
		Revisions: rRevisions{}, Derivatives: rDerivatives{}, Profiles: rProfiles{p}, Embedder: emb,
		Guard: providerstep.Guard{Gate: g, Connection: "openrouter", Dialect: "openrouter"}, Commit: cm, Transfer: tc})
	if err != nil {
		t.Fatal(err)
	}
	return h, emb, cm, l
}

func realTask() worker.Task {
	return worker.Task{Job: jobs.Job{ID: "33333333-3333-4333-8333-333333333333", AssetID: rAsset, AssetRevision: 1, AssetGeneration: 1},
		Step: jobs.Step{ID: "44444444-4444-4444-8444-444444444444", ProfileID: "or-gemini-embed2-1536"}, Lease: jobs.Lease{Attempt: 1, FencingToken: 1}}
}

func TestVectorHandlerCommitsSpaceVector(t *testing.T) {
	h, emb, cm, l := realSetup(t, 1536)
	if h.Step() != VisualEmbeddingStep {
		t.Fatal(h.Step())
	}
	commit, err := h.Handle(context.Background(), realTask())
	if err != nil {
		t.Fatal(err)
	}
	if err := commit(context.Background(), jobs.Lease{}); err != nil {
		t.Fatal(err)
	}
	if len(emb.items) != 1 || emb.items[0].Image == nil || emb.items[0].Text != "" {
		t.Fatal("not an image-only item")
	}
	if cm.got.SpaceID != "gemini-embed2-1536-cos" || cm.got.Input.Scope != vectors.ScopeFull || cm.got.Input.ArtifactID != rArtifact ||
		len(cm.got.Vector) != 1536 || cm.got.Input.Source.AssetID != rAsset {
		t.Fatalf("%+v", cm.got.Input)
	}
	if len(l.settled) != 1 || l.settled[0].Status != budget.SettleOK {
		t.Fatalf("%+v", l.settled)
	}
}

func TestVectorHandlerRejectsWrongDimension(t *testing.T) {
	h, _, cm, _ := realSetup(t, 3072)
	_, err := h.Handle(context.Background(), realTask())
	var f *worker.Failure
	if !errors.As(err, &f) || f.Class != jobs.ClassUnsupportedCapability || f.Code != "dimension_unsupported" || len(cm.got.Vector) != 0 {
		t.Fatal(err)
	}
}

func TestVectorHandlerConfig(t *testing.T) {
	_, err := NewVectorHandler(VectorOptions{Profile: jobs.Profile{ID: "x", Capability: jobs.CapabilityVision, Provider: "p", Model: "m",
		ModelRevision: "r", PreprocessingFingerprint: "f"}})
	if err == nil {
		t.Fatal("vision profile accepted for embedding")
	}
}

// TestVectorHandlerWithoutTransferApprovalSendsNothing: no approval, no
// reservation and no embedding call; the failure is typed and permanent.
func TestVectorHandlerWithoutTransferApprovalSendsNothing(t *testing.T) {
	h, emb, cm, l := realSetupWith(t, 1536, transfer.Static{})
	_, err := h.Handle(context.Background(), realTask())
	var f *worker.Failure
	if !errors.As(err, &f) || f.Code != providerstep.CodeTransferNotApproved || f.Class != jobs.ClassBlockedAuthPaymentConfig ||
		f.Category == jobs.CategoryTransient {
		t.Fatalf("err %v", err)
	}
	if emb.items != nil || l.n != 0 || len(cm.got.Vector) != 0 {
		t.Fatal("something was reserved or sent without approval")
	}
}
