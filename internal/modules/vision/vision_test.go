package vision

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	assetID    = "11111111-1111-4111-8111-111111111111"
	artifactID = "22222222-2222-4222-8222-222222222222"
)

var stored = sha256.Sum256([]byte("stored"))

// memLedger is an in-memory budget.Ledger.
type memLedger struct {
	mu       sync.Mutex
	n        int
	settled  map[string]budget.SettleRequest
	refuse   error
	reserved []budget.ReserveRequest
}

func (l *memLedger) Reserve(_ context.Context, r budget.ReserveRequest) (budget.Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.refuse != nil {
		return budget.Reservation{}, l.refuse
	}
	l.n++
	l.reserved = append(l.reserved, r)
	return budget.Reservation{ID: fmt.Sprintf("res-%016x", l.n), Attempt: 1, ReservedUSD: "0.100000"}, nil
}

func (l *memLedger) Settle(_ context.Context, s budget.SettleRequest) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.settled == nil {
		l.settled = map[string]budget.SettleRequest{}
	}
	l.settled[s.ReservationID] = s
	return nil
}

func (l *memLedger) Status(context.Context) (budget.Status, error) { return budget.Status{}, nil }

type fakeRevisions struct{ gen int64 }

func (f fakeRevisions) StoredRevision(_ context.Context, a string, r int) (content.RevisionRef, error) {
	return content.RevisionRef{AssetID: a, Revision: r, Generation: f.gen, StoredSHA256: stored}, nil
}

type fakeDerivatives struct {
	err    error
	tamper bool
}

func (f fakeDerivatives) WholeImage(_ context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	if f.err != nil {
		return providerstep.Derivative{}, f.err
	}
	data := []byte("derivative-bytes")
	a := content.Artifact{ID: artifactID, Source: ref, PreprocessProfile: "remote-whole-1536",
		Transform: content.Transform{SourceWidth: 4096, SourceHeight: 2900, ExifOrientation: 1, OutputWidth: 1536, OutputHeight: 1088},
		MediaType: "image/jpeg", SHA256: sha256.Sum256(data), Size: int64(len(data)), StorageRef: "artifacts/x.jpg"}
	if f.tamper {
		data = []byte("derivative-bytez")
	}
	return providerstep.Derivative{Artifact: a, Data: data}, nil
}

type fakeProfiles struct{ p jobs.Profile }

func (f fakeProfiles) Get(_ context.Context, id string) (jobs.Profile, error) {
	if id != f.p.ID {
		return jobs.Profile{}, jobs.ErrNotFound
	}
	return f.p, nil
}

type fakeRecognizer struct {
	res   provider.VisionResult
	err   error
	calls int
	img   provider.Image
}

func (f *fakeRecognizer) Recognize(_ context.Context, r provider.VisionRequest) (provider.VisionResult, error) {
	f.calls++
	f.img = r.Image
	return f.res, f.err
}

func (f *fakeRecognizer) Estimate(int, int) string { return "0.0004" }

type fakeCommit struct{ obs []ObservationInput }

func (f *fakeCommit) CompleteObservations(_ context.Context, _ jobs.Lease, obs []ObservationInput) error {
	f.obs = obs
	return nil
}

func profile() jobs.Profile {
	return jobs.Profile{ID: "or-qwen4-vision-v1", Capability: jobs.CapabilityVision, Provider: "openrouter",
		Model: "qwen/qwen4-35b-a3b", ModelRevision: "unpinned", PreprocessingFingerprint: "remote-whole-1536",
		Connection: "openrouter", ContractVersion: "booeluo-vision-v1", Params: `{"max_tokens":768}`}
}

type env struct {
	h      *Handler
	ledger *memLedger
	rec    *fakeRecognizer
	commit *fakeCommit
}

func setup(t *testing.T, d fakeDerivatives, gen int64) env {
	t.Helper()
	return setupWith(t, d, gen, transfer.Static{assetID: true})
}

func setupWith(t *testing.T, d fakeDerivatives, gen int64, tc transfer.Checker) env {
	t.Helper()
	l := &memLedger{}
	g, err := budget.NewGate(l, budget.PhaseSmoke, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := &fakeRecognizer{res: provider.VisionResult{
		Classification: provider.Classification{Domain: "general", Medium: "photography", Subjects: []string{"landscape"}, Composition: "single_scene"},
		Caption:        "A hill under a cloudy sky.", Tags: []string{"hill", "sky"},
		Info: provider.CallInfo{RequestID: "gen-1", HTTPStatus: 200, Usage: provider.Usage{Cost: "0.0002"}},
	}}
	cm := &fakeCommit{}
	h, err := New(Options{Profile: profile(), Revisions: fakeRevisions{gen: gen}, Derivatives: d, Profiles: fakeProfiles{profile()},
		Recognizer: rec, Guard: providerstep.Guard{Gate: g, Connection: "openrouter", Dialect: "openrouter"}, Commit: cm,
		Transfer: tc, Routing: map[string]any{"only": []string{"featherless"}}, Upstream: "featherless"})
	if err != nil {
		t.Fatal(err)
	}
	return env{h: h, ledger: l, rec: rec, commit: cm}
}

func task() worker.Task {
	return worker.Task{
		Job:   jobs.Job{ID: "33333333-3333-4333-8333-333333333333", AssetID: assetID, AssetRevision: 1, AssetGeneration: 1},
		Step:  jobs.Step{ID: "44444444-4444-4444-8444-444444444444", ProfileID: "or-qwen4-vision-v1"},
		Lease: jobs.Lease{Attempt: 1, FencingToken: 1},
	}
}

func TestVisionHappyPath(t *testing.T) {
	e := setup(t, fakeDerivatives{}, 1)
	commit, err := e.h.Handle(context.Background(), task())
	if err != nil {
		t.Fatal(err)
	}
	if err := commit(context.Background(), jobs.Lease{}); err != nil {
		t.Fatal(err)
	}
	if e.rec.img.Width != 1536 || e.rec.img.MediaType != "image/jpeg" {
		t.Fatalf("image %+v", e.rec.img)
	}
	if len(e.commit.obs) != 4 {
		t.Fatalf("observations %d", len(e.commit.obs))
	}
	kinds := []evidence.Kind{evidence.KindClassification, evidence.KindCaption, evidence.KindTag, evidence.KindTag}
	for i, o := range e.commit.obs {
		ob := o.Observation
		if ob.Kind != kinds[i] || ob.Subject.AssetID != assetID || ob.SourceKind != evidence.SourceModel ||
			ob.SourceRef != "or-qwen4-vision-v1" || ob.RequestRef == "" || o.Links[0].RefID != artifactID {
			t.Fatalf("observation %d: %+v", i, o)
		}
	}
	if !strings.Contains(string(e.commit.obs[0].Observation.Value), provider.TaxonomyVersion) {
		t.Fatal("classification lacks taxonomy version")
	}
	if len(e.ledger.reserved) != 1 || e.ledger.reserved[0].Capability != "vision" || e.ledger.reserved[0].Upstream != "featherless" {
		t.Fatalf("%+v", e.ledger.reserved)
	}
	for _, s := range e.ledger.settled {
		if s.Status != budget.SettleOK || s.ActualUSD != "0.0002" || s.ProviderRequestID != "gen-1" {
			t.Fatalf("%+v", s)
		}
	}
}

func classOf(err error) jobs.FailureClass {
	var f *worker.Failure
	if errors.As(err, &f) {
		return f.Class
	}
	return ""
}

func TestVisionFailures(t *testing.T) {
	t.Run("wrong profile", func(t *testing.T) {
		e := setup(t, fakeDerivatives{}, 1)
		tk := task()
		tk.Step.ProfileID = "other"
		_, err := e.h.Handle(context.Background(), tk)
		if classOf(err) != jobs.ClassBlockedAuthPaymentConfig || e.rec.calls != 0 {
			t.Fatal(err)
		}
	})
	t.Run("generation moved", func(t *testing.T) {
		e := setup(t, fakeDerivatives{}, 2)
		_, err := e.h.Handle(context.Background(), task())
		if !errors.Is(err, jobs.ErrInputInvalidated) || e.rec.calls != 0 {
			t.Fatal(err)
		}
	})
	t.Run("derivative missing", func(t *testing.T) {
		e := setup(t, fakeDerivatives{err: jobs.ErrNotFound}, 1)
		_, err := e.h.Handle(context.Background(), task())
		var f *worker.Failure
		if !errors.As(err, &f) || f.Category != jobs.CategoryTransient || f.RetryAfter == 0 {
			t.Fatal(err)
		}
	})
	t.Run("tampered derivative", func(t *testing.T) {
		e := setup(t, fakeDerivatives{tamper: true}, 1)
		_, err := e.h.Handle(context.Background(), task())
		if classOf(err) != jobs.ClassDataIntegrity || e.rec.calls != 0 || len(e.ledger.reserved) != 0 {
			t.Fatal(err)
		}
	})
	t.Run("budget refused", func(t *testing.T) {
		e := setup(t, fakeDerivatives{}, 1)
		e.ledger.refuse = &budget.RefusedError{Reason: "smoke money limit would be exceeded"}
		_, err := e.h.Handle(context.Background(), task())
		if classOf(err) != jobs.ClassBlockedAuthPaymentConfig || e.rec.calls != 0 {
			t.Fatal(err)
		}
	})
	t.Run("rate limited", func(t *testing.T) {
		e := setup(t, fakeDerivatives{}, 1)
		pe := provider.NewError(jobs.ClassTransient, "rate_limited", "provider rate limited the request", provider.OutcomeRejected, nil)
		pe.RetryAfter = 42e9
		e.rec.err = pe
		_, err := e.h.Handle(context.Background(), task())
		var f *worker.Failure
		if !errors.As(err, &f) || f.Class != jobs.ClassTransient || f.RetryAfter != 42e9 || f.Code != "rate_limited" {
			t.Fatal(err)
		}
		for _, s := range e.ledger.settled {
			if s.Status != budget.SettleFailed || s.ActualUSD != "0" {
				t.Fatalf("%+v", s)
			}
		}
	})
	t.Run("truncated output", func(t *testing.T) {
		e := setup(t, fakeDerivatives{}, 1)
		pe := provider.NewError(jobs.ClassInvalidInput, "output_truncated", "model output was truncated at the token bound", provider.OutcomeCompleted, nil)
		pe.Info.Usage.Cost = "0.0003"
		e.rec.err = pe
		_, err := e.h.Handle(context.Background(), task())
		if classOf(err) != jobs.ClassInvalidInput {
			t.Fatal(err)
		}
		for _, s := range e.ledger.settled {
			if s.Status != budget.SettleFailed || s.ActualUSD != "0.0003" {
				t.Fatalf("%+v", s)
			}
		}
	})
}

func TestObservationsBindIdentity(t *testing.T) {
	ref := content.RevisionRef{AssetID: assetID, Revision: 1, Generation: 1, StoredSHA256: stored}
	obs, err := Observations(ref, artifactID, "p1", "req-1", provider.VisionResult{
		Classification: provider.Classification{Domain: "unknown", Medium: "unknown", Subjects: []string{}, Composition: "unknown"},
		Caption:        "x"})
	if err != nil || len(obs) != 2 {
		t.Fatal(obs, err)
	}
	var v map[string]any
	_ = json.Unmarshal(obs[1].Observation.Value, &v)
	if v["untrusted_text"] != true {
		t.Fatal("caption not marked untrusted text")
	}
}

func TestObservationsRecordNormalization(t *testing.T) {
	ref := content.RevisionRef{AssetID: assetID, Revision: 1, Generation: 1, StoredSHA256: stored}
	cls, n := provider.NormalizeClassification(provider.Classification{Domain: "anime", Medium: "Illustration",
		Subjects: []string{"human", "character", "character"}, Composition: "single_scene"})
	obs, err := Observations(ref, artifactID, "p1", "req-1", provider.VisionResult{Classification: cls, Caption: "x", Normalization: &n})
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Domain        string   `json:"domain"`
		Subjects      []string `json:"subjects"`
		Normalization struct {
			Fields []string       `json:"fields"`
			Raw    map[string]any `json:"raw"`
		} `json:"normalization"`
	}
	if err := json.Unmarshal(obs[0].Observation.Value, &v); err != nil {
		t.Fatal(err)
	}
	if v.Domain != "unknown" || strings.Join(v.Subjects, ",") != "other,character" ||
		strings.Join(v.Normalization.Fields, ",") != "domain,medium,subjects" || v.Normalization.Raw["domain"] != "anime" {
		t.Fatalf("classification value %s", obs[0].Observation.Value)
	}
	// Without normalization the value carries no provenance block.
	obs, _ = Observations(ref, artifactID, "p1", "req-1", provider.VisionResult{Classification: cls, Caption: "x"})
	if strings.Contains(string(obs[0].Observation.Value), "normalization") {
		t.Fatal("unexpected normalization block")
	}
}

// TestVisionWithoutTransferApprovalSendsNothing: an asset without an
// external transfer approval fails with a typed, non-retryable failure;
// nothing is reserved, read for sending or sent.
func TestVisionWithoutTransferApprovalSendsNothing(t *testing.T) {
	for name, tc := range map[string]transfer.Checker{"unapproved": transfer.Static{}, "no checker": nil} {
		t.Run(name, func(t *testing.T) {
			var e env
			if tc == nil {
				if _, err := New(Options{Profile: profile(), Revisions: fakeRevisions{gen: 1}, Derivatives: fakeDerivatives{},
					Profiles: fakeProfiles{profile()}, Recognizer: &fakeRecognizer{}, Commit: &fakeCommit{},
					Guard: providerstep.Guard{Gate: &budget.Gate{}, Connection: "c", Dialect: "d"}}); err == nil {
					t.Fatal("handler without a transfer checker accepted")
				}
				return
			}
			e = setupWith(t, fakeDerivatives{}, 1, tc)
			_, err := e.h.Handle(context.Background(), task())
			var f *worker.Failure
			if !errors.As(err, &f) || f.Code != providerstep.CodeTransferNotApproved || f.Class != jobs.ClassBlockedAuthPaymentConfig ||
				f.Category == jobs.CategoryTransient {
				t.Fatalf("err %v", err)
			}
			if e.rec.img.Data != nil || len(e.ledger.reserved) != 0 || e.ledger.n != 0 {
				t.Fatal("something was reserved or sent without approval")
			}
		})
	}
}
