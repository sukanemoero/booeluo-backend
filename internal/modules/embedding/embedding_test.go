package embedding

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const data = "fixture-bytes"

type fakeAssets struct {
	a   jobs.Asset
	err error
}

func (f fakeAssets) GetRevision(context.Context, string, int) (jobs.Asset, error) { return f.a, f.err }

type fakeProfiles struct {
	p   jobs.Profile
	err error
}

func (f fakeProfiles) Get(context.Context, string) (jobs.Profile, error) { return f.p, f.err }

type fakeCommitter struct {
	vec []float32
	err error
}

func (f *fakeCommitter) CompleteEmbedding(_ context.Context, _ jobs.Lease, v []float32) (jobs.EmbeddingResult, error) {
	f.vec = v
	return jobs.EmbeddingResult{EmbeddingID: "e1"}, f.err
}

type fakeInput struct {
	data []byte
	err  error
}

func (f fakeInput) Read(ctx context.Context, c jobs.AssetContent) ([]byte, error) {
	return f.data, f.err
}

type badEmbedder struct{ out []float32 }

func (b badEmbedder) Profile() jobs.Profile                            { return mock.Profile() }
func (b badEmbedder) Embed(context.Context, []byte) ([]float32, error) { return b.out, nil }

func activeAsset() jobs.Asset {
	return jobs.Asset{ID: "a", Lifecycle: jobs.AssetActive, Generation: 1, Revision: 1, RevisionLifecycle: jobs.RevisionActive,
		Content: jobs.AssetContent{SourceType: jobs.SourceFixture, StorageRef: "images/a.png", Size: int64(len(data)),
			SHA256: sha256.Sum256([]byte(data))}}
}

func task() worker.Task {
	return worker.Task{Job: jobs.Job{ID: "j", AssetID: "a", AssetRevision: 1, AssetGeneration: 1},
		Step: jobs.Step{Name: "embedding", ProfileID: mock.ProfileID}, Lease: jobs.Lease{Attempt: 1}}
}

func newHandler(t *testing.T, assets AssetReader, profiles ProfileReader, c Committer, in Input, e Embedder) *Handler {
	t.Helper()
	if e == nil {
		var err error
		e, err = mock.New(mock.Profile())
		if err != nil {
			t.Fatal(err)
		}
	}
	h, err := New(assets, profiles, c, in, e, nil)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestHandleCommitsDeterministicVector(t *testing.T) {
	c := &fakeCommitter{}
	h := newHandler(t, fakeAssets{a: activeAsset()}, fakeProfiles{p: mock.Profile()}, c, fakeInput{data: []byte(data)}, nil)
	if h.Step() != jobs.P0EmbeddingStep {
		t.Fatalf("step %q", h.Step())
	}
	commit, err := h.Handle(context.Background(), task())
	if err != nil || commit == nil {
		t.Fatalf("Handle = %v", err)
	}
	if c.vec != nil {
		t.Fatal("handler wrote before commit")
	}
	if err := commit(context.Background(), jobs.Lease{}); err != nil {
		t.Fatal(err)
	}
	e, _ := mock.New(mock.Profile())
	want, _ := e.Embed(context.Background(), []byte(data))
	if !slices.Equal(c.vec, want) {
		t.Fatalf("committed %v, want %v", c.vec, want)
	}
	c.err = fmt.Errorf("%w: fenced", jobs.ErrFenced)
	if err := commit(context.Background(), jobs.Lease{}); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("commit error not passed through: %v", err)
	}
}

func TestHandleErrors(t *testing.T) {
	inactive := activeAsset()
	inactive.RevisionLifecycle = jobs.RevisionInvalidated
	moved := activeAsset()
	moved.Generation = 2
	otherProfile := mock.Profile()
	otherProfile.ModelRevision = "v9"
	for name, tc := range map[string]struct {
		assets   AssetReader
		profiles ProfileReader
		input    Input
		embedder Embedder
		step     string
		code     string
		category jobs.ErrorCategory
		invalid  bool
	}{
		"unsupported profile": {step: "other-profile", code: CodeProfileUnsupported, category: jobs.CategoryPermanent},
		"profile not seeded":  {profiles: fakeProfiles{err: fmt.Errorf("%w: p", jobs.ErrNotFound)}, code: CodeProfileNotFound, category: jobs.CategoryPermanent},
		"profile db down":     {profiles: fakeProfiles{err: errors.New("down")}, code: CodeStoreUnavailable, category: jobs.CategoryTransient},
		"profile differs":     {profiles: fakeProfiles{p: otherProfile}, code: CodeProfileMismatch, category: jobs.CategoryPermanent},
		"revision missing":    {assets: fakeAssets{err: fmt.Errorf("%w: rev", jobs.ErrNotFound)}, code: CodeInputNotFound, category: jobs.CategoryPermanent},
		"revision invalid":    {assets: fakeAssets{a: inactive}, invalid: true},
		"generation moved":    {assets: fakeAssets{a: moved}, invalid: true},
		"hash mismatch":       {input: fakeInput{err: fmt.Errorf("%w: sha", jobs.ErrInputMismatch)}, code: CodeInputMismatch, category: jobs.CategoryPermanent},
		"too large":           {input: fakeInput{err: jobs.ErrInputTooLarge}, code: CodeInputTooLarge, category: jobs.CategoryPermanent},
		"no staging root":     {input: fakeInput{err: jobs.ErrInputUnavailable}, code: CodeInputUnavailable, category: jobs.CategoryPermanent},
		"file missing":        {input: fakeInput{err: fmt.Errorf("%w: file", jobs.ErrNotFound)}, code: CodeInputUnavailable, category: jobs.CategoryTransient},
		"not regular":         {input: fakeInput{err: fmt.Errorf("%w: dir", jobs.ErrInvalidArgument)}, code: CodeInputInvalid, category: jobs.CategoryPermanent},
		"zero vector":         {embedder: badEmbedder{out: make([]float32, mock.Dimension)}, code: CodeInvalidVector, category: jobs.CategoryPermanent},
		"wrong dimension":     {embedder: badEmbedder{out: []float32{1}}, code: CodeInvalidVector, category: jobs.CategoryPermanent},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.assets == nil {
				tc.assets = fakeAssets{a: activeAsset()}
			}
			if tc.profiles == nil {
				tc.profiles = fakeProfiles{p: mock.Profile()}
			}
			if tc.input == nil {
				tc.input = fakeInput{data: []byte(data)}
			}
			c := &fakeCommitter{}
			h := newHandler(t, tc.assets, tc.profiles, c, tc.input, tc.embedder)
			tk := task()
			if tc.step != "" {
				tk.Step.ProfileID = tc.step
			}
			commit, err := h.Handle(context.Background(), tk)
			if commit != nil || err == nil {
				t.Fatalf("Handle = commit %v, err %v", commit != nil, err)
			}
			if tc.invalid {
				if !errors.Is(err, jobs.ErrInputInvalidated) {
					t.Fatalf("err = %v, want input invalidated", err)
				}
				return
			}
			var f *worker.Failure
			if !errors.As(err, &f) || f.Code != tc.code || f.Category != tc.category {
				t.Fatalf("err = %v, want %s/%s", err, tc.code, tc.category)
			}
			if err := f.Failure.Validate(); err != nil {
				t.Fatalf("failure not persistable: %v", err)
			}
			if c.vec != nil {
				t.Fatal("vector committed on error")
			}
		})
	}
}

func TestHandleCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h := newHandler(t, fakeAssets{a: activeAsset()}, fakeProfiles{p: mock.Profile()}, &fakeCommitter{},
		fakeInput{err: context.Canceled}, nil)
	if _, err := h.Handle(ctx, task()); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}
