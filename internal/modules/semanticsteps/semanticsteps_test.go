package semanticsteps

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

type fakeVec struct {
	id, space string
	err       error
}

func (f fakeVec) StepVector(context.Context, jobs.Job) (string, string, error) {
	return f.id, f.space, f.err
}

type fakeSim struct{ calls int }

func (f *fakeSim) BuildSimilarity(_ context.Context, space string, k int) (string, int, error) {
	f.calls++
	return "gen-1", k, nil
}

type fakeDone struct{ out json.RawMessage }

func (f *fakeDone) Complete(_ context.Context, _ jobs.Lease, out json.RawMessage) error {
	f.out = out
	return nil
}

type fakeRev struct {
	ref content.RevisionRef
	err error
}

func (f fakeRev) StoredRevision(context.Context, string, int) (content.RevisionRef, error) {
	return f.ref, f.err
}

type fakeSem struct{ err error }

func (f fakeSem) RebuildFenced(context.Context, jobs.Lease, content.RevisionRef) (knowledge.RebuildResult, error) {
	return knowledge.RebuildResult{Changed: true, Snapshot: knowledge.SnapshotView{ID: "s1", Version: 1}}, f.err
}

func task(step string) worker.Task {
	return worker.Task{Job: jobs.Job{ID: "j", AssetID: "a", AssetRevision: 1, AssetGeneration: 1, PlanVersion: jobs.P2SemanticV2PlanVersion},
		Step: jobs.Step{ID: "s", Name: step}}
}

func TestIndexHandler(t *testing.T) {
	sim, done := &fakeSim{}, &fakeDone{}
	h := &IndexHandler{Vectors: fakeVec{id: "v", space: "sp"}, Similarity: sim, Complete: done}
	c, err := h.Handle(context.Background(), task(jobs.P2IndexStep))
	if err != nil {
		t.Fatal(err)
	}
	if err := c(context.Background(), jobs.Lease{}); err != nil || sim.calls != 1 {
		t.Fatalf("%v %d", err, sim.calls)
	}
	var out map[string]any
	if json.Unmarshal(done.out, &out) != nil || out["similarity_generation"] != "gen-1" || out["vector_id"] != "v" {
		t.Fatalf("%s", done.out)
	}
	h.Vectors = fakeVec{err: jobs.ErrNotFound}
	_, err = h.Handle(context.Background(), task(jobs.P2IndexStep))
	var f *worker.Failure
	if !errors.As(err, &f) || f.Class != jobs.ClassDataIntegrity {
		t.Fatalf("no vector: %v", err)
	}
	h.Vectors = fakeVec{err: jobs.ErrInputInvalidated}
	if _, err := h.Handle(context.Background(), task(jobs.P2IndexStep)); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("invalidated: %v", err)
	}
	tk := task(jobs.P2IndexStep)
	tk.Job.PlanVersion = jobs.P0PlanVersion
	if _, err := h.Handle(context.Background(), tk); !errors.As(err, &f) || f.Code != CodePlanUnsupported {
		t.Fatalf("plan: %v", err)
	}
}

func TestSnapshotHandler(t *testing.T) {
	ref := content.RevisionRef{AssetID: "a", Revision: 1, Generation: 1}
	done := &fakeDone{}
	h := &SnapshotHandler{Revisions: fakeRev{ref: ref}, Semantic: fakeSem{}, Complete: done}
	c, err := h.Handle(context.Background(), task(jobs.P2SnapshotStep))
	if err != nil {
		t.Fatal(err)
	}
	if err := c(context.Background(), jobs.Lease{}); err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if json.Unmarshal(done.out, &out) != nil || out["snapshot_id"] != "s1" || out["changed"] != true {
		t.Fatalf("%s", done.out)
	}
	// A fenced rebuild passes through unchanged (the runtime naks).
	h.Semantic = fakeSem{err: jobs.ErrFenced}
	c, _ = h.Handle(context.Background(), task(jobs.P2SnapshotStep))
	if err := c(context.Background(), jobs.Lease{}); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("fenced: %v", err)
	}
	moved := ref
	moved.Generation = 2
	h.Revisions = fakeRev{ref: moved}
	if _, err := h.Handle(context.Background(), task(jobs.P2SnapshotStep)); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("generation: %v", err)
	}
	h.Revisions = fakeRev{err: jobs.ErrNotFound}
	var f *worker.Failure
	if _, err := h.Handle(context.Background(), task(jobs.P2SnapshotStep)); !errors.As(err, &f) || f.Code != CodeNotStored {
		t.Fatalf("not stored: %v", err)
	}
}

func TestNativeIndexNeverBuildsLegacyGraph(t *testing.T) {
	sim, done := &fakeSim{}, &fakeDone{}
	tk := task(jobs.P2IndexStep)
	tk.Job.PlanVersion, _ = jobs.ReprocessVersion(jobs.P2EmbedImageStep)
	calls := 0
	h := &IndexHandler{Vectors: fakeVec{id: "v", space: "sp"}, Similarity: sim, Complete: done,
		NativeIndex: func(_ context.Context, j jobs.Job, id, space string) (bool, error) {
			calls++
			if j.ID != tk.Job.ID || id != "v" || space != "sp" {
				t.Fatal("wrong job or vector")
			}
			return true, nil
		}}
	commit, err := h.Handle(context.Background(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if err = commit(context.Background(), jobs.Lease{}); err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if json.Unmarshal(done.out, &out) != nil || out["index_scope"] != "core_native_direct" || out["similarity_generation"] != nil || sim.calls != 0 || calls != 1 {
		t.Fatalf("native index: %s graph=%d calls=%d", done.out, sim.calls, calls)
	}
	h.NativeIndex = func(context.Context, jobs.Job, string, string) (bool, error) { return false, jobs.ErrInputInvalidated }
	commit, err = h.Handle(context.Background(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if err = commit(context.Background(), jobs.Lease{}); !errors.Is(err, jobs.ErrInputInvalidated) || sim.calls != 0 {
		t.Fatalf("invalid native vector fell back: %v", err)
	}
	h.NativeIndex = func(context.Context, jobs.Job, string, string) (bool, error) { return false, nil }
	commit, err = h.Handle(context.Background(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if err = commit(context.Background(), jobs.Lease{}); err != nil || sim.calls != 1 {
		t.Fatalf("legacy index: %v %d", err, sim.calls)
	}
}
