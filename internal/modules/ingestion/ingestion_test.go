package ingestion_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/clienttest"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/ingestion"
	"github.com/sukanemoero/booeluo-backend/internal/modules/ingestion/storetest"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

const (
	assetID = "00000000-0000-4000-8000-000000000001"
	window  = 30 * time.Second
	// uploadTimeout is the handler's Options.UploadTimeout.
	uploadTimeout = time.Minute
	// resendAt is the earliest re-send after an uncertain send: the send
	// may be in flight for uploadTimeout, then the visibility window.
	resendAt = uploadTimeout + window
)

// spy wraps the mock: it records every upload request (without the body),
// can block an upload, and can tamper with originals.
type spy struct {
	*mock.Mock
	mu       sync.Mutex
	reqs     []booru.UploadRequest
	ctxErrs  []error
	onUpload func(ctx context.Context)
	tamper   bool
	// posts, when set, edits every post GetPosts returns.
	posts func(*booru.Post)
}

func (s *spy) GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error) {
	ps, err := s.Mock.GetPosts(ctx, ids)
	if s.posts != nil {
		for i := range ps {
			s.posts(&ps[i])
		}
	}
	return ps, err
}

func (s *spy) Upload(ctx context.Context, req booru.UploadRequest) (booru.UploadResult, error) {
	s.mu.Lock()
	r := req
	r.Body = nil
	s.reqs = append(s.reqs, r)
	hook := s.onUpload
	s.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	s.mu.Lock()
	s.ctxErrs = append(s.ctxErrs, ctx.Err())
	s.mu.Unlock()
	return s.Mock.Upload(ctx, req)
}

func (s *spy) OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error) {
	rc, err := s.Mock.OpenOriginal(ctx, p)
	if err != nil || !s.tamper {
		return rc, err
	}
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	b[len(b)-1] ^= 0xff
	return io.NopCloser(bytes.NewReader(b)), nil
}

type assets struct{ a jobs.Asset }

func (f *assets) GetRevision(_ context.Context, id string, rev int) (jobs.Asset, error) {
	if id != f.a.ID || rev != f.a.Revision {
		return jobs.Asset{}, fmt.Errorf("%w: revision", jobs.ErrNotFound)
	}
	return f.a, nil
}

type input struct {
	data []byte
	err  error
}

func (f *input) Read(_ context.Context, c jobs.AssetContent) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	if int64(len(f.data)) != c.Size || sha256.Sum256(f.data) != c.SHA256 {
		return nil, jobs.ErrInputMismatch
	}
	return bytes.Clone(f.data), nil
}

// fakeGate is a scripted security gate: it records every call and returns
// the configured state (passed by default) bound to the bytes it was given.
type fakeGate struct {
	mu    sync.Mutex
	state uploadsec.State
	err   error
	calls []uploadsec.Subject
	data  [][]byte
}

func (g *fakeGate) Clear(_ context.Context, _ jobs.Lease, sub uploadsec.Subject, data []byte) (uploadsec.Verdict, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, sub)
	g.data = append(g.data, bytes.Clone(data))
	if g.err != nil {
		return uploadsec.Verdict{}, g.err
	}
	if sha256.Sum256(data) != sub.SHA256 {
		return uploadsec.Verdict{}, uploadsec.ErrContentMismatch
	}
	st := g.state
	if st == "" {
		st = uploadsec.StatePassed
	}
	return uploadsec.Verdict{ID: "v-1", Subject: sub, State: st, Code: string(st)}, nil
}

func (g *fakeGate) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.calls)
}

type env struct {
	t      *testing.T
	gate   *fakeGate
	mock   *mock.Mock
	client *spy
	store  *storetest.Store
	assets *assets
	input  *input
	h      *ingestion.Handler
	mu     sync.Mutex
	now    time.Time
	data   []byte
}

func newEnv(t *testing.T, data []byte, opts mock.Options, maxSends int) *env {
	t.Helper()
	opts.Instance = "booru-test"
	m := mock.New(opts)
	e := &env{t: t, mock: m, client: &spy{Mock: m}, store: storetest.New(), data: data,
		now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
	e.store.Now = e.clock
	e.assets = &assets{a: jobs.Asset{ID: assetID, Lifecycle: jobs.AssetActive, Generation: 1, Revision: 1,
		RevisionLifecycle: jobs.RevisionActive, Content: jobs.AssetContent{SourceType: jobs.SourceStagedUpload,
			StorageRef: "ab/cd.png", Size: int64(len(data)), SHA256: sha256.Sum256(data)}}}
	e.input = &input{data: data}
	e.gate = &fakeGate{}
	h, err := ingestion.New(e.assets, e.input, e.store, e.client, ingestion.Options{VisibilityWindow: window,
		MaxSends: maxSends, UploadTimeout: uploadTimeout, Gate: e.gate, Now: e.clock, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	e.h = h
	t.Cleanup(e.assertNoTags)
	return e
}

func (e *env) clock() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.now
}

func (e *env) advance(d time.Duration) {
	e.mu.Lock()
	e.now = e.now.Add(d)
	e.mu.Unlock()
}

func (e *env) task(attempt int) worker.Task {
	return worker.Task{
		Job: jobs.Job{ID: "job-1", AssetID: assetID, AssetRevision: 1, AssetGeneration: 1, PlanVersion: jobs.P1StoragePlanVersion},
		Step: jobs.Step{ID: "step-1", JobID: "job-1", Name: jobs.P1IngestionStep, MaxAttempts: jobs.P1IngestionMaxAttempts,
			Attempt: attempt - 1},
		Lease: jobs.Lease{JobID: "job-1", StepID: "step-1", Owner: "worker-ingestion-test", Attempt: attempt,
			FencingToken: int64(attempt), DispatchGeneration: 1},
	}
}

// attempt runs Handle and, when it returns a Commit, the commit.
func (e *env) attempt(ctx context.Context, n int) error {
	e.t.Helper()
	t := e.task(n)
	c, err := e.h.Handle(ctx, t)
	if err != nil {
		if c != nil {
			e.t.Fatal("Handle returned both a commit and an error")
		}
		return err
	}
	if c == nil {
		e.t.Fatal("Handle returned neither a commit nor an error")
	}
	return c(context.Background(), t.Lease)
}

func (e *env) uploads() int {
	n := 0
	for _, c := range e.mock.Calls() {
		if c.Op == mock.OpUpload {
			n++
		}
	}
	return n
}

// handlerUploads returns the number of upload requests issued by the
// ingestion handler through its spy client, excluding direct mock seeding.
func (e *env) handlerUploads() int {
	e.client.mu.Lock()
	defer e.client.mu.Unlock()
	return len(e.client.reqs)
}

func (e *env) op() storage.Operation {
	op, ok := e.store.Operation(assetID, 1)
	if !ok {
		e.t.Fatal("no operation")
	}
	return op
}

func (e *env) rec() storage.Record {
	r, ok := e.store.Record(assetID, 1)
	if !ok {
		e.t.Fatal("no storage record")
	}
	return r
}

// assertNoTags: B3 never sends tags, a rating or a source, and no post's
// tags were changed by a duplicate.
func (e *env) assertNoTags() {
	e.client.mu.Lock()
	defer e.client.mu.Unlock()
	for i, r := range e.client.reqs {
		if len(r.Tags) != 0 || r.Rating != "" || r.Source != "" {
			e.t.Errorf("upload %d sent tags %q rating %q source %q", i, r.Tags, r.Rating, r.Source)
		}
	}
	if tm := e.mock.TagMerges(); len(tm) != 0 {
		e.t.Errorf("tag merges: %+v", tm)
	}
}

func failure(t *testing.T, err error, cat jobs.ErrorCategory, code string) {
	t.Helper()
	var f *worker.Failure
	if !errors.As(err, &f) {
		t.Fatalf("error %v is not a worker.Failure", err)
	}
	if f.Category != cat || f.Code != code {
		t.Fatalf("failure = %s/%s (%v), want %s/%s", f.Category, f.Code, err, cat, code)
	}
}

func assertStored(t *testing.T, e *env, prov storage.Provenance, transformed bool) storage.Record {
	t.Helper()
	r := e.rec()
	if r.State != storage.StateStored || r.Provenance != prov || r.Transformed == nil || *r.Transformed != transformed {
		t.Fatalf("record = %+v, want stored/%s transformed=%v", r, prov, transformed)
	}
	if e.op().State != storage.OpVerified {
		t.Fatalf("operation state %s", e.op().State)
	}
	stored, ok := e.mock.Stored(r.PostID)
	if !ok || sha256.Sum256(stored) != *r.StoredSHA256 || int64(len(stored)) != *r.StoredSize {
		t.Fatal("recorded stored digest/size differ from the Booru's stored bytes")
	}
	return r
}

func TestNormalPNG(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	if err := e.attempt(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceCreated, false)
	if *r.StoredSHA256 != r.UploadSHA256 || r.BooruMD5 != clienttest.MD5(e.data) || r.MediaType != "image/png" {
		t.Fatalf("record %+v", r)
	}
	if e.uploads() != 1 || e.op().SendCount != 1 || e.store.Succeeded() != 1 {
		t.Fatalf("uploads %d sends %d succeeded %d", e.uploads(), e.op().SendCount, e.store.Succeeded())
	}
	posts, _ := e.mock.GetPosts(context.Background(), []int64{r.PostID})
	if !slices.Equal(posts[0].Tags, []string{"tagme"}) {
		t.Fatalf("post tags %q, want the Booru default", posts[0].Tags)
	}
	if ev := e.store.Events(); !slices.Contains(ev, storage.EventStored) || slices.Contains(ev, storage.EventTransformed) {
		t.Fatalf("events %v", ev)
	}
	// A duplicate delivery after success completes again without any
	// Booru call.
	calls := len(e.mock.Calls())
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(e.mock.Calls()) != calls || e.store.Succeeded() != 2 {
		t.Fatalf("replay touched the Booru (%d calls) or did not complete", len(e.mock.Calls())-calls)
	}
}

func jpegWithComment(t *testing.T) (withCOM, plain []byte) {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, image.NewGray(image.Rect(0, 0, 4, 4)), nil); err != nil {
		t.Fatal(err)
	}
	plain = buf.Bytes()
	com := []byte("booeluo test comment")
	seg := append([]byte{0xff, 0xfe, 0, byte(len(com) + 2)}, com...)
	withCOM = append(append(append([]byte{}, plain[:2]...), seg...), plain[2:]...)
	return withCOM, plain
}

// p1-storage-v2 (ingestion → metadata) runs the same ingestion step.
func TestStorageMetadataPlan(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	task := e.task(1)
	task.Job.PlanVersion = jobs.P1StorageMetadataPlanVersion
	task.Step.MaxAttempts = jobs.P1IngestionMaxAttempts
	c, err := e.h.Handle(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if err := c(context.Background(), task.Lease); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceCreated, false)
	if e.uploads() != 1 {
		t.Fatalf("uploads = %d", e.uploads())
	}
}

func TestTransformedJPEG(t *testing.T) {
	withCOM, plain := jpegWithComment(t)
	e := newEnv(t, withCOM, mock.Options{Transform: func(b []byte) []byte {
		if bytes.Equal(b, withCOM) {
			return bytes.Clone(plain)
		}
		return b
	}}, 3)
	if err := e.attempt(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceCreated, true)
	if *r.StoredSHA256 != sha256.Sum256(plain) || r.UploadSHA256 != sha256.Sum256(withCOM) ||
		r.BooruMD5 != clienttest.MD5(plain) || r.MediaType != "image/jpeg" {
		t.Fatalf("hashes not kept separately: %+v", r)
	}
	if !slices.Contains(e.store.Events(), storage.EventTransformed) {
		t.Fatal("no transformed event")
	}
	if e.client.reqs[0].Filename != "upload.jpg" {
		t.Fatalf("filename %q", e.client.reqs[0].Filename)
	}
}

func TestDuplicate423(t *testing.T) {
	data := clienttest.PNG(t, 8, 8)
	e := newEnv(t, data, mock.Options{}, 3)
	existing, err := e.mock.Upload(context.Background(), clienttest.Request(data, "x.png"))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := e.mock.GetPosts(context.Background(), []int64{existing.PostID})
	if err := e.attempt(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceDuplicate, false)
	after, _ := e.mock.GetPosts(context.Background(), []int64{existing.PostID})
	if r.PostID != existing.PostID || after[0].Change != before[0].Change || !slices.Equal(after[0].Tags, before[0].Tags) {
		t.Fatalf("duplicate changed the existing post or bound another: %+v / %+v", before[0], after[0])
	}
	e.client.reqs = e.client.reqs[:0] // the setup upload carried tags on purpose
}

func TestUncertainWithEffectReconciledByLookup(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertain)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	if e.op().State != storage.OpUncertain || e.rec().State != storage.StateUncertain {
		t.Fatalf("state %s / %s", e.op().State, e.rec().State)
	}
	e.advance(2 * time.Second)
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 1 || e.op().SendCount != 1 {
		t.Fatalf("uploads %d sends %d", e.uploads(), e.op().SendCount)
	}
}

func TestUncertainDelayedVisibilityWaits(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{VisibilityDelay: 1}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertain)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(time.Second)
	// Not visible yet and inside the window: wait, never send.
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryTransient, ingestion.CodeReconcileWait)
	if e.uploads() != 1 {
		t.Fatalf("re-sent inside the visibility window (%d uploads)", e.uploads())
	}
	e.advance(time.Second)
	if err := e.attempt(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 1 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestUncertainNoHitAfterWindowResendsTagless(t *testing.T) {
	// The post exists but never becomes visible to lookups: after the
	// window the identical bytes are re-sent without tags; Moebooru answers
	// 423 with the post, which is bound once.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{VisibilityDelay: 100}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertain)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(resendAt)
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 2 || e.op().SendCount != 2 || r.PostID != 1 {
		t.Fatalf("uploads %d sends %d post %d", e.uploads(), e.op().SendCount, r.PostID)
	}
	if _, ok := e.mock.Stored(2); ok {
		t.Fatal("the re-send created a second post")
	}
}

func TestResendNotBeforeUploadTimeoutPlusWindow(t *testing.T) {
	// The first send may still be in flight for up to the upload timeout:
	// once the visibility window alone has passed the attempt still only
	// waits; the re-send happens only after upload_timeout + window.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(window + time.Second)
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryTransient, ingestion.CodeReconcileWait)
	e.advance(resendAt - window - 2*time.Second) // 1s before the earliest re-send
	failure(t, e.attempt(context.Background(), 3), jobs.CategoryTransient, ingestion.CodeReconcileWait)
	if e.uploads() != 1 || e.op().SendCount != 1 {
		t.Fatalf("re-sent before upload_timeout + window: uploads %d sends %d", e.uploads(), e.op().SendCount)
	}
	e.advance(time.Second)
	if err := e.attempt(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 2 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestUncertainNoEffectResendCreates(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(resendAt + time.Second)
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
}

func TestSendLimitUnresolved(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 1)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(resendAt)
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if e.uploads() != 1 || e.rec().State != storage.StateUnresolved || e.op().ErrorCode != ingestion.CodeSendLimit {
		t.Fatalf("uploads %d record %+v op %+v", e.uploads(), e.rec(), e.op())
	}
}

func TestLastAttemptUncertainUnresolved(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertain)
	failure(t, e.attempt(context.Background(), jobs.P1IngestionMaxAttempts), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if e.rec().State != storage.StateUnresolved || e.op().ErrorCode != ingestion.CodeAttemptsSpent {
		t.Fatalf("record %+v op %+v", e.rec(), e.op())
	}
}

func TestRejectedUploadFailsPermanently(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(m *mock.Mock)
		code  string
	}{
		"invalid":      {func(m *mock.Mock) { m.FailNext(mock.OpUpload, mock.FaultInvalidInput) }, ingestion.CodeInvalid},
		"unauthorized": {func(m *mock.Mock) { m.SetAuthorized(false) }, ingestion.CodeUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
			tc.setup(e.mock)
			failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, tc.code)
			if e.op().State != storage.OpFailed || e.rec().State != storage.StateFailed {
				t.Fatalf("op %s record %s", e.op().State, e.rec().State)
			}
		})
	}
}

func TestUnavailableBeforeSendRecordsNoSend(t *testing.T) {
	for name, tc := range map[string]struct {
		fault mock.Fault
		code  string
	}{
		"unavailable": {mock.FaultUnavailable, ingestion.CodeUnavailable},
		"throttled":   {mock.FaultThrottled, ingestion.CodeThrottled},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
			e.mock.FailNext(mock.OpUpload, tc.fault)
			failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, tc.code)
			if op := e.op(); op.State != storage.OpPending || op.SendCount != 0 || e.rec().State != storage.StatePending {
				t.Fatalf("op %+v record %s", op, e.rec().State)
			}
			// The next attempt sends normally (no reconcile, no wait).
			if err := e.attempt(context.Background(), 2); err != nil {
				t.Fatal(err)
			}
			assertStored(t, e, storage.ProvenanceCreated, false)
			if e.op().SendCount != 1 {
				t.Fatalf("sends %d", e.op().SendCount)
			}
		})
	}
}

func TestUnavailableWithoutPendingObservation(t *testing.T) {
	// A store without the OpPending extension: the handler records the
	// conservative uncertain state, and the next attempt reconciles (lookup
	// miss, then waits for the window) before it sends again.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.store.RejectPending = true
	e.mock.FailNext(mock.OpUpload, mock.FaultUnavailable)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUnavailable)
	if op := e.op(); op.State != storage.OpUncertain || op.SendCount != 1 {
		t.Fatalf("op %+v", op)
	}
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryTransient, ingestion.CodeReconcileWait)
	e.advance(resendAt)
	if err := e.attempt(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 2 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestCancellationCommittedAtCheckpoint(t *testing.T) {
	// The store commits a requested cancellation at MarkSending: no send,
	// and the runtime gets a Commit that reports the cancellation.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.store.FailNext(storetest.MethodMarkSending, fmt.Errorf("send not started: %w", jobs.ErrCanceled))
	if err := e.attempt(context.Background(), 1); !errors.Is(err, jobs.ErrCanceled) {
		t.Fatalf("attempt = %v", err)
	}
	if e.uploads() != 0 {
		t.Fatal("sent after a committed cancellation")
	}
}

func TestUnresolvedOperationNeedsOperator(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 1)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(resendAt)
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	calls := len(e.mock.Calls())
	failure(t, e.attempt(context.Background(), 3), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if len(e.mock.Calls()) != calls {
		t.Fatal("an unresolved operation touched the Booru without an operator reconcile")
	}
	// After an operator reconcile (operation back to uncertain, budget
	// reset) the next attempt reconciles and re-sends.
	op := e.op()
	op.State, op.SendCount = storage.OpUncertain, 0
	e.store.SetOperation(op)
	if err := e.attempt(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
}

func TestCrashAfterRemoteSuccessBeforeCommit(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.store.FailNext(storetest.MethodCompleteStored, storetest.ErrInjected)
	if err := e.attempt(context.Background(), 1); !errors.Is(err, storetest.ErrInjected) {
		t.Fatalf("commit = %v", err)
	}
	if e.op().State != storage.OpUploaded || e.op().PostID != 1 {
		t.Fatalf("op %+v", e.op())
	}
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceCreated, false)
	if e.uploads() != 1 || r.PostID != 1 || e.op().SendCount != 1 {
		t.Fatalf("uploads %d post %d sends %d", e.uploads(), r.PostID, e.op().SendCount)
	}
}

func TestVerificationUnavailableRetriesWithoutSending(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpOpenOriginal, mock.FaultUnavailable)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUnavailable)
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceCreated, false)
	if e.uploads() != 1 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestFencedMarkSendingNeverSends(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.store.FailNext(storetest.MethodMarkSending, fmt.Errorf("lease check: %w", jobs.ErrFenced))
	err := e.attempt(context.Background(), 1)
	var f *worker.Failure
	if !errors.Is(err, jobs.ErrFenced) || errors.As(err, &f) {
		t.Fatalf("fenced MarkSending = %v, want the fenced error unclassified", err)
	}
	if e.uploads() != 0 || len(e.client.reqs) != 0 {
		t.Fatal("an upload was attempted after a fenced checkpoint")
	}
	// A stale attempt (lower token) is fenced at Open too.
	e.store.MinFencingToken = 5
	if err := e.attempt(context.Background(), 2); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("stale attempt = %v", err)
	}
	if e.uploads() != 0 {
		t.Fatal("stale attempt uploaded")
	}
}

func TestFencedObserveAfterSend(t *testing.T) {
	// The send happened, but the attempt lost its lease before recording
	// the outcome: the fenced error propagates and the next owner
	// reconciles (the post was created once).
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.store.FailNext(storetest.MethodObserve, fmt.Errorf("lease check: %w", jobs.ErrLeaseLost))
	if err := e.attempt(context.Background(), 1); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("attempt = %v", err)
	}
	if e.op().State != storage.OpSending {
		t.Fatalf("op %s", e.op().State)
	}
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 1 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestMD5MismatchUnresolved(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.client.tamper = true
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if e.rec().State != storage.StateUnresolved || e.op().ErrorCode != ingestion.CodeMD5Mismatch {
		t.Fatalf("record %+v op %+v", e.rec(), e.op())
	}
}

func TestDeletedPostUnresolved(t *testing.T) {
	data := clienttest.PNG(t, 8, 8)
	e := newEnv(t, data, mock.Options{}, 3)
	res, err := e.mock.Upload(context.Background(), booru.UploadRequest{Body: bytes.NewReader(data), Size: int64(len(data)), Filename: "x.png"})
	if err != nil {
		t.Fatal(err)
	}
	e.mock.Delete(res.PostID)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if e.rec().State != storage.StateUnresolved || e.op().ErrorCode != ingestion.CodePostDeleted || e.op().PostID != res.PostID {
		t.Fatalf("record %+v op %+v", e.rec(), e.op())
	}
}

func TestResendRejectedIsUnresolved(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect, mock.FaultUnauthorized)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(resendAt)
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	if e.rec().State != storage.StateUnresolved || e.op().ErrorCode != ingestion.CodeUnauthorized {
		t.Fatalf("record %+v op %+v", e.rec(), e.op())
	}
}

func TestCancellationDuringSendDoesNotAbortBody(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	e.client.onUpload = func(context.Context) {
		close(started)
		<-release
	}
	type result struct {
		c   worker.Commit
		err error
	}
	done := make(chan result, 1)
	task := e.task(1)
	go func() {
		c, err := e.h.Handle(ctx, task)
		done <- result{c, err}
	}()
	<-started
	cancel() // job cancellation (or lease loss) while the body is in flight
	close(release)
	res := <-done
	if res.err != nil {
		t.Fatalf("Handle = %v", res.err)
	}
	if err := e.client.ctxErrs[0]; err != nil {
		t.Fatalf("upload context was canceled: %v", err)
	}
	// The runtime commits the confirmed binding; the store ends the step
	// canceled.
	e.store.CancelRequested = true
	if err := res.c(context.Background(), task.Lease); !errors.Is(err, jobs.ErrCanceled) {
		t.Fatalf("commit = %v", err)
	}
	assertStored(t, e, storage.ProvenanceCreated, false)
}

func TestCanceledBeforeSendDoesNotSend(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.attempt(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("attempt = %v", err)
	}
	if e.uploads() != 0 || e.op().SendCount != 0 {
		t.Fatal("sent after cancellation")
	}
}

func TestTaskValidation(t *testing.T) {
	png := clienttest.PNG(t, 8, 8)
	t.Run("plan", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		task := e.task(1)
		task.Job.PlanVersion = jobs.P0PlanVersion
		_, err := e.h.Handle(context.Background(), task)
		failure(t, err, jobs.CategoryPermanent, ingestion.CodePlanUnsupported)
	})
	t.Run("refresh plan", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		task := e.task(1)
		task.Job.PlanVersion = jobs.P1MetadataRefreshPlanVersion
		_, err := e.h.Handle(context.Background(), task)
		failure(t, err, jobs.CategoryPermanent, ingestion.CodePlanUnsupported)
		if e.uploads() != 0 {
			t.Fatal("uploaded for a metadata-only plan")
		}
	})
	t.Run("metadata step", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		task := e.task(1)
		task.Job.PlanVersion = jobs.P1StorageMetadataPlanVersion
		task.Step.Name = jobs.P1MetadataStep
		_, err := e.h.Handle(context.Background(), task)
		failure(t, err, jobs.CategoryPermanent, ingestion.CodePlanUnsupported)
	})
	t.Run("source", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		e.assets.a.Content.SourceType = jobs.SourceStagedMock
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeSourceUnsupported)
	})
	t.Run("format", func(t *testing.T) {
		e := newEnv(t, []byte("P6\n2 2\n255\n"+string(make([]byte, 12))), mock.Options{}, 3)
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeFormatUnsupported)
	})
	t.Run("mismatch", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		e.input.data = clienttest.PNG(t, 8, 8)
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeInputMismatch)
	})
	t.Run("inactive", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		e.assets.a.Lifecycle = jobs.AssetDeleted
		if err := e.attempt(context.Background(), 1); !errors.Is(err, jobs.ErrInputInvalidated) {
			t.Fatalf("inactive = %v", err)
		}
	})
	t.Run("store", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		e.store.FailNext(storetest.MethodOpen, storetest.ErrInjected)
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeStoreUnavailable)
	})
	t.Run("no booru call on invalid input", func(t *testing.T) {
		e := newEnv(t, png, mock.Options{}, 3)
		e.assets.a.Content.SourceType = jobs.SourceFixture
		_ = e.attempt(context.Background(), 1)
		if len(e.mock.Calls()) != 0 {
			t.Fatal("Booru called for an invalid task")
		}
	})
}

func TestNewValidates(t *testing.T) {
	m := mock.New(mock.Options{})
	ok := ingestion.Options{VisibilityWindow: time.Second, MaxSends: 1, UploadTimeout: time.Second, Gate: &fakeGate{}}
	if _, err := ingestion.New(&assets{}, &input{}, storetest.New(), m, ok); err != nil {
		t.Fatal(err)
	}
	for _, o := range []ingestion.Options{{MaxSends: 1, UploadTimeout: time.Second, Gate: &fakeGate{}},
		{VisibilityWindow: time.Second, UploadTimeout: time.Second, Gate: &fakeGate{}},
		{VisibilityWindow: time.Second, MaxSends: 1, Gate: &fakeGate{}},
		{VisibilityWindow: time.Second, MaxSends: 1, UploadTimeout: time.Second}} {
		if _, err := ingestion.New(&assets{}, &input{}, storetest.New(), m, o); err == nil {
			t.Fatalf("options %+v accepted", o)
		}
	}
	if _, err := ingestion.New(nil, &input{}, storetest.New(), m, ok); err == nil {
		t.Fatal("nil asset reader accepted")
	}
	if h, _ := ingestion.New(&assets{}, &input{}, storetest.New(), m, ok); h.Step() != jobs.P1IngestionStep {
		t.Fatal("step name")
	}
}

// jpegOf encodes a w×h grayscale JPEG with a fill value (distinct bytes).
func jpegOf(t *testing.T, w, h int, fill uint8) []byte {
	t.Helper()
	img := image.NewGray(image.Rect(0, 0, w, h))
	for i := range img.Pix {
		img.Pix[i] = fill
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertUnresolved(t *testing.T, e *env, code string) {
	t.Helper()
	if e.rec().State != storage.StateUnresolved || e.op().ErrorCode != code || e.store.Succeeded() != 0 {
		t.Fatalf("record %+v op %+v succeeded %d, want unresolved/%s", e.rec(), e.op(), e.store.Succeeded(), code)
	}
}

// Moebooru stores PNG byte-identical: a PNG post whose original reads
// back with other bytes (here: another image of the same size) is not the
// submitted image.
func TestPNGStoredContentMismatchUnresolved(t *testing.T) {
	data := clienttest.PNG(t, 8, 8)
	other := clienttest.PNG(t, 8, 8)
	e := newEnv(t, data, mock.Options{Transform: func([]byte) []byte { return bytes.Clone(other) }}, 3)
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	assertUnresolved(t, e, ingestion.CodeContentMismatch)
}

// The post's dimensions must be the staged image's: a PNG accepts no
// swap; a JPEG with other dimensions is another image.
func TestDimensionMismatchUnresolved(t *testing.T) {
	t.Run("png swapped", func(t *testing.T) {
		e := newEnv(t, clienttest.PNG(t, 4, 6), mock.Options{}, 3)
		e.client.posts = func(p *booru.Post) { p.Width, p.Height = p.Height, p.Width }
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
		assertUnresolved(t, e, ingestion.CodeContentMismatch)
	})
	t.Run("jpeg other size", func(t *testing.T) {
		data, stored := jpegOf(t, 4, 6, 10), jpegOf(t, 5, 5, 10)
		e := newEnv(t, data, mock.Options{Transform: func([]byte) []byte { return bytes.Clone(stored) }}, 3)
		failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
		assertUnresolved(t, e, ingestion.CodeContentMismatch)
	})
}

// Moebooru reports a JPEG with EXIF orientation 5-8 with width and height
// swapped: accepted (transformed).
func TestJPEGSwappedDimensionsAccepted(t *testing.T) {
	data, stored := jpegOf(t, 4, 6, 10), jpegOf(t, 6, 4, 10)
	e := newEnv(t, data, mock.Options{Transform: func([]byte) []byte { return bytes.Clone(stored) }}, 3)
	if err := e.attempt(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	r := assertStored(t, e, storage.ProvenanceCreated, true)
	posts, _ := e.mock.GetPosts(context.Background(), []int64{r.PostID})
	if posts[0].Width != 6 || posts[0].Height != 4 {
		t.Fatalf("post dims %dx%d", posts[0].Width, posts[0].Height)
	}
}

// An uncertain send of a JPEG that Moebooru transforms: the lookup by the
// submitted MD5 misses (the post has the stored MD5), the attempt waits
// upload_timeout + window, the identical re-send answers 423 with the
// existing post. The stored MD5 cannot prove the original bytes were
// independently preserved: retain staging for reconciliation.
func TestUncertainTransformedJPEGResendUnresolved(t *testing.T) {
	withCOM, plain := jpegWithComment(t)
	e := newEnv(t, withCOM, mock.Options{Transform: func(b []byte) []byte {
		if bytes.Equal(b, withCOM) {
			return bytes.Clone(plain)
		}
		return b
	}}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertain) // the post is created
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeUncertain)
	e.advance(2 * time.Second)
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryTransient, ingestion.CodeReconcileWait)
	if e.uploads() != 1 {
		t.Fatalf("uploads %d", e.uploads())
	}
	e.advance(resendAt)
	failure(t, e.attempt(context.Background(), 3), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	assertUnresolved(t, e, ingestion.CodeNormalizationConflict)
	if _, ok := e.mock.Stored(2); ok || e.uploads() != 2 || e.op().SendCount != 2 {
		t.Fatalf("second post or wrong sends: uploads %d sends %d", e.uploads(), e.op().SendCount)
	}
}

// retryAfter returns the minimum retry delay a transient failure carries.
func retryAfter(t *testing.T, err error) time.Duration {
	t.Helper()
	var f *worker.Failure
	if !errors.As(err, &f) {
		t.Fatalf("error %v is not a worker.Failure", err)
	}
	return f.RetryAfter
}

func TestReconcileWaitCarriesRetryAfter(t *testing.T) {
	// The waiting attempt tells the runtime how long the window still
	// lasts (plus a second of slack), so the next attempt is not due
	// before a re-send is allowed.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	err := e.attempt(context.Background(), 1)
	failure(t, err, jobs.CategoryTransient, ingestion.CodeUncertain)
	if d := retryAfter(t, err); d != 0 {
		t.Fatalf("uncertain send carries retry_after %s, want backoff only", d)
	}
	e.advance(10 * time.Second)
	err = e.attempt(context.Background(), 2)
	failure(t, err, jobs.CategoryTransient, ingestion.CodeReconcileWait)
	want := resendAt - 10*time.Second + time.Second
	if d := retryAfter(t, err); d != want {
		t.Fatalf("retry_after = %s, want %s", d, want)
	}
	e.advance(want)
	if err := e.attempt(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	assertStored(t, e, storage.ProvenanceReconciled, false)
	if e.uploads() != 2 {
		t.Fatalf("uploads %d", e.uploads())
	}
}

func TestReconcileWaitsDoNotExhaustAttempts(t *testing.T) {
	// Every send stays uncertain and the post never appears. With the
	// runtime honouring retry_after (and a backoff that happens to draw
	// zero jitter), each send spends at most one waiting attempt: all
	// max_sends sends happen and the storage ends unresolved on the send
	// limit, not with the attempts used up by waiting.
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect, mock.FaultUncertainNoEffect, mock.FaultUncertainNoEffect)
	policy := jobs.RetryPolicy{Base: 30 * time.Second, Max: 5 * time.Minute}
	for n := 1; ; n++ {
		if n > jobs.P1IngestionMaxAttempts {
			t.Fatalf("no terminal outcome within %d attempts", jobs.P1IngestionMaxAttempts)
		}
		err := e.attempt(context.Background(), n)
		var f *worker.Failure
		if !errors.As(err, &f) {
			t.Fatalf("attempt %d: %v", n, err)
		}
		if f.Category == jobs.CategoryPermanent {
			if f.Code != ingestion.CodeUnresolved || e.op().ErrorCode != ingestion.CodeSendLimit {
				t.Fatalf("attempt %d: %s, op error %s; want unresolved on the send limit", n, f.Code, e.op().ErrorCode)
			}
			break
		}
		e.advance(max(policy.Delay(n, func() float64 { return 0 }), f.RetryAfter))
	}
	if e.uploads() != 3 || e.op().SendCount != 3 {
		t.Fatalf("uploads %d sends %d", e.uploads(), e.op().SendCount)
	}
}

// --- upload security gate ------------------------------------------------------

func TestGateClearsBeforeAnySend(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	if err := e.attempt(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if e.gate.count() != 1 || !bytes.Equal(e.gate.data[0], e.data) {
		t.Fatalf("gate calls %d", e.gate.count())
	}
	// The gate saw exactly the bytes the Booru received.
	r := assertStored(t, e, storage.ProvenanceCreated, false)
	if e.gate.calls[0].SHA256 != r.UploadSHA256 || e.gate.calls[0].Generation != 1 {
		t.Fatalf("gate subject %+v", e.gate.calls[0])
	}
	// A replay of the stored revision does not ask the gate again.
	if err := e.attempt(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if e.gate.count() != 1 {
		t.Fatalf("stored replay asked the gate: %d", e.gate.count())
	}
}

func TestGateRejectionNeverReachesBooru(t *testing.T) {
	cases := map[uploadsec.State]jobs.FailureClass{
		uploadsec.StateRejectedMalware:         jobs.ClassSecurityRejected,
		uploadsec.StateRejectedSuspicious:      jobs.ClassSecurityRejected,
		uploadsec.StateRejectedInvalidImage:    jobs.ClassInvalidInput,
		uploadsec.StateRejectedUnsupportedType: jobs.ClassInvalidInput,
		uploadsec.StateRejectedResourceLimit:   jobs.ClassInvalidInput,
	}
	for st, class := range cases {
		e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
		e.gate.state = st
		err := e.attempt(context.Background(), 1)
		failure(t, err, jobs.CategoryPermanent, string(st))
		var f *worker.Failure
		errors.As(err, &f)
		if f.Class != class || f.Message != st.Message() {
			t.Fatalf("%s: class %s message %q", st, f.Class, f.Message)
		}
		if len(e.mock.Calls()) != 0 {
			t.Fatalf("%s: Booru called %+v", st, e.mock.Calls())
		}
		if op := e.op(); op.State != storage.OpPending || op.SendCount != 0 {
			t.Fatalf("%s: operation %+v", st, op)
		}
	}
}

func TestGateBlockedRetriesWithoutSending(t *testing.T) {
	for _, st := range []uploadsec.State{uploadsec.StateBlockedScanUnavailable, uploadsec.StateBlockedScanInconclusive,
		uploadsec.StateBlockedSignaturesStale, uploadsec.StateBlockedValidator, "unknown_state"} {
		e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
		e.gate.state = st
		err := e.attempt(context.Background(), 1)
		failure(t, err, jobs.CategoryTransient, string(st))
		var f *worker.Failure
		errors.As(err, &f)
		if f.RetryAfter < time.Minute || f.Class != jobs.ClassTransient {
			t.Fatalf("%s: retry after %s class %s", st, f.RetryAfter, f.Class)
		}
		if len(e.mock.Calls()) != 0 {
			t.Fatalf("%s: Booru called", st)
		}
		// Recovered scanner: the next attempt clears and stores.
		e.gate.state = uploadsec.StatePassed
		if err := e.attempt(context.Background(), 2); err != nil {
			t.Fatalf("%s: after recovery: %v", st, err)
		}
		assertStored(t, e, storage.ProvenanceCreated, false)
	}
}

func TestGateErrors(t *testing.T) {
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.gate.err = fmt.Errorf("verdict: %w", jobs.ErrFenced)
	if err := e.attempt(context.Background(), 1); !errors.Is(err, jobs.ErrFenced) {
		t.Fatalf("fenced verdict: %v", err)
	}
	e.gate.err = errors.New("db down")
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryTransient, ingestion.CodeStoreUnavailable)
	e.gate.err = uploadsec.ErrContentMismatch
	err := e.attempt(context.Background(), 1)
	failure(t, err, jobs.CategoryPermanent, ingestion.CodeSecurityMismatch)
	var f *worker.Failure
	if errors.As(err, &f); f.Class != jobs.ClassDataIntegrity {
		t.Fatalf("class %s", f.Class)
	}
	if len(e.mock.Calls()) != 0 {
		t.Fatal("Booru called after a gate error")
	}
}

func TestGateBeforeResendAfterUncertainSend(t *testing.T) {
	// The first send times out after the Booru stored nothing; the re-send
	// path is gated again (and the stored verdict would be reused by the
	// real gate).
	e := newEnv(t, clienttest.PNG(t, 8, 8), mock.Options{}, 3)
	e.mock.FailNext(mock.OpUpload, mock.FaultUncertainNoEffect)
	_ = e.attempt(context.Background(), 1)
	if e.gate.count() != 1 {
		t.Fatalf("gate calls %d", e.gate.count())
	}
	e.advance(uploadTimeout + window + time.Minute)
	e.gate.state = uploadsec.StateBlockedScanUnavailable
	failure(t, e.attempt(context.Background(), 2), jobs.CategoryTransient, string(uploadsec.StateBlockedScanUnavailable))
	if e.uploads() != 1 {
		t.Fatalf("re-send happened while blocked: %d uploads", e.uploads())
	}
}

// A pre-existing normalized JPEG must not be reported as an exact reuse
// of a different input which merely normalizes to that post.
func TestNormalizedDuplicateRetainsInput(t *testing.T) {
	withCOM, plain := jpegWithComment(t)
	e := newEnv(t, withCOM, mock.Options{Transform: func(b []byte) []byte {
		if bytes.Equal(b, withCOM) {
			return bytes.Clone(plain)
		}
		return b
	}}, 3)
	if _, err := e.mock.Upload(context.Background(), clienttest.Request(plain, "x.jpg")); err != nil {
		t.Fatal(err)
	}
	seeded := e.uploads()
	failure(t, e.attempt(context.Background(), 1), jobs.CategoryPermanent, ingestion.CodeUnresolved)
	assertUnresolved(t, e, ingestion.CodeNormalizationConflict)
	if e.rec().StagingReleased || e.handlerUploads() != 1 || e.uploads()-seeded != 1 {
		t.Fatalf("input released or repeated send: handlerUploads=%d totalUploads=%d seeded=%d rec=%+v",
			e.handlerUploads(), e.uploads(), seeded, e.rec())
	}
}
