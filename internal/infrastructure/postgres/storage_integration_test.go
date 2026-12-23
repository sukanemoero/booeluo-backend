package postgres

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// --- storage fixture ------------------------------------------------------------

const testInstance = booru.InstanceID("moe-test")

type storageFixture struct {
	*fixture
	store   *StorageStore
	staging *StagingStore
}

func newStorageFixture(t *testing.T) *storageFixture {
	t.Helper()
	f := newFixture(t)
	return &storageFixture{fixture: f, store: NewStorageStore(f.pool), staging: NewStagingStore(f.pool)}
}

func uploadContent(ref, data string) jobs.AssetContent {
	return jobs.AssetContent{SourceType: jobs.SourceStagedUpload, StorageRef: ref, Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))}
}

func uploadBuilder(principal, key string) func(string, int) (jobs.NewJob, error) {
	return func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P1StoragePlan().NewStagedJob(jobs.Submission{Principal: principal, Scope: "POST/v1/uploads",
			IdempotencyKey: key, AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-"+key)))
	}
}

// upload accepts a staged_upload of data under plan p1-storage-v1 and
// returns the job, its ingestion step and the storage input.
func (f *storageFixture) upload(t *testing.T, key, data string) (jobs.Job, jobs.Step, storage.Input) {
	t.Helper()
	ctx := testCtx(t)
	j, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/"+key+".png", data), uploadBuilder("client", key))
	if err != nil || !created {
		t.Fatalf("create staged upload: %v %v", created, err)
	}
	steps, err := f.jobs.Steps(ctx, j.ID)
	if err != nil || len(steps) != 1 || steps[0].Name != jobs.P1IngestionStep {
		t.Fatalf("steps = %+v %v", steps, err)
	}
	return j, steps[0], storage.Input{AssetID: j.AssetID, AssetRevision: 1, Instance: testInstance,
		UploadSHA256: sha256.Sum256([]byte(data)), UploadSize: int64(len(data)), MediaType: "image/png"}
}

// secondJob accepts another p1-storage-v1 job (owner) on the same revision.
func (f *storageFixture) secondJob(t *testing.T, key string, in storage.Input) (jobs.Job, jobs.Step) {
	t.Helper()
	ctx := testCtx(t)
	nj, err := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: key,
		AssetID: in.AssetID, AssetRevision: in.AssetRevision})
	if err != nil {
		t.Fatal(err)
	}
	j, created, err := f.jobs.Create(ctx, nj)
	if err != nil || !created {
		t.Fatalf("second job: %v %v", created, err)
	}
	steps, _ := f.jobs.Steps(ctx, j.ID)
	return j, steps[0]
}

func (f *storageFixture) lease(t *testing.T, st jobs.Step) jobs.Lease {
	t.Helper()
	return f.claim(t, f.queue(t, st.ID), heartbeat.LeaseOwner("worker-ingestion", "00000000-0000-4000-8000-000000000001"), time.Minute)
}

// observed records Observe(uploaded) of post, which CompleteStored requires.
func (f *storageFixture) observed(t *testing.T, l jobs.Lease, opID string, post int64) {
	t.Helper()
	if _, err := f.store.Observe(testCtx(t), l, opID, storage.Observation{State: storage.OpUploaded, PostID: post,
		Provenance: storage.ProvenanceCreated, Code: "booru_uploaded"}); err != nil {
		t.Fatalf("observe uploaded %d: %v", post, err)
	}
}

func stored(post int64, data string) storage.StoredContent {
	return storage.StoredContent{PostID: post, Provenance: storage.ProvenanceCreated, StoredSHA256: sha256.Sum256([]byte(data)),
		StoredSize: int64(len(data)), BooruMD5: strings.Repeat("ab", 16), PostStatus: booru.PostActive}
}

// snapshot captures every storage-related row and the job's events, to
// prove that a refused call changed nothing.
func (f *storageFixture) snapshot(t *testing.T, jobID string) string {
	t.Helper()
	var s string
	err := f.pool.QueryRow(testCtx(t), `SELECT concat_ws('|',
		(SELECT coalesce(json_agg(o ORDER BY o.id)::text, '') FROM booru_upload_operations o),
		(SELECT coalesce(json_agg(s ORDER BY s.asset_id)::text, '') FROM asset_storage s),
		(SELECT coalesce(json_agg(p ORDER BY p.id)::text, '') FROM booru_posts p),
		(SELECT count(*)::text FROM job_events WHERE job_id = $1),
		(SELECT coalesce(json_agg(st ORDER BY st.id)::text, '') FROM job_steps st WHERE st.job_id = $1),
		(SELECT row_to_json(j)::text FROM jobs j WHERE j.id = $1))`, jobID).Scan(&s)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (f *storageFixture) rawState(t *testing.T, assetID string) (state string, sends, budget int) {
	t.Helper()
	err := f.pool.QueryRow(testCtx(t), `SELECT s.state, o.send_count, o.sends_since_reconcile FROM asset_storage s
		JOIN booru_upload_operations o ON o.asset_id = s.asset_id AND o.asset_revision = s.asset_revision
		WHERE s.asset_id = $1`, assetID).Scan(&state, &sends, &budget)
	if err != nil {
		t.Fatal(err)
	}
	return
}

// --- tests ----------------------------------------------------------------------

func TestIntegrationStorageHappyPath(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "happy", "png-bytes")
	if n := f.count(t, "SELECT count(*) FROM assets WHERE id = $1 AND source_type = 'staged_upload' AND owner_principal = 'client'", j.AssetID); n != 1 {
		t.Fatal("staged_upload asset not owned by the uploader")
	}
	if _, err := f.store.ForJob(ctx, j.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("record before open = %v", err)
	}
	if a, err := f.assets.GetBySourceKey(ctx, jobs.SourceStagedUpload, "up/happy.png"); err != nil || a.ID != j.AssetID ||
		a.Content.SourceType != jobs.SourceStagedUpload {
		t.Fatalf("get by source key = %+v %v", a, err)
	}
	l := f.lease(t, st)
	op, rec, err := f.store.Open(ctx, l, in)
	if err != nil || op.State != storage.OpPending || op.SendCount != 0 || rec.State != storage.StatePending ||
		rec.UploadSHA256 != in.UploadSHA256 || rec.Instance != testInstance || rec.PostID != 0 {
		t.Fatalf("open = %+v %+v %v", op, rec, err)
	}
	op2, _, err := f.store.Open(ctx, l, in)
	if err != nil || op2.ID != op.ID {
		t.Fatalf("reopen = %+v %v", op2, err)
	}
	if n := f.count(t, "SELECT count(*) FROM booru_instances WHERE id = $1 AND kind = 'moebooru'", string(testInstance)); n != 1 {
		t.Fatal("instance not registered")
	}
	op, err = f.store.MarkSending(ctx, l, op.ID, 3)
	if err != nil || op.State != storage.OpSending || op.SendCount != 1 || op.LastSendAt == nil {
		t.Fatalf("mark sending = %+v %v", op, err)
	}
	if s, _, _ := f.rawState(t, j.AssetID); s != "uploading" {
		t.Fatalf("storage = %s", s)
	}
	op, err = f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 42,
		Provenance: storage.ProvenanceCreated, Evidence: json.RawMessage(`{"http_status_class":"2xx"}`)})
	if err != nil || op.State != storage.OpUploaded || op.PostID != 42 {
		t.Fatalf("observe = %+v %v", op, err)
	}
	if rec, _ := f.store.ForRevision(ctx, j.AssetID, 1); rec.State != storage.StateVerificationPending || rec.PostID != 42 {
		t.Fatalf("pending verification = %+v", rec)
	}
	rec, err = f.store.CompleteStored(ctx, l, op.ID, stored(42, "png-bytes"))
	if err != nil || rec.State != storage.StateStored || rec.PostID != 42 || rec.Transformed == nil || *rec.Transformed ||
		rec.VerifiedAt == nil || rec.Provenance != storage.ProvenanceCreated || rec.BooruMD5 != strings.Repeat("ab", 16) {
		t.Fatalf("complete = %+v %v", rec, err)
	}
	if s := f.step(t, st.ID); s.State != jobs.StateSucceeded {
		t.Fatalf("step = %s", s.State)
	}
	if got := f.job(t, j.ID); got.State != jobs.StateSucceeded {
		t.Fatalf("job = %s", got.State)
	}
	for typ, want := range map[string]int{storage.EventUploading: 1, EventStorageUploaded: 1, storage.EventStored: 1,
		storage.EventTransformed: 0, EventStepSucceeded: 1} {
		if n := f.eventCount(t, j.ID, typ); n != want {
			t.Errorf("events %s = %d, want %d", typ, n, want)
		}
	}
	if n := f.count(t, `SELECT count(*) FROM asset_storage WHERE asset_id = $1 AND job_id = $2 AND step_id = $3
		AND attempt = 1 AND fencing_token = $4`, j.AssetID, j.ID, st.ID, l.FencingToken); n != 1 {
		t.Fatal("committing attempt provenance not recorded")
	}
	if op, _ := f.store.OperationFor(ctx, j.AssetID, 1, testInstance); op.State != storage.OpVerified {
		t.Fatalf("operation = %+v", op)
	}
	rec2, err := f.store.ForJob(ctx, j.ID)
	if err != nil || rec2.State != storage.StateStored || rec2.PostID != 42 {
		t.Fatalf("for job = %+v %v", rec2, err)
	}
	// The committed step is no longer leased: later calls are fenced.
	before := f.snapshot(t, j.ID)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(42, "png-bytes"))
	wantErr(t, err, jobs.ErrFenced)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("fenced replay changed state")
	}
	// A P0 job has no storage record.
	p0, _ := f.createJob(t, "p0", 3)
	if _, err := f.store.ForJob(ctx, p0.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("p0 storage = %v", err)
	}
}

func TestIntegrationStorageTransformed(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "jpeg", "jpeg-with-exif")
	in.MediaType = "image/jpeg"
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 7,
		Provenance: storage.ProvenanceDuplicate}); err != nil {
		t.Fatal(err)
	}
	c := stored(7, "jpeg-stripped")
	rec, err := f.store.CompleteStored(ctx, l, op.ID, c)
	if err != nil || rec.Transformed == nil || !*rec.Transformed || *rec.StoredSHA256 == rec.UploadSHA256 ||
		rec.Provenance != storage.ProvenanceDuplicate {
		t.Fatalf("transformed = %+v %v", rec, err)
	}
	if n := f.eventCount(t, j.ID, storage.EventTransformed); n != 1 {
		t.Fatalf("transformed events = %d", n)
	}
}

func TestIntegrationStorageOpenValidation(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "val", "val-bytes")
	l := f.lease(t, st)
	before := f.snapshot(t, j.ID)
	bad := in
	bad.UploadSHA256[0] ^= 1
	_, _, err := f.store.Open(ctx, l, bad)
	wantErr(t, err, jobs.ErrInvalidArgument)
	bad = in
	bad.MediaType = "image/ppm"
	_, _, err = f.store.Open(ctx, l, bad)
	wantErr(t, err, jobs.ErrInvalidArgument)
	bad = in
	bad.Instance = "Bad Instance"
	_, _, err = f.store.Open(ctx, l, bad)
	wantErr(t, err, jobs.ErrInvalidArgument)
	bad = in
	bad.AssetID = f.asset.ID
	_, _, err = f.store.Open(ctx, l, bad)
	wantErr(t, err, jobs.ErrInvalidArgument)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused open changed state")
	}
	// A P0 embedding lease is not an ingestion attempt.
	_, p0s := f.createJob(t, "p0", 3)
	_, _, err = f.store.Open(ctx, f.claim(t, f.queue(t, p0s.ID), "w", time.Minute), in)
	wantErr(t, err, jobs.ErrInvalidArgument)

	if _, _, err := f.store.Open(ctx, l, in); err != nil {
		t.Fatal(err)
	}
	// One revision, one instance and media type.
	other := in
	other.Instance = "other-booru"
	_, _, err = f.store.Open(ctx, l, other)
	wantErr(t, err, jobs.ErrConflict)
	other = in
	other.MediaType = "image/jpeg"
	_, _, err = f.store.Open(ctx, l, other)
	wantErr(t, err, jobs.ErrConflict)

	// An invalidated input refuses Open and MarkSending.
	if err := f.assets.InvalidateRevision(ctx, j.AssetID, 1); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.store.Open(ctx, l, in)
	wantErr(t, err, jobs.ErrInputInvalidated)
	op, _ := f.store.OperationFor(ctx, j.AssetID, 1, testInstance)
	_, err = f.store.MarkSending(ctx, l, op.ID, 3)
	wantErr(t, err, jobs.ErrInputInvalidated)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(1, "val-bytes")); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("complete on invalidated input = %v", err)
	}
}

// Every Store method is fenced: a stale token or owner, a stale dispatch
// generation and an expired lease are refused and change nothing.
func TestIntegrationStorageFencing(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "fence", "fence-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	calls := func(lease jobs.Lease) map[string]error {
		_, _, e1 := f.store.Open(ctx, lease, in)
		_, e2 := f.store.MarkSending(ctx, lease, op.ID, 3)
		_, e3 := f.store.Observe(ctx, lease, op.ID, storage.Observation{State: storage.OpUncertain, Code: "booru_uncertain"})
		e4 := f.store.Unresolved(ctx, lease, op.ID, "upload_unresolved", "reason", nil)
		_, e5 := f.store.CompleteStored(ctx, lease, op.ID, stored(9, "fence-bytes"))
		return map[string]error{"open": e1, "mark": e2, "observe": e3, "unresolved": e4, "complete": e5}
	}
	check := func(name string, lease jobs.Lease, want error) {
		t.Helper()
		before := f.snapshot(t, j.ID)
		for m, err := range calls(lease) {
			if !errors.Is(err, want) {
				t.Errorf("%s %s = %v, want %v", name, m, err, want)
			}
		}
		if f.snapshot(t, j.ID) != before {
			t.Errorf("%s: refused calls changed state", name)
		}
	}
	stale := l
	stale.FencingToken--
	check("stale token", stale, jobs.ErrFenced)
	stale = l
	stale.Owner = "someone-else"
	check("stale owner", stale, jobs.ErrFenced)
	stale = l
	stale.DispatchGeneration++
	check("stale dispatch", stale, jobs.ErrStaleDispatch)

	// Expired lease (database time).
	short, _, err := f.steps.Renew(ctx, l, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	check("expired lease", short, jobs.ErrLeaseLost)
	if _, sends, _ := f.rawState(t, j.AssetID); sends != 1 {
		t.Fatalf("send count = %d", sends)
	}
}

func TestIntegrationStorageSendLimitAndEvidence(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "limit", "limit-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 0); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("zero max sends = %v", err)
	}
	for i := 1; i <= 2; i++ {
		got, err := f.store.MarkSending(ctx, l, op.ID, 2)
		if err != nil || got.SendCount != i {
			t.Fatalf("send %d = %+v %v", i, got, err)
		}
		if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "booru_uncertain",
			Evidence: json.RawMessage(`{"phase":"after_body"}`)}); err != nil {
			t.Fatal(err)
		}
	}
	if s, _, _ := f.rawState(t, j.AssetID); s != "uncertain" {
		t.Fatalf("state = %s", s)
	}
	before := f.snapshot(t, j.ID)
	_, err = f.store.MarkSending(ctx, l, op.ID, 2)
	wantErr(t, err, storage.ErrSendLimit)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused send changed state")
	}
	if n := f.eventCount(t, j.ID, storage.EventUncertain); n != 2 {
		t.Fatalf("uncertain events = %d", n)
	}

	// Evidence bounds and observation shape.
	big := json.RawMessage(`"` + strings.Repeat("x", storage.MaxEvidenceBytes) + `"`)
	for name, o := range map[string]storage.Observation{
		"oversized evidence":        {State: storage.OpUncertain, Code: "c", Evidence: big},
		"invalid json":              {State: storage.OpUncertain, Code: "c", Evidence: json.RawMessage(`{`)},
		"bad code":                  {State: storage.OpUncertain, Code: "Bad-Code"},
		"missing code":              {State: storage.OpFailed},
		"upload without post":       {State: storage.OpUploaded, Provenance: storage.ProvenanceCreated},
		"upload without provenance": {State: storage.OpUploaded, PostID: 1},
		"post on uncertain":         {State: storage.OpUncertain, Code: "c", PostID: 5},
		"bad state":                 {State: storage.OpVerified, PostID: 1, Provenance: storage.ProvenanceCreated},
	} {
		if _, err := f.store.Observe(ctx, l, op.ID, o); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s = %v", name, err)
		}
	}
	okEvidence := json.RawMessage(`"` + strings.Repeat("y", storage.MaxEvidenceBytes-2) + `"`)
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "c", Evidence: okEvidence}); err != nil {
		t.Fatalf("evidence at the bound = %v", err)
	}
	// Unresolved reason bounds.
	for name, reason := range map[string]string{"empty": "", "long": strings.Repeat("r", MaxUnresolvedReason+1),
		"control": "line\nbreak", "invalid utf8": "\xff"} {
		if err := f.store.Unresolved(ctx, l, op.ID, "upload_unresolved", reason, nil); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("reason %s = %v", name, err)
		}
	}
	if err := f.store.Unresolved(ctx, l, op.ID, "upload_unresolved", "x", big); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Errorf("unresolved oversized evidence = %v", err)
	}
	if f.snapshot(t, j.ID) == before {
		t.Fatal("accepted observation did not change state")
	}
	if err := f.store.Unresolved(ctx, l, op.ID, "upload_unresolved", strings.Repeat("r", MaxUnresolvedReason),
		json.RawMessage(`{"lookups":2}`)); err != nil {
		t.Fatal(err)
	}
	rec, _ := f.store.ForRevision(ctx, j.AssetID, 1)
	if rec.State != storage.StateUnresolved || len(rec.UnresolvedReason) != MaxUnresolvedReason {
		t.Fatalf("unresolved = %+v", rec)
	}
	if n := f.eventCount(t, j.ID, storage.EventUnresolved); n != 1 {
		t.Fatalf("unresolved events = %d", n)
	}
	// An unresolved operation needs an operator reconcile.
	_, err = f.store.MarkSending(ctx, l, op.ID, 10)
	wantErr(t, err, storage.ErrReconcileRequired)
	_, err = f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "c"})
	wantErr(t, err, storage.ErrReconcileRequired)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(3, "limit-bytes"))
	wantErr(t, err, storage.ErrReconcileRequired)
}

// Cancel during an upload: the confirmed binding is still recorded, the
// step ends canceled and ErrCanceled is returned. Cancel before a send
// refuses the send.
func TestIntegrationStorageCancel(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "cancel", "cancel-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.jobs.RequestCancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	if s := f.step(t, st.ID); s.State != jobs.StateCancelRequested {
		t.Fatalf("step = %s", s.State)
	}
	// Evidence is still recorded under cancel_requested.
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 11,
		Provenance: storage.ProvenanceCreated}); err != nil {
		t.Fatalf("observe under cancel = %v", err)
	}
	rec, err := f.store.CompleteStored(ctx, l, op.ID, stored(11, "cancel-bytes"))
	wantErr(t, err, jobs.ErrCanceled)
	if rec.State != storage.StateStored || rec.PostID != 11 {
		t.Fatalf("binding not recorded: %+v", rec)
	}
	if s := f.step(t, st.ID); s.State != jobs.StateCanceled {
		t.Fatalf("step = %s", s.State)
	}
	if got := f.job(t, j.ID); got.State != jobs.StateCanceled {
		t.Fatalf("job = %s", got.State)
	}
	if rec, _ := f.store.ForRevision(ctx, j.AssetID, 1); rec.State != storage.StateStored {
		t.Fatalf("effective = %s", rec.State)
	}
	if n := f.eventCount(t, j.ID, storage.EventStored); n != 1 {
		t.Fatalf("stored events = %d", n)
	}

	// Cancel before any send: MarkSending finishes the cancellation.
	j2, st2, in2 := f.upload(t, "cancel2", "cancel2-bytes")
	l2 := f.lease(t, st2)
	op2, _, err := f.store.Open(ctx, l2, in2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.jobs.RequestCancel(ctx, j2.ID); err != nil {
		t.Fatal(err)
	}
	_, err = f.store.MarkSending(ctx, l2, op2.ID, 3)
	wantErr(t, err, jobs.ErrCanceled)
	if s, sends, _ := f.rawState(t, j2.AssetID); s != "pending" || sends != 0 {
		t.Fatalf("canceled before send: %s %d", s, sends)
	}
	if s := f.step(t, st2.ID); s.State != jobs.StateCanceled {
		t.Fatalf("step = %s", s.State)
	}
	// No send happened: the effective state is failed.
	if rec, _ := f.store.ForRevision(ctx, j2.AssetID, 1); rec.State != storage.StateFailed {
		t.Fatalf("effective = %+v", rec)
	}

	// Cancel before Open: nothing is created.
	j3, st3, in3 := f.upload(t, "cancel3", "cancel3-bytes")
	l3 := f.lease(t, st3)
	if _, err := f.jobs.RequestCancel(ctx, j3.ID); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.store.Open(ctx, l3, in3)
	wantErr(t, err, jobs.ErrCanceled)
	if n := f.count(t, "SELECT count(*) FROM asset_storage WHERE asset_id = $1", j3.AssetID); n != 0 {
		t.Fatal("open under cancel created a record")
	}
}

// One revision has one binding: a different post is refused, the same post
// is a replay; an operation that observed one post refuses another.
func TestIntegrationStorageRebindRefused(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	_, st, in := f.upload(t, "bind", "bind-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 100,
		Provenance: storage.ProvenanceReconciled}); err != nil {
		t.Fatal(err)
	}
	_, err = f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 101, Provenance: storage.ProvenanceReconciled})
	wantErr(t, err, jobs.ErrConflict)
	_, err = f.store.MarkSending(ctx, l, op.ID, 3)
	wantErr(t, err, jobs.ErrInvalidTransition)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(101, "bind-bytes"))
	wantErr(t, err, jobs.ErrConflict)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(100, "bind-bytes")); err != nil {
		t.Fatal(err)
	}

	// A second storage job on the same revision.
	j2, st2 := f.secondJob(t, "bind-2", in)
	l2 := f.lease(t, st2)
	op2, rec, err := f.store.Open(ctx, l2, in)
	if err != nil || op2.ID != op.ID || rec.State != storage.StateStored {
		t.Fatalf("open stored = %+v %+v %v", op2, rec, err)
	}
	before := f.snapshot(t, j2.ID)
	_, err = f.store.CompleteStored(ctx, l2, op.ID, stored(200, "bind-bytes"))
	if !errors.Is(err, jobs.ErrConflict) || !strings.Contains(err.Error(), "refusing to rebind") {
		t.Fatalf("rebind = %v", err)
	}
	_, err = f.store.CompleteStored(ctx, l2, op.ID, stored(100, "other-content"))
	wantErr(t, err, jobs.ErrConflict)
	_, err = f.store.MarkSending(ctx, l2, op.ID, 3)
	wantErr(t, err, jobs.ErrInvalidTransition)
	err = f.store.Unresolved(ctx, l2, op.ID, "x", "y", nil)
	wantErr(t, err, jobs.ErrInvalidTransition)
	if f.snapshot(t, j2.ID) != before {
		t.Fatal("refused rebind changed state")
	}
	rec, err = f.store.CompleteStored(ctx, l2, op.ID, stored(100, "bind-bytes"))
	if err != nil || rec.PostID != 100 {
		t.Fatalf("replay = %+v %v", rec, err)
	}
	if got := f.job(t, j2.ID); got.State != jobs.StateSucceeded {
		t.Fatalf("replay job = %s", got.State)
	}
	if n := f.count(t, "SELECT count(*) FROM booru_posts"); n != 1 {
		t.Fatalf("posts = %d", n)
	}
	if n := f.eventCount(t, j2.ID, storage.EventStored); n != 0 {
		t.Fatalf("replay appended %d storage.stored events", n)
	}
}

// Concurrent completions of one revision: exactly one binding; a different
// post loses with ErrConflict, the same post is idempotent.
func TestIntegrationStorageConcurrentComplete(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	for round := range 6 {
		_, st, in := f.upload(t, fmt.Sprintf("race-%d", round), fmt.Sprintf("race-bytes-%d", round))
		_, st2 := f.secondJob(t, fmt.Sprintf("race-%d-b", round), in)
		l1, l2 := f.lease(t, st), f.lease(t, st2)
		op, _, err := f.store.Open(ctx, l1, in)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.store.Open(ctx, l2, in); err != nil {
			t.Fatal(err)
		}
		samePost := round%2 == 1
		observedPost := int64(1000*round + 1)
		if samePost {
			observedPost = int64(1000 * round)
		}
		f.observed(t, l1, op.ID, observedPost)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, l := range []jobs.Lease{l1, l2} {
			post := int64(1000*round + i + 1)
			if samePost {
				post = int64(1000 * round)
			}
			wg.Go(func() {
				_, errs[i] = f.store.CompleteStored(ctx, l, op.ID, stored(post, fmt.Sprintf("race-bytes-%d", round)))
			})
		}
		wg.Wait()
		ok := 0
		for _, err := range errs {
			switch {
			case err == nil:
				ok++
			case errors.Is(err, jobs.ErrConflict):
			default:
				t.Fatalf("round %d: %v", round, err)
			}
		}
		if (samePost && ok != 2) || (!samePost && ok != 1) {
			t.Fatalf("round %d (same post %v): %d succeeded: %v", round, samePost, ok, errs)
		}
		if n := f.count(t, "SELECT count(*) FROM asset_storage WHERE asset_id = $1 AND state = 'stored'", in.AssetID); n != 1 {
			t.Fatalf("round %d: stored records = %d", round, n)
		}
	}
}

// The Reader derives unresolved/failed for a record whose job ended
// without an outcome, without rewriting rows.
func TestIntegrationStorageEffectiveState(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "eff", "eff-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if rec, _ := f.store.ForJob(ctx, j.ID); rec.State != storage.StateUploading {
		t.Fatalf("in progress = %s", rec.State)
	}
	if _, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryPermanent, Code: "boom"}, 0); err != nil {
		t.Fatal(err)
	}
	rec, err := f.store.ForJob(ctx, j.ID)
	if err != nil || rec.State != storage.StateUnresolved || rec.UnresolvedReason != UnresolvedReasonJobEnded {
		t.Fatalf("effective = %+v %v", rec, err)
	}
	if s, _, _ := f.rawState(t, j.AssetID); s != "uploading" {
		t.Fatalf("read rewrote the row: %s", s)
	}
	// Without a send: failed.
	j2, st2, in2 := f.upload(t, "eff2", "eff2-bytes")
	l2 := f.lease(t, st2)
	if _, _, err := f.store.Open(ctx, l2, in2); err != nil {
		t.Fatal(err)
	}
	if _, err := f.steps.Fail(ctx, l2, jobs.Failure{Category: jobs.CategoryPermanent, Code: "boom"}, 0); err != nil {
		t.Fatal(err)
	}
	if rec, _ := f.store.ForJob(ctx, j2.ID); rec.State != storage.StateFailed {
		t.Fatalf("effective = %+v", rec)
	}
	for _, c := range []struct {
		raw    storage.State
		sends  int
		active bool
		want   storage.State
	}{
		{storage.StateStored, 1, false, storage.StateStored},
		{storage.StateFailed, 1, false, storage.StateFailed},
		{storage.StateUnresolved, 0, true, storage.StateUnresolved},
		{storage.StateUncertain, 1, true, storage.StateUncertain},
		{storage.StateUncertain, 1, false, storage.StateUnresolved},
		{storage.StateVerificationPending, 2, false, storage.StateUnresolved},
		{storage.StatePending, 0, false, storage.StateFailed},
	} {
		if got := EffectiveState(c.raw, c.sends, c.active); got != c.want {
			t.Errorf("EffectiveState(%s, %d, %v) = %s, want %s", c.raw, c.sends, c.active, got, c.want)
		}
	}
}

// Retry refuses a storage job that may hide a post; ReconcileStorage
// re-arms it with a fresh send budget.
func TestIntegrationStorageRetryAndReconcile(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "rec", "rec-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := f.store.MarkSending(ctx, l, op.ID, 2); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.store.Unresolved(ctx, l, op.ID, "upload_unresolved", "sends exhausted without a post", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryPermanent, Code: "upload_unresolved"}, 0); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot(t, j.ID)
	_, err = f.jobs.Retry(ctx, j.ID)
	wantErr(t, err, storage.ErrReconcileRequired)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused retry changed state")
	}
	for name, c := range map[string]struct {
		id, actor string
		want      error
	}{
		"bad actor":   {j.ID, "", jobs.ErrInvalidArgument},
		"space actor": {j.ID, "a b", jobs.ErrInvalidArgument},
		"unknown job": {"00000000-0000-4000-8000-0000000000ff", "admin", jobs.ErrNotFound},
		"p0 job":      {f.mustP0(t), "admin", jobs.ErrInvalidTransition},
	} {
		if _, err := f.jobs.ReconcileStorage(ctx, c.id, c.actor); !errors.Is(err, c.want) {
			t.Errorf("%s = %v, want %v", name, err, c.want)
		}
	}
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused reconcile changed state")
	}
	got, err := f.jobs.ReconcileStorage(ctx, j.ID, "admin")
	if err != nil || got.State != jobs.StatePending || got.RetryCount != 1 {
		t.Fatalf("reconcile = %+v %v", got, err)
	}
	if s := f.step(t, st.ID); s.State != jobs.StatePending || s.Attempt != 0 {
		t.Fatalf("step = %+v", s)
	}
	if s, sends, budget := f.rawState(t, j.AssetID); s != "uncertain" || sends != 2 || budget != 0 {
		t.Fatalf("storage after reconcile = %s %d %d", s, sends, budget)
	}
	if rec, _ := f.store.ForJob(ctx, j.ID); rec.State != storage.StateUncertain || rec.UnresolvedReason != "" {
		t.Fatalf("record after reconcile = %+v", rec)
	}
	var payload map[string]any
	if err := f.pool.QueryRow(ctx, `SELECT payload FROM job_events WHERE job_id = $1 AND type = $2`, j.ID, storage.EventReconcile).
		Scan(&payload); err != nil || payload["actor"] != "admin" {
		t.Fatalf("reconcile event = %v %v", payload, err)
	}
	if op, _ := f.store.OperationFor(ctx, j.AssetID, 1, testInstance); op.State != storage.OpUncertain {
		t.Fatalf("operation = %+v", op)
	}
	// Fresh budget: two more sends under max 2, then the limit again.
	l = f.lease(t, st)
	if _, _, err := f.store.Open(ctx, l, in); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		got, err := f.store.MarkSending(ctx, l, op.ID, 2)
		if err != nil || got.SendCount != 3+i {
			t.Fatalf("send after reconcile = %+v %v", got, err)
		}
	}
	_, err = f.store.MarkSending(ctx, l, op.ID, 2)
	wantErr(t, err, storage.ErrSendLimit)
	// Running: neither reconciled nor retried.
	_, err = f.jobs.ReconcileStorage(ctx, j.ID, "admin")
	wantErr(t, err, jobs.ErrInvalidTransition)
	f.observed(t, l, op.ID, 5)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(5, "rec-bytes")); err != nil {
		t.Fatal(err)
	}
	_, err = f.jobs.ReconcileStorage(ctx, j.ID, "admin")
	wantErr(t, err, jobs.ErrInvalidTransition)

	// A canceled storage job with an uncertain send is NOT reconciled: the
	// user's cancellation is respected, nothing changes, the input stays
	// retained.
	jc, stc, inc := f.upload(t, "rec-cancel", "rec-cancel-bytes")
	lc := f.lease(t, stc)
	opc, _, _ := f.store.Open(ctx, lc, inc)
	if _, err := f.store.MarkSending(ctx, lc, opc.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.jobs.RequestCancel(ctx, jc.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.steps.Fail(ctx, lc, jobs.Failure{Category: jobs.CategoryTransient, Code: "aborted"}, 0); err != nil {
		t.Fatal(err)
	}
	if got := f.job(t, jc.ID); got.State != jobs.StateCanceled {
		t.Fatalf("canceled job = %s", got.State)
	}
	if rec, _ := f.store.ForJob(ctx, jc.ID); rec.State != storage.StateUnresolved {
		t.Fatalf("canceled effective = %s", rec.State)
	}
	_, err = f.jobs.ReconcileStorage(ctx, jc.ID, "ops-admin")
	wantErr(t, err, jobs.ErrCanceled)
	if got := f.job(t, jc.ID); got.State != jobs.StateCanceled || got.CancelRequestedAt == nil {
		t.Fatalf("canceled job changed: %+v", got)
	}
	if rec, _ := f.store.ForJob(ctx, jc.ID); rec.State != storage.StateUnresolved || rec.StagingReleased {
		t.Fatalf("canceled storage changed: %+v", rec)
	}

	// Retry stays available for a storage job that definitively failed
	// (nothing created) or never sent.
	jf, stf, inf := f.upload(t, "rec-failed", "rec-failed-bytes")
	lf := f.lease(t, stf)
	opf, _, _ := f.store.Open(ctx, lf, inf)
	if _, err := f.store.MarkSending(ctx, lf, opf.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, lf, opf.ID, storage.Observation{State: storage.OpFailed, Code: "booru_invalid"}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.steps.Fail(ctx, lf, jobs.Failure{Category: jobs.CategoryPermanent, Code: "booru_invalid"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.jobs.Retry(ctx, jf.ID); err != nil {
		t.Fatalf("retry of a failed upload = %v", err)
	}
	// After Retry the failed operation may send again.
	lf = f.lease(t, stf)
	if _, err := f.store.MarkSending(ctx, lf, opf.ID, 3); err != nil {
		t.Fatalf("send after retry = %v", err)
	}
	// P0 retry is unchanged.
	_, p0s := f.createJob(t, "p0-retry", 1)
	pl := f.claim(t, f.queue(t, p0s.ID), "w", time.Minute)
	if _, err := f.steps.Fail(ctx, pl, jobs.Failure{Category: jobs.CategoryPermanent, Code: "x"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.jobs.Retry(ctx, p0s.JobID); err != nil {
		t.Fatalf("p0 retry = %v", err)
	}
}

func (f *storageFixture) mustP0(t *testing.T) string {
	t.Helper()
	j, _ := f.createJob(t, "p0-"+t.Name(), 3)
	return j.ID
}

// ageStored makes every timestamp release looks at older than retention.
func (f *storageFixture) ageAll(t *testing.T, assetID string) {
	t.Helper()
	ctx := testCtx(t)
	for _, q := range []string{
		`UPDATE jobs SET updated_at = now() - interval '2 hours' WHERE asset_id = $1`,
		`UPDATE asset_revisions SET created_at = now() - interval '2 hours' WHERE asset_id = $1`,
		`UPDATE asset_storage SET updated_at = now() - interval '2 hours' WHERE asset_id = $1`,
	} {
		if _, err := f.pool.Exec(ctx, q, assetID); err != nil {
			t.Fatal(err)
		}
	}
}

// storeInput runs a storage job to stored with the given read-back bytes.
func (f *storageFixture) storeInput(t *testing.T, key, data, storedData string, post int64) (jobs.Job, storage.Input) {
	t.Helper()
	ctx := testCtx(t)
	j, st, in := f.upload(t, key, data)
	if data != storedData {
		in.MediaType = "image/jpeg" // only a JPEG may be stored transformed
	}
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, post)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(post, storedData)); err != nil {
		t.Fatal(err)
	}
	return j, in
}

func releasable(list []jobs.StagedRevision, assetID string) bool {
	for _, sr := range list {
		if sr.AssetID == assetID {
			return true
		}
	}
	return false
}

func TestIntegrationStorageStagingRelease(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)

	plain, _ := f.storeInput(t, "plain", "plain-bytes", "plain-bytes", 1)
	trans, _ := f.storeInput(t, "trans", "trans-bytes", "trans-stripped", 2)

	// Within retention: neither listed nor released.
	if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 100); releasable(l, plain.AssetID) {
		t.Fatal("listed within retention")
	}
	if ok, err := f.staging.ReleaseStaged(ctx, plain.AssetID, 1, time.Hour, time.Hour, false); err != nil || ok {
		t.Fatalf("released within retention: %v %v", ok, err)
	}
	f.ageAll(t, plain.AssetID)
	f.ageAll(t, trans.AssetID)

	// Transformed inputs only with ReleaseTransformed.
	l, err := f.staging.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 100)
	if err != nil || !releasable(l, plain.AssetID) || releasable(l, trans.AssetID) {
		t.Fatalf("releasable = %+v %v", l, err)
	}
	if ok, _ := f.staging.ReleaseStaged(ctx, trans.AssetID, 1, time.Hour, time.Hour, false); ok {
		t.Fatal("transformed input released by default")
	}
	if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, true, nil, 100); !releasable(l, trans.AssetID) {
		t.Fatal("transformed input not listed with release_transformed")
	}

	before, _ := f.assets.Get(ctx, plain.AssetID)
	if ok, err := f.staging.ReleaseStaged(ctx, plain.AssetID, 1, time.Hour, time.Hour, false); err != nil || !ok {
		t.Fatalf("release = %v %v", ok, err)
	}
	if ok, err := f.staging.ReleaseStaged(ctx, plain.AssetID, 1, time.Hour, time.Hour, false); err != nil || ok {
		t.Fatalf("second release = %v %v", ok, err)
	}
	if ok, err := f.staging.ReleaseStaged(ctx, trans.AssetID, 1, time.Hour, time.Hour, true); err != nil || !ok {
		t.Fatalf("release transformed = %v %v", ok, err)
	}
	// The asset lives on (Booru-backed): not deleted, generation unchanged.
	after, _ := f.assets.Get(ctx, plain.AssetID)
	if after.Lifecycle != jobs.AssetActive || after.RevisionLifecycle != jobs.RevisionActive || after.Generation != before.Generation {
		t.Fatalf("released asset = %+v (before %+v)", after, before)
	}
	rec, _ := f.store.ForRevision(ctx, plain.AssetID, 1)
	if !rec.StagingReleased || rec.State != storage.StateStored {
		t.Fatalf("record = %+v", rec)
	}
	if n := f.eventCount(t, plain.ID, storage.EventReleased); n != 1 {
		t.Fatalf("released events = %d", n)
	}
	m, _ := f.staging.LookupStaged(ctx, []string{"up/plain.png"})
	if r, ok := m["up/plain.png"]; !ok || r.Active || r.Referenced {
		t.Fatalf("lookup after release = %+v", m)
	}
	if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 100); releasable(l, plain.AssetID) {
		t.Fatal("released input listed again")
	}
	// No new job and no retry on the released input.
	nj, _ := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: "after-release",
		AssetID: plain.AssetID, AssetRevision: 1})
	_, _, err = f.jobs.Create(ctx, nj)
	wantErr(t, err, jobs.ErrInputInvalidated)

	// A non-terminal job on a stored revision blocks release.
	busy, in := f.storeInput(t, "busy", "busy-bytes", "busy-bytes", 3)
	f.secondJob(t, "busy-2", in)
	f.ageAll(t, busy.AssetID)
	if ok, _ := f.staging.ReleaseStaged(ctx, busy.AssetID, 1, time.Hour, time.Hour, false); ok {
		t.Fatal("released while a job references it")
	}
	if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 100); releasable(l, busy.AssetID) {
		t.Fatal("listed while a job references it")
	}
}

// No storage state other than stored is ever released, and such inputs are
// always retained by the orphan sweep (LookupStaged Active), even when the
// revision was invalidated or the job ended.
func TestIntegrationStorageNeverReleasedUnlessStored(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	type setup func(l jobs.Lease, op storage.Operation)
	cases := map[string]setup{
		"no record": nil,
		"pending":   func(jobs.Lease, storage.Operation) {},
		"uploading": func(l jobs.Lease, op storage.Operation) {
			if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
				t.Fatal(err)
			}
		},
		"uncertain": func(l jobs.Lease, op storage.Operation) {
			_, _ = f.store.MarkSending(ctx, l, op.ID, 3)
			if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "c"}); err != nil {
				t.Fatal(err)
			}
		},
		"verification_pending": func(l jobs.Lease, op storage.Operation) {
			if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 9,
				Provenance: storage.ProvenanceCreated}); err != nil {
				t.Fatal(err)
			}
		},
		"failed": func(l jobs.Lease, op storage.Operation) {
			if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpFailed, Code: "booru_invalid"}); err != nil {
				t.Fatal(err)
			}
		},
		"unresolved": func(l jobs.Lease, op storage.Operation) {
			if err := f.store.Unresolved(ctx, l, op.ID, "upload_unresolved", "contradictory evidence", nil); err != nil {
				t.Fatal(err)
			}
		},
	}
	i := 0
	for name, set := range cases {
		i++
		key := fmt.Sprintf("never-%d", i)
		j, st, in := f.upload(t, key, "never-bytes-"+name)
		l := f.lease(t, st)
		if set != nil {
			op, _, err := f.store.Open(ctx, l, in)
			if err != nil {
				t.Fatal(err)
			}
			set(l, op)
		}
		// The job ends (failed), the revision is invalidated, everything aged.
		if _, err := f.steps.Fail(ctx, l, jobs.Failure{Category: jobs.CategoryPermanent, Code: "x"}, 0); err != nil {
			t.Fatal(err)
		}
		if err := f.assets.InvalidateRevision(ctx, j.AssetID, 1); err != nil {
			t.Fatal(err)
		}
		f.ageAll(t, j.AssetID)
		for _, rt := range []bool{false, true} {
			if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, rt, nil, 100); releasable(l, j.AssetID) {
				t.Errorf("%s: listed", name)
			}
			if ok, err := f.staging.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, rt); err != nil || ok {
				t.Errorf("%s: release = %v %v", name, ok, err)
			}
		}
		ref := "up/" + key + ".png"
		m, err := f.staging.LookupStaged(ctx, []string{ref})
		if err != nil || !m[ref].Active {
			t.Errorf("%s: orphan sweep would remove the input: %+v %v", name, m, err)
		}
		if n := f.count(t, "SELECT count(*) FROM asset_storage WHERE asset_id = $1 AND staging_released", j.AssetID); n != 0 {
			t.Errorf("%s: released flag set", name)
		}
	}
}

// staged_upload binds only p1-storage-v1 and staged_mock never does; owner
// access is the staged_mock rule.
func TestIntegrationStorageCreateStaged(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	_, _, err := f.jobs.CreateStaged(ctx, uploadContent("up/p0.png", "x"), stagedBuilder("p0-upload", [32]byte{1}))
	wantErr(t, err, jobs.ErrInvalidArgument)
	_, _, err = f.jobs.CreateStaged(ctx, stagedContent("mk/p1.png", "x"), uploadBuilder("client", "p1-mock"))
	wantErr(t, err, jobs.ErrInvalidArgument)
	if n := f.count(t, "SELECT count(*) FROM assets WHERE source_type <> 'fixture'"); n != 0 {
		t.Fatalf("refused uploads left %d assets", n)
	}
	j, _, in := f.upload(t, "own", "own-bytes")
	// Replay returns the same job and rolls back the new asset.
	j2, created, err := f.jobs.CreateStaged(ctx, uploadContent("up/own-2.png", "own-bytes"), uploadBuilder("client", "own"))
	if err != nil || created || j2.ID != j.ID {
		t.Fatalf("replay = %v %v", created, err)
	}
	nj := func(p, key string, admin bool) jobs.NewJob {
		n, _ := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: p, Scope: "POST/v1/jobs", IdempotencyKey: key,
			AssetID: in.AssetID, AssetRevision: 1})
		n.AnyStagedOwner = admin
		return n
	}
	_, _, err = f.jobs.Create(ctx, nj("other", "o", false))
	wantErr(t, err, jobs.ErrNotFound)
	if _, created, err := f.jobs.Create(ctx, nj("admin", "a", true)); err != nil || !created {
		t.Fatalf("admin = %v %v", created, err)
	}
	if _, created, err := f.jobs.Create(ctx, nj("client", "c", false)); err != nil || !created {
		t.Fatalf("owner = %v %v", created, err)
	}
}

func TestIntegrationStorageHeartbeatRoles(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(f.pool)
	ing := newBeat(t, "worker-ingestion", heartbeat.StatusReady)
	emb := newBeat(t, "worker-embedding", heartbeat.StatusReady)
	for _, b := range []heartbeat.Beat{ing, emb} {
		if err := hs.Upsert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	_, st, _ := f.upload(t, "hb", "hb-bytes")
	f.claim(t, f.queue(t, st.ID), heartbeat.LeaseOwner("worker-ingestion", ing.InstanceID), time.Minute)
	ws, orphans, err := hs.Workers(ctx, 10)
	if err != nil || len(ws) != 2 || len(orphans) != 0 {
		t.Fatalf("workers = %+v orphans = %+v %v", ws, orphans, err)
	}
	roles := map[string]heartbeat.Worker{}
	for _, w := range ws {
		roles[w.Role] = w
	}
	if w := roles["worker-ingestion"]; w.ActiveSteps != 1 || w.LeaseOwner != "worker-ingestion-"+ing.InstanceID {
		t.Fatalf("ingestion worker = %+v", w)
	}
	if w := roles["worker-embedding"]; w.ActiveSteps != 0 {
		t.Fatalf("embedding worker = %+v", w)
	}
	ov, err := hs.Overview(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range ov.Roles {
		if r.Role == "worker-ingestion" && r.Ready == 1 {
			found = true
		}
	}
	if !found {
		t.Fatalf("overview roles = %+v", ov.Roles)
	}
}

// The 0007 amendment keeps the per-budget count within the cumulative one.
func TestIntegrationStorageSendBudgetCheck(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	_, st, in := f.upload(t, "chk", "chk-bytes")
	op, _, err := f.store.Open(ctx, f.lease(t, st), in)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.pool.Exec(ctx, `UPDATE booru_upload_operations SET sends_since_reconcile = 1 WHERE id = $1`, op.ID)
	wantErr(t, mapErr(err), jobs.ErrInvalidArgument)
}

// Release of a stored staged_upload and a new job on it serialize: never
// both, never neither.
func TestIntegrationStorageReleaseRacesCreate(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	for i := range 8 {
		j, in := f.storeInput(t, fmt.Sprintf("rr-%d", i), fmt.Sprintf("rr-bytes-%d", i), fmt.Sprintf("rr-bytes-%d", i), int64(i+1))
		f.ageAll(t, j.AssetID)
		nj, _ := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs",
			IdempotencyKey: fmt.Sprintf("rr-new-%d", i), AssetID: in.AssetID, AssetRevision: 1})
		var wg sync.WaitGroup
		var released bool
		var relErr, createErr error
		wg.Go(func() { released, relErr = f.staging.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false) })
		wg.Go(func() { _, _, createErr = f.jobs.Create(ctx, nj) })
		wg.Wait()
		if relErr != nil {
			t.Fatal(relErr)
		}
		switch {
		case released && createErr == nil:
			t.Fatalf("round %d: released although a job was created", i)
		case !released && createErr != nil:
			t.Fatalf("round %d: neither released nor created: %v", i, createErr)
		case released && !errors.Is(createErr, jobs.ErrInputInvalidated):
			t.Fatalf("round %d: create error = %v", i, createErr)
		}
	}
}

// A send that never left is withdrawn: it does not use the budget and
// returns the record to pending (or uncertain when an earlier send stays
// recorded).
func TestIntegrationStorageSendWithdrawn(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "wd", "wd-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	pending := storage.Observation{State: storage.OpPending, Code: "booru_unavailable", Evidence: json.RawMessage(`{"phase":"connect"}`)}
	// Nothing to withdraw before a send.
	_, err = f.store.Observe(ctx, l, op.ID, pending)
	wantErr(t, err, jobs.ErrInvalidTransition)
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpPending, Code: "c", PostID: 1}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("pending with post = %v", err)
	}
	for range 3 { // max 1 send, yet three withdrawn sends never exhaust it
		if _, err := f.store.MarkSending(ctx, l, op.ID, 1); err != nil {
			t.Fatal(err)
		}
		got, err := f.store.Observe(ctx, l, op.ID, pending)
		if err != nil || got.State != storage.OpPending || got.SendCount != 0 {
			t.Fatalf("withdraw = %+v %v", got, err)
		}
		if s, sends, budget := f.rawState(t, j.AssetID); s != "pending" || sends != 0 || budget != 0 {
			t.Fatalf("after withdraw = %s %d %d", s, sends, budget)
		}
	}
	if n := f.eventCount(t, j.ID, EventStorageSendWithdrawn); n != 3 {
		t.Fatalf("withdrawn events = %d", n)
	}
	// An earlier uncertain send stays recorded.
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "booru_uncertain"}); err != nil {
		t.Fatal(err)
	}
	_, err = f.store.Observe(ctx, l, op.ID, pending)
	wantErr(t, err, jobs.ErrInvalidTransition) // uncertain, not sending
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	got, err := f.store.Observe(ctx, l, op.ID, pending)
	if err != nil || got.State != storage.OpUncertain || got.SendCount != 1 {
		t.Fatalf("withdraw after uncertain = %+v %v", got, err)
	}
	if s, sends, budget := f.rawState(t, j.AssetID); s != "uncertain" || sends != 1 || budget != 1 {
		t.Fatalf("after second withdraw = %s %d %d", s, sends, budget)
	}
}

// The first observed provenance wins; a replay may omit the post status.
func TestIntegrationStorageProvenanceFirstWins(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	_, st, in := f.upload(t, "prov", "prov-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 77, Provenance: storage.ProvenanceCreated}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 77, Provenance: storage.ProvenanceReconciled}); err != nil {
		t.Fatal(err)
	}
	c := stored(77, "prov-bytes")
	c.Provenance = storage.ProvenanceReconciled
	c.PostStatus = ""
	rec, err := f.store.CompleteStored(ctx, l, op.ID, c)
	if err != nil || rec.Provenance != storage.ProvenanceCreated {
		t.Fatalf("complete = %+v %v", rec, err)
	}
	// Replay by a second job with an empty post status is idempotent.
	_, st2 := f.secondJob(t, "prov-2", in)
	l2 := f.lease(t, st2)
	if _, _, err := f.store.Open(ctx, l2, in); err != nil {
		t.Fatal(err)
	}
	if rec, err := f.store.CompleteStored(ctx, l2, op.ID, c); err != nil || rec.Provenance != storage.ProvenanceCreated {
		t.Fatalf("replay = %+v %v", rec, err)
	}
}

// failStep fails the attempt's step permanently (the ingestion step ended).
func (f *storageFixture) failStep(t *testing.T, l jobs.Lease, code string) {
	t.Helper()
	if _, err := f.steps.Fail(testCtx(t), l, jobs.Failure{Category: jobs.CategoryPermanent, Code: code}, 0); err != nil {
		t.Fatal(err)
	}
}

// An operator reconcile never resets an operation whose post is known
// (uploaded) nor its verification_pending record: the next attempt only
// verifies and binds that post.
func TestIntegrationStorageReconcileKeepsUploaded(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "keep", "keep-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, 77)
	// The step ends before verification (e.g. a store outage on its last
	// attempt).
	f.failStep(t, l, "store_unavailable")
	if _, err := f.jobs.ReconcileStorage(ctx, j.ID, "admin"); err != nil {
		t.Fatalf("reconcile = %v", err)
	}
	got, err := f.store.OperationFor(ctx, j.AssetID, 1, testInstance)
	if err != nil || got.State != storage.OpUploaded || got.PostID != 77 || got.SendCount != 1 {
		t.Fatalf("operation after reconcile = %+v %v", got, err)
	}
	if s, _, budget := f.rawState(t, j.AssetID); s != string(storage.StateVerificationPending) || budget != 0 {
		t.Fatalf("storage after reconcile = %s (budget %d)", s, budget)
	}
	// A different post is still refused; the known one is bound.
	l = f.lease(t, st)
	if _, _, err := f.store.Open(ctx, l, in); err != nil {
		t.Fatal(err)
	}
	_, err = f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUploaded, PostID: 78,
		Provenance: storage.ProvenanceReconciled})
	wantErr(t, err, jobs.ErrConflict)
	rec, err := f.store.CompleteStored(ctx, l, op.ID, stored(77, "keep-bytes"))
	if err != nil || rec.State != storage.StateStored || rec.PostID != 77 || rec.Provenance != storage.ProvenanceCreated {
		t.Fatalf("complete after reconcile = %+v %v", rec, err)
	}
}

// Reconcile applies only where a send may have created a post; a failed or
// pending storage without any send (or no record at all) is refused, and
// nothing changes — including the cancel request.
func TestIntegrationStorageReconcileNotApplicable(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)

	// Opened, never sent, step failed: effective failed, zero sends.
	j, st, in := f.upload(t, "zero", "zero-bytes")
	l := f.lease(t, st)
	if _, _, err := f.store.Open(ctx, l, in); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, l, "input_format_unsupported")
	before := f.snapshot(t, j.ID)
	_, err := f.jobs.ReconcileStorage(ctx, j.ID, "admin")
	wantErr(t, err, jobs.ErrInvalidTransition)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused reconcile changed state")
	}
	// A plain retry is the way.
	if _, err := f.jobs.Retry(ctx, j.ID); err != nil {
		t.Fatalf("retry = %v", err)
	}

	// Rejected by the Booru (operation failed after one send): nothing was
	// created; refused too.
	jf, stf, inf := f.upload(t, "rejected", "rejected-bytes")
	lf := f.lease(t, stf)
	opf, _, _ := f.store.Open(ctx, lf, inf)
	if _, err := f.store.MarkSending(ctx, lf, opf.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Observe(ctx, lf, opf.ID, storage.Observation{State: storage.OpFailed, Code: "booru_invalid"}); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, lf, "booru_invalid")
	_, err = f.jobs.ReconcileStorage(ctx, jf.ID, "admin")
	wantErr(t, err, jobs.ErrInvalidTransition)

	// Canceled before the ingestion opened its storage (no record): refused
	// (a canceled job is never revived) and the cancel request stays.
	jc, stc, _ := f.upload(t, "never", "never-bytes")
	lc := f.lease(t, stc)
	if _, err := f.jobs.RequestCancel(ctx, jc.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.steps.Fail(ctx, lc, jobs.Failure{Category: jobs.CategoryTransient, Code: "aborted"}, 0); err != nil {
		t.Fatal(err)
	}
	before = f.snapshot(t, jc.ID)
	_, err = f.jobs.ReconcileStorage(ctx, jc.ID, "admin")
	wantErr(t, err, jobs.ErrCanceled)
	if f.snapshot(t, jc.ID) != before || f.job(t, jc.ID).CancelRequestedAt == nil {
		t.Fatal("refused reconcile changed state or cleared the cancel request")
	}
}

// CompleteStored binds only a post the operation observed (uploaded), or
// replays through a verified operation; a PNG is bound only byte-identical.
func TestIntegrationStorageCompleteRequiresObservedPost(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, st, in := f.upload(t, "unobserved", "unobserved-bytes")
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	before := f.snapshot(t, j.ID)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(9, "unobserved-bytes")) // pending
	wantErr(t, err, jobs.ErrInvalidTransition)
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	before = f.snapshot(t, j.ID)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(9, "unobserved-bytes")) // sending
	wantErr(t, err, jobs.ErrInvalidTransition)
	if _, err := f.store.Observe(ctx, l, op.ID, storage.Observation{State: storage.OpUncertain, Code: "booru_uncertain"}); err != nil {
		t.Fatal(err)
	}
	before = f.snapshot(t, j.ID)
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(9, "unobserved-bytes")) // uncertain
	wantErr(t, err, jobs.ErrInvalidTransition)
	if f.snapshot(t, j.ID) != before {
		t.Fatal("refused complete changed state")
	}
	f.observed(t, l, op.ID, 9)
	// A PNG record with other stored bytes is never bound.
	_, err = f.store.CompleteStored(ctx, l, op.ID, stored(9, "other-bytes"))
	wantErr(t, err, jobs.ErrConflict)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(9, "unobserved-bytes")); err != nil {
		t.Fatal(err)
	}
}

// POST /v1/jobs semantics: a P0 job never binds a staged_upload input and
// a p1-storage-v1 job only a staged_upload input.
func TestIntegrationStorageCreatePlanSourceMismatch(t *testing.T) {
	f := newStorageFixture(t)
	ctx := testCtx(t)
	j, _, in := f.upload(t, "src", "src-bytes")
	_ = j
	p0 := f.newJobRequest("p0-on-upload", 3)
	p0.Principal, p0.AssetID, p0.AssetRevision = "client", in.AssetID, 1
	before := f.count(t, "SELECT count(*) FROM jobs")
	_, _, err := f.jobs.Create(ctx, p0)
	wantErr(t, err, jobs.ErrPlanSourceMismatch)
	wantErr(t, err, jobs.ErrInvalidArgument)
	// Another principal still gets not found (access before the source).
	p0.Principal, p0.IdempotencyKey = "other", "p0-other"
	_, _, err = f.jobs.Create(ctx, p0)
	wantErr(t, err, jobs.ErrNotFound)

	p1, err := jobs.P1StoragePlan().NewJob(jobs.Submission{Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: "p1-on-fixture",
		AssetID: f.asset.ID, AssetRevision: f.asset.Revision})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = f.jobs.Create(ctx, p1)
	wantErr(t, err, jobs.ErrPlanSourceMismatch)
	if n := f.count(t, "SELECT count(*) FROM jobs"); n != before {
		t.Fatalf("jobs = %d, want %d", n, before)
	}
	// The matching plan is accepted.
	if _, _, err := f.jobs.Create(ctx, f.newJobRequest("p0-on-fixture", 3)); err != nil {
		t.Fatalf("P0 on fixture = %v", err)
	}
}
