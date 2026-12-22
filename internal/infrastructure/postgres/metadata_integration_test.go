package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// --- metadata fixture -----------------------------------------------------------

type metadataFixture struct {
	*storageFixture
	meta *MetadataStore
}

func newMetadataFixture(t *testing.T) *metadataFixture {
	t.Helper()
	sf := newStorageFixture(t)
	return &metadataFixture{storageFixture: sf, meta: NewMetadataStore(sf.pool)}
}

// storedMD5 is the Booru MD5 recorded by stored().
var storedMD5 = strings.Repeat("ab", 16)

func v2Builder(principal, key string) func(string, int) (jobs.NewJob, error) {
	return func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P1StorageMetadataPlan().NewStagedJob(jobs.Submission{Principal: principal, Scope: "POST/v1/uploads",
			IdempotencyKey: key, AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("upload-v2-"+key)))
	}
}

func (f *metadataFixture) stepsByName(t *testing.T, jobID string) map[string]jobs.Step {
	t.Helper()
	steps, err := f.jobs.Steps(testCtx(t), jobID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]jobs.Step{}
	for _, s := range steps {
		out[s.Name] = s
	}
	return out
}

// uploadV2 accepts a staged_upload under p1-storage-v2.
func (f *metadataFixture) uploadV2(t *testing.T, key, data string) (jobs.Job, storage.Input) {
	t.Helper()
	j, created, err := f.jobs.CreateStaged(testCtx(t), uploadContent("up/"+key+".png", data), v2Builder("client", key))
	if err != nil || !created {
		t.Fatalf("create v2 upload: %v %v", created, err)
	}
	return j, storage.Input{AssetID: j.AssetID, AssetRevision: 1, Instance: testInstance,
		UploadSHA256: sha256.Sum256([]byte(data)), UploadSize: int64(len(data)), MediaType: "image/png"}
}

// ingest runs the ingestion step of a storage job to stored at post.
func (f *metadataFixture) ingest(t *testing.T, st jobs.Step, in storage.Input, data string, post int64) {
	t.Helper()
	ctx := testCtx(t)
	l := f.lease(t, st)
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.observed(t, l, op.ID, post)
	if _, err := f.store.CompleteStored(ctx, l, op.ID, stored(post, data)); err != nil {
		t.Fatal(err)
	}
}

// storeV2 runs a p1-storage-v2 job's ingestion to stored and returns the
// job and its (pending) metadata step.
func (f *metadataFixture) storeV2(t *testing.T, key, data string, post int64) (jobs.Job, jobs.Step) {
	t.Helper()
	j, in := f.uploadV2(t, key, data)
	f.ingest(t, f.stepsByName(t, j.ID)[jobs.P1IngestionStep], in, data, post)
	return j, f.stepsByName(t, j.ID)[jobs.P1MetadataStep]
}

func (f *metadataFixture) metaLease(t *testing.T, st jobs.Step) jobs.Lease {
	t.Helper()
	return f.claim(t, f.queue(t, st.ID), heartbeat.LeaseOwner("worker-metadata", "00000000-0000-4000-8000-000000000002"), time.Minute)
}

// refresh creates a refresh job (owner "client") and claims its step.
func (f *metadataFixture) refresh(t *testing.T, key, assetID string) (jobs.Job, jobs.Lease) {
	t.Helper()
	j, created, err := f.jobs.CreateMetadataRefresh(testCtx(t), "client", false, assetID, 1, key, "")
	if err != nil || !created {
		t.Fatalf("refresh: %v %v", created, err)
	}
	return j, f.metaLease(t, f.stepsByName(t, j.ID)[jobs.P1MetadataStep])
}

func snap(post int64, tags ...string) metadata.Snapshot {
	return metadata.Snapshot{Instance: testInstance, PostID: post, Tags: tags,
		TagTypes: booru.TagTypes{}, Source: "https://example.invalid/src", Rating: booru.RatingSafe,
		Status: booru.PostActive, Width: 10, Height: 20, FileSize: 123, FileExt: "png", MD5: storedMD5,
		UpstreamCreatedAt: time.Unix(1700000000, 0).UTC(), UpstreamUpdatedAt: time.Unix(1700000100, 0).UTC(), Change: 5}
}

// metaSnapshot captures every metadata-, storage- and job-related row.
func (f *metadataFixture) metaSnapshot(t *testing.T, jobID string) string {
	t.Helper()
	var s string
	err := f.pool.QueryRow(testCtx(t), `SELECT concat_ws('|',
		(SELECT coalesce(json_agg(m ORDER BY m.booru_post_id, m.metadata_version)::text, '') FROM booru_post_metadata m),
		(SELECT coalesce(json_agg(a ORDER BY a.asset_id)::text, '') FROM asset_metadata a)) || '|'`).Scan(&s)
	if err != nil {
		t.Fatal(err)
	}
	return s + f.snapshot(t, jobID)
}

func (f *metadataFixture) storageRows(t *testing.T) string {
	t.Helper()
	var s string
	if err := f.pool.QueryRow(testCtx(t), `SELECT concat_ws('|',
		(SELECT coalesce(json_agg(s ORDER BY s.asset_id)::text, '') FROM asset_storage s),
		(SELECT coalesce(json_agg(o ORDER BY o.id)::text, '') FROM booru_upload_operations o))`).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func (f *metadataFixture) versions(t *testing.T, post int64) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM booru_post_metadata m JOIN booru_posts p ON p.id = m.booru_post_id
		WHERE p.external_post_id = $1`, post)
}

func (f *metadataFixture) currentVersion(t *testing.T, post int64) int {
	t.Helper()
	return f.count(t, `SELECT coalesce(current_metadata_version, 0) FROM booru_posts WHERE external_post_id = $1`, post)
}

// --- tests ----------------------------------------------------------------------

// p1-storage-v2: metadata after verified storage, snapshot recorded,
// storage untouched, job succeeded, readers agree.
func TestIntegrationMetadataApply(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "apply", "apply-bytes", 41)
	if js, _ := f.jobs.Get(ctx, j.ID); js.State.Terminal() {
		t.Fatalf("v2 job ended before metadata: %s", js.State)
	}
	// Not acquired yet: stored, no attempt succeeded.
	rec, err := f.meta.ForRevision(ctx, j.AssetID, 1)
	if err != nil || rec.State != metadata.StateNotAcquired || rec.Version != 0 || rec.Snapshot != nil || rec.PostID != 41 {
		t.Fatalf("before = %+v %v", rec, err)
	}
	storageBefore := f.storageRows(t)
	l := f.metaLease(t, ms)
	tg, err := f.meta.Target(ctx, l)
	if err != nil || tg.Instance != testInstance || tg.PostID != 41 || tg.StoredMD5 != storedMD5 {
		t.Fatalf("target = %+v %v", tg, err)
	}
	s := snap(41, "cat", "solo", "tail")
	s.TagTypes = booru.TagTypes{"cat": "general", "solo": "general"}
	app, err := f.meta.Apply(ctx, l, s)
	if err != nil || !app.NewVersion || app.Record.Version != 1 || app.Record.State != metadata.StateAvailable {
		t.Fatalf("apply = %+v %v", app, err)
	}
	got := app.Record.Snapshot
	if got == nil || got.Digest() != s.Digest() || *app.Record.Digest != s.Digest() || len(got.TagTypes) != 2 ||
		!got.UpstreamUpdatedAt.Equal(s.UpstreamUpdatedAt) || app.Record.ObservedAt == nil || app.Record.LastSuccessAt == nil {
		t.Fatalf("snapshot = %+v (want digest of %+v)", app.Record, s)
	}
	if f.storageRows(t) != storageBefore {
		t.Fatal("metadata changed storage")
	}
	if js, _ := f.jobs.Get(ctx, j.ID); js.State != jobs.StateSucceeded {
		t.Fatalf("job = %s", js.State)
	}
	if n := f.eventCount(t, j.ID, metadata.EventAcquired); n != 1 {
		t.Fatalf("acquired events = %d", n)
	}
	if f.currentVersion(t, 41) != 1 {
		t.Fatal("post current version not set")
	}
	byJob, err := f.meta.ForJob(ctx, j.ID)
	if err != nil || byJob.Version != 1 || byJob.Snapshot.Digest() != s.Digest() {
		t.Fatalf("for job = %+v %v", byJob, err)
	}
	if sr, err := f.store.ForJob(ctx, j.ID); err != nil || sr.State != storage.StateStored {
		t.Fatalf("storage for v2 job = %+v %v", sr, err)
	}
	// A duplicate delivery of the same commit is fenced; nothing changes.
	before := f.metaSnapshot(t, j.ID)
	_, err = f.meta.Apply(ctx, l, s)
	wantErr(t, err, jobs.ErrFenced)
	if f.metaSnapshot(t, j.ID) != before {
		t.Fatal("duplicate apply changed state")
	}
	// Plan and step checks.
	_, err = f.meta.ForJob(ctx, f.mustP0(t))
	wantErr(t, err, jobs.ErrNotFound)
}

// An identical snapshot creates no version (last observation advances);
// tag, rating and source-only changes create versions even with an
// unchanged change sequence; A -> B -> A records three versions; an older
// observation never replaces the current snapshot.
func TestIntegrationMetadataVersions(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "ver", "ver-bytes", 42)
	a := snap(42, "cat")
	if _, err := f.meta.Apply(ctx, f.metaLease(t, ms), a); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE booru_post_metadata SET last_observed_at = now() - interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	var oldObserved time.Time
	_ = f.pool.QueryRow(ctx, `SELECT last_observed_at FROM booru_post_metadata`).Scan(&oldObserved)

	apply := func(key string, s metadata.Snapshot) metadata.Applied {
		t.Helper()
		_, l := f.refresh(t, key, j.AssetID)
		app, err := f.meta.Apply(ctx, l, s)
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		return app
	}
	same := apply("same", a)
	if same.NewVersion || same.Record.Version != 1 || f.versions(t, 42) != 1 || !same.Record.ObservedAt.After(oldObserved) {
		t.Fatalf("identical = %+v (versions %d)", same, f.versions(t, 42))
	}
	rated := a
	rated.Rating = booru.RatingQuestionable
	if app := apply("rating", rated); !app.NewVersion || app.Record.Version != 2 {
		t.Fatalf("rating change = %+v", app)
	}
	src := rated
	src.Source = "https://example.invalid/other" // change seq and updated_at unchanged
	if app := apply("source", src); !app.NewVersion || app.Record.Version != 3 {
		t.Fatalf("source-only change = %+v", app)
	}
	tagged := src
	tagged.Tags = []string{"cat", "dog"}
	if app := apply("tags", tagged); !app.NewVersion || app.Record.Version != 4 {
		t.Fatalf("tag change = %+v", app)
	}
	back := tagged
	back.Tags = []string{"cat"}
	back.Rating, back.Source = a.Rating, a.Source // digest of version 1 again
	if back.Digest() != a.Digest() {
		t.Fatal("test snapshot should equal a")
	}
	if app := apply("back", back); !app.NewVersion || app.Record.Version != 5 || f.currentVersion(t, 42) != 5 {
		t.Fatalf("A -> ... -> A = %+v", app)
	}
	older := tagged
	older.Change = 4 // observed before the current snapshot
	app := apply("older", older)
	if app.NewVersion || app.Record.Version != 5 || f.versions(t, 42) != 5 {
		t.Fatalf("older observation = %+v", app)
	}
	olderTime := tagged
	olderTime.UpstreamUpdatedAt = a.UpstreamUpdatedAt.Add(-time.Minute)
	if app := apply("older-time", olderTime); app.NewVersion || app.Record.Version != 5 {
		t.Fatalf("older update time = %+v", app)
	}
	// Empty tags: available with zero tags, a distinct version.
	empty := a
	empty.Tags = nil
	app = apply("empty", empty)
	if !app.NewVersion || app.Record.State != metadata.StateAvailable || app.Record.Snapshot == nil ||
		len(app.Record.Snapshot.Tags) != 0 || app.Record.Snapshot.Tags == nil {
		t.Fatalf("empty tags = %+v", app.Record)
	}
	rec, _ := f.meta.ForRevision(ctx, j.AssetID, 1)
	if rec.Version != 6 || rec.Snapshot.Digest() != empty.Digest() {
		t.Fatalf("read = %+v", rec)
	}
}

// Stale observations never overwrite newer snapshots and genuine changes
// are never dropped (metadata.Superseded). Every FetchedAt is the
// database time of the attempt's Target (ReadAt), recorded with the
// version it creates (fetch_started_at): a read that started before the
// current version's read, with no ordering signal, is superseded (the
// current version stays, only last_attempt_at advances, the event reports
// the current digest), also as a revision's first attempt; a read that
// started later is recorded even when it commits after an older read;
// contradictory signals record a new version; clearly older signals are
// superseded; a sequential A -> B -> A with equal signals records three
// versions.
func TestIntegrationMetadataSupersededObservations(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	// read runs the attempt's Target and returns s stamped with its ReadAt.
	read := func(l jobs.Lease, s metadata.Snapshot) metadata.Snapshot {
		t.Helper()
		tg, err := f.meta.Target(ctx, l)
		if err != nil || tg.ReadAt.IsZero() {
			t.Fatalf("target = %+v %v", tg, err)
		}
		s.FetchedAt = tg.ReadAt
		return s
	}
	fetchStarted := func(post int64, version int) time.Time {
		t.Helper()
		var at time.Time
		if err := f.pool.QueryRow(ctx, `SELECT m.fetch_started_at FROM booru_post_metadata m JOIN booru_posts p
			ON p.id = m.booru_post_id WHERE p.external_post_id = $1 AND m.metadata_version = $2`, post, version).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	jx, msx := f.storeV2(t, "sup-x", "sup-x-bytes", 47)
	_, msy := f.storeV2(t, "sup-y", "sup-y-bytes", 47)
	_, msw := f.storeV2(t, "sup-w", "sup-w-bytes", 47)
	l0 := f.metaLease(t, msx)
	s0 := read(l0, snap(47, "zero"))
	if _, err := f.meta.Apply(ctx, l0, s0); err != nil {
		t.Fatal(err)
	}
	if got := fetchStarted(47, 1); !got.Equal(s0.FetchedAt.Truncate(time.Microsecond)) {
		t.Fatalf("fetch_started_at = %v, want ReadAt %v", got, s0.FetchedAt)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE asset_metadata SET last_success_at = now() - interval '1 hour',
		last_attempt_at = now() - interval '1 hour' WHERE asset_id = $1`, jx.AssetID); err != nil {
		t.Fatal(err)
	}
	before, _ := f.meta.ForRevision(ctx, jx.AssetID, 1)

	// The race: X's refresh reads A and W's first attempt reads W; then
	// Y reads and commits B (same change sequence and update time); then
	// X and W commit.
	rj, lx := f.refresh(t, "sup-rx", jx.AssetID)
	a := read(lx, snap(47, "a"))
	lw := f.metaLease(t, msw)
	w := read(lw, snap(47, "w"))
	ly := f.metaLease(t, msy)
	b := read(ly, snap(47, "b"))
	if app, err := f.meta.Apply(ctx, ly, b); err != nil || !app.NewVersion || app.Record.Version != 2 {
		t.Fatalf("B = %+v %v", app, err)
	}
	app, err := f.meta.Apply(ctx, lx, a)
	if err != nil || app.NewVersion || app.Record.Version != 2 || app.Record.Snapshot.Digest() != b.Digest() ||
		f.versions(t, 47) != 2 || f.currentVersion(t, 47) != 2 {
		t.Fatalf("stale A = %+v %v (versions %d current %d)", app, err, f.versions(t, 47), f.currentVersion(t, 47))
	}
	if app.Record.State != metadata.StateAvailable || !app.Record.LastSuccessAt.Equal(*before.LastSuccessAt) ||
		!app.Record.LastAttemptAt.After(*before.LastAttemptAt) {
		t.Fatalf("superseded bookkeeping = %+v (before %+v)", app.Record, before)
	}
	bd := b.Digest()
	if n := f.count(t, `SELECT count(*) FROM job_events WHERE job_id = $1 AND type = $2
		AND payload->>'superseded_observation' = 'true' AND payload->>'digest' = $3
		AND (payload->>'new_version')::boolean = false AND (payload->>'metadata_version')::int = 2`,
		rj.ID, metadata.EventUnchanged, hex.EncodeToString(bd[:])); n != 1 {
		t.Fatalf("superseded events = %d", n)
	}
	if js, _ := f.jobs.Get(ctx, rj.ID); js.State != jobs.StateSucceeded {
		t.Fatalf("superseded refresh job = %s", js.State)
	}
	// A revision whose first attempt is superseded becomes available at the
	// current version; its last success is when that version was last
	// confirmed (the available CHECK needs one), not the stale attempt.
	var bObserved time.Time
	if err := f.pool.QueryRow(ctx, `SELECT m.last_observed_at FROM booru_post_metadata m JOIN booru_posts p
		ON p.id = m.booru_post_id WHERE p.external_post_id = 47 AND m.metadata_version = 2`).Scan(&bObserved); err != nil {
		t.Fatal(err)
	}
	if app, err := f.meta.Apply(ctx, lw, w); err != nil || app.NewVersion || app.Record.Version != 2 ||
		app.Record.State != metadata.StateAvailable || !app.Record.LastSuccessAt.Equal(bObserved) {
		t.Fatalf("first attempt superseded = %+v %v (want success %v)", app, err, bObserved)
	}

	apply := func(key string, s metadata.Snapshot, fetched time.Time) metadata.Applied {
		t.Helper()
		_, l := f.refresh(t, key, jx.AssetID)
		s.FetchedAt = fetched
		app, err := f.meta.Apply(ctx, l, s)
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		return app
	}
	// Contradictory signals (change higher, update time lower), even read
	// long before: a new version.
	c := snap(47, "c")
	c.Change = b.Change + 1
	c.UpstreamUpdatedAt = b.UpstreamUpdatedAt.Add(-time.Minute)
	if app := apply("sup-c", c, b.FetchedAt.Add(-time.Hour)); !app.NewVersion || app.Record.Version != 3 || f.currentVersion(t, 47) != 3 {
		t.Fatalf("contradictory = %+v", app)
	}
	// Clearly older (change lower, update time equal), read later:
	// superseded.
	d := snap(47, "d")
	d.Change = c.Change - 2
	d.UpstreamUpdatedAt = c.UpstreamUpdatedAt
	if app := apply("sup-d", d, b.FetchedAt.Add(time.Hour)); app.NewVersion || app.Record.Version != 3 || f.versions(t, 47) != 3 {
		t.Fatalf("clearly older = %+v", app)
	}
	// Clearly newer (change higher), read long before: a new version.
	e := snap(47, "e")
	e.Change = c.Change + 1
	e.UpstreamUpdatedAt = c.UpstreamUpdatedAt
	if app := apply("sup-e", e, b.FetchedAt.Add(-time.Hour)); !app.NewVersion || app.Record.Version != 4 {
		t.Fatalf("newer = %+v", app)
	}

	// Concurrent reads P (first) and Q (later), equal signals, ordered by
	// read start, not commit: on post 49 Q committing after P is recorded;
	// on post 50 P committing after Q is superseded.
	_, msp := f.storeV2(t, "sup-p", "sup-p-bytes", 49)
	_, msq := f.storeV2(t, "sup-q", "sup-q-bytes", 49)
	lp, lq := f.metaLease(t, msp), f.metaLease(t, msq)
	p := read(lp, snap(49, "p"))
	q := read(lq, snap(49, "q"))
	if app, err := f.meta.Apply(ctx, lp, p); err != nil || !app.NewVersion {
		t.Fatalf("P = %+v %v", app, err)
	}
	if app, err := f.meta.Apply(ctx, lq, q); err != nil || !app.NewVersion || app.Record.Version != 2 ||
		f.currentVersion(t, 49) != 2 {
		t.Fatalf("Q after P = %+v %v", app, err)
	}
	_, msp2 := f.storeV2(t, "sup-p2", "sup-p2-bytes", 50)
	_, msq2 := f.storeV2(t, "sup-q2", "sup-q2-bytes", 50)
	lp2, lq2 := f.metaLease(t, msp2), f.metaLease(t, msq2)
	p2 := read(lp2, snap(50, "p"))
	q2 := read(lq2, snap(50, "q"))
	if app, err := f.meta.Apply(ctx, lq2, q2); err != nil || !app.NewVersion {
		t.Fatalf("Q = %+v %v", app, err)
	}
	if app, err := f.meta.Apply(ctx, lp2, p2); err != nil || app.NewVersion || app.Record.Version != 1 ||
		app.Record.Snapshot.Digest() != q2.Digest() || f.versions(t, 50) != 1 {
		t.Fatalf("P after Q = %+v %v", app, err)
	}

	// Sequential A -> B -> A with equal signals, each read after the
	// previous commit: three versions.
	jz, msz := f.storeV2(t, "sup-z", "sup-z-bytes", 48)
	seq := func(l jobs.Lease, tags ...string) metadata.Applied {
		t.Helper()
		app, err := f.meta.Apply(ctx, l, read(l, snap(48, tags...)))
		if err != nil || !app.NewVersion {
			t.Fatalf("%v: %+v %v", tags, app, err)
		}
		return app
	}
	seq(f.metaLease(t, msz), "a")
	_, l2 := f.refresh(t, "sup-z2", jz.AssetID)
	seq(l2, "b")
	_, l3 := f.refresh(t, "sup-z3", jz.AssetID)
	if app := seq(l3, "a"); app.Record.Version != 3 || f.versions(t, 48) != 3 || f.currentVersion(t, 48) != 3 {
		t.Fatalf("A -> B -> A = %+v (versions %d)", app, f.versions(t, 48))
	}
}

// Bounds are rejected, never truncated; a content change or a foreign post
// is refused; nothing changes on refusal.
func TestIntegrationMetadataBounds(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "bounds", "bounds-bytes", 43)
	l := f.metaLease(t, ms)
	many := make([]string, metadata.MaxTags+1)
	for i := range many {
		many[i] = "t" + strings.Repeat("x", i%10) + string(rune('a'+i%26))
	}
	mut := func(fn func(*metadata.Snapshot)) metadata.Snapshot {
		s := snap(43, "cat")
		fn(&s)
		return s
	}
	cases := map[string]struct {
		s    metadata.Snapshot
		want error
	}{
		"too many tags":  {mut(func(s *metadata.Snapshot) { s.Tags = many }), jobs.ErrInvalidArgument},
		"long tag":       {mut(func(s *metadata.Snapshot) { s.Tags = []string{strings.Repeat("a", metadata.MaxTagBytes+1)} }), jobs.ErrInvalidArgument},
		"empty tag":      {mut(func(s *metadata.Snapshot) { s.Tags = []string{""} }), jobs.ErrInvalidArgument},
		"control tag":    {mut(func(s *metadata.Snapshot) { s.Tags = []string{"a\x00b"} }), jobs.ErrInvalidArgument},
		"c1 control tag": {mut(func(s *metadata.Snapshot) { s.Tags = []string{"a\u0085b"} }), jobs.ErrInvalidArgument},
		"control type":   {mut(func(s *metadata.Snapshot) { s.TagTypes = booru.TagTypes{"cat": "gen\teral"} }), jobs.ErrInvalidArgument},
		"control ext":    {mut(func(s *metadata.Snapshot) { s.FileExt = "pn\ng" }), jobs.ErrInvalidArgument},
		"long source":    {mut(func(s *metadata.Snapshot) { s.Source = strings.Repeat("s", metadata.MaxSourceBytes+1) }), jobs.ErrInvalidArgument},
		"long type": {mut(func(s *metadata.Snapshot) {
			s.TagTypes = booru.TagTypes{"cat": strings.Repeat("g", metadata.MaxTypeBytes+1)}
		}), jobs.ErrInvalidArgument},
		"bad rating":      {mut(func(s *metadata.Snapshot) { s.Rating = "x" }), jobs.ErrInvalidArgument},
		"bad status":      {mut(func(s *metadata.Snapshot) { s.Status = "gone" }), jobs.ErrInvalidArgument},
		"bad md5":         {mut(func(s *metadata.Snapshot) { s.MD5 = "ABC" }), jobs.ErrInvalidArgument},
		"negative size":   {mut(func(s *metadata.Snapshot) { s.FileSize = -1 }), jobs.ErrInvalidArgument},
		"foreign post":    {mut(func(s *metadata.Snapshot) { s.PostID = 999 }), jobs.ErrInvalidArgument},
		"foreign inst":    {mut(func(s *metadata.Snapshot) { s.Instance = "other" }), jobs.ErrInvalidArgument},
		"content changed": {mut(func(s *metadata.Snapshot) { s.MD5 = strings.Repeat("cd", 16) }), jobs.ErrConflict},
	}
	before := f.metaSnapshot(t, j.ID)
	for name, c := range cases {
		if _, err := f.meta.Apply(ctx, l, c.s); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	if f.metaSnapshot(t, j.ID) != before {
		t.Fatal("refused applies changed state")
	}
	// Exactly at the bounds is accepted.
	edge := snap(43, many[:metadata.MaxTags]...)
	edge.Tags[0] = strings.Repeat("a", metadata.MaxTagBytes)
	edge.Source = strings.Repeat("s", metadata.MaxSourceBytes)
	edge.TagTypes = booru.TagTypes{edge.Tags[0]: strings.Repeat("g", metadata.MaxTypeBytes)}
	app, err := f.meta.Apply(ctx, l, edge)
	if err != nil || len(app.Record.Snapshot.Tags) != metadata.MaxTags {
		t.Fatalf("edge = %v", err)
	}
}

// Stale attempts change nothing in any Store method.
func TestIntegrationMetadataFencing(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "fence", "fence-bytes", 44)
	l := f.metaLease(t, ms)
	calls := func(lease jobs.Lease) map[string]error {
		_, e1 := f.meta.Target(ctx, lease)
		_, e2 := f.meta.Apply(ctx, lease, snap(44, "cat"))
		_, e3 := f.meta.Conflict(ctx, lease, strings.Repeat("cd", 16))
		e4 := f.meta.Failed(ctx, lease, "booru_unavailable")
		return map[string]error{"target": e1, "apply": e2, "conflict": e3, "failed": e4}
	}
	check := func(name string, lease jobs.Lease, want error) {
		t.Helper()
		before := f.metaSnapshot(t, j.ID)
		for m, err := range calls(lease) {
			if !errors.Is(err, want) {
				t.Errorf("%s %s = %v, want %v", name, m, err, want)
			}
		}
		if f.metaSnapshot(t, j.ID) != before {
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
	short, _, err := f.steps.Renew(ctx, l, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	check("expired lease", short, jobs.ErrLeaseLost)

	// After reclaim, the old attempt stays fenced and a new attempt commits.
	if _, err := f.steps.ReclaimExpired(ctx, 10, nil); err != nil {
		t.Fatal(err)
	}
	check("reclaimed", short, jobs.ErrFenced)
	l2 := f.metaLease(t, f.step(t, ms.ID))
	if app, err := f.meta.Apply(ctx, l2, snap(44, "cat")); err != nil || app.Record.Version != 1 {
		t.Fatalf("new attempt = %+v %v", app, err)
	}

	// An ingestion lease is not a metadata lease and vice versa.
	j2, in := f.uploadV2(t, "fence-ing", "fence-ing-bytes")
	il := f.lease(t, f.stepsByName(t, j2.ID)[jobs.P1IngestionStep])
	_, err = f.meta.Target(ctx, il)
	wantErr(t, err, jobs.ErrInvalidArgument)
	_, rl := f.refresh(t, "fence-refresh", j.AssetID)
	_, _, err = f.store.Open(ctx, rl, storage.Input{AssetID: j.AssetID, AssetRevision: 1, Instance: testInstance,
		UploadSHA256: in.UploadSHA256, UploadSize: in.UploadSize, MediaType: "image/png"})
	wantErr(t, err, jobs.ErrInvalidArgument)
}

// Cancel wins before a metadata commit: nothing is recorded.
func TestIntegrationMetadataCancel(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "cancel", "cancel-bytes", 45)
	l := f.metaLease(t, ms)
	if _, err := f.jobs.RequestCancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	_, err := f.meta.Apply(ctx, l, snap(45, "cat"))
	wantErr(t, err, jobs.ErrCanceled)
	if n := f.count(t, `SELECT count(*) FROM booru_post_metadata`); n != 0 {
		t.Fatalf("snapshots after cancel = %d", n)
	}
	if st := f.step(t, ms.ID); st.State != jobs.StateCanceled {
		t.Fatalf("step = %s", st.State)
	}
	if rec, _ := f.store.ForRevision(ctx, j.AssetID, 1); rec.State != storage.StateStored {
		t.Fatalf("storage after cancel = %s", rec.State)
	}
}

// Two revisions bound to one post share its snapshots; each has its own
// availability. Concurrent snapshots of one post serialize into versions.
func TestIntegrationMetadataSharedPost(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	ja, msa := f.storeV2(t, "share-a", "share-a-bytes", 46)
	jb, msb := f.storeV2(t, "share-b", "share-b-bytes", 46)
	la, lb := f.metaLease(t, msa), f.metaLease(t, msb)
	// Concurrent identical snapshots: one version.
	var wg sync.WaitGroup
	res := make([]metadata.Applied, 2)
	errs := make([]error, 2)
	for i, l := range []jobs.Lease{la, lb} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res[i], errs[i] = f.meta.Apply(ctx, l, snap(46, "cat"))
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || res[0].NewVersion == res[1].NewVersion || f.versions(t, 46) != 1 {
		t.Fatalf("concurrent identical = %+v %v (versions %d)", res, errs, f.versions(t, 46))
	}
	if n := f.count(t, `SELECT count(*) FROM asset_metadata WHERE state = 'available' AND metadata_version = 1`); n != 2 {
		t.Fatalf("available revisions = %d", n)
	}
	// Concurrent different snapshots: versions 2 and 3, no conflict.
	_, ra := f.refresh(t, "share-ra", ja.AssetID)
	_, rb := f.refresh(t, "share-rb", jb.AssetID)
	for i, c := range []struct {
		l jobs.Lease
		s metadata.Snapshot
	}{{ra, snap(46, "cat", "x")}, {rb, snap(46, "cat", "y")}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res[i], errs[i] = f.meta.Apply(ctx, c.l, c.s)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || !res[0].NewVersion || !res[1].NewVersion || f.versions(t, 46) != 3 ||
		f.currentVersion(t, 46) != 3 || res[0].Record.Version == res[1].Record.Version {
		t.Fatalf("concurrent different = %+v %v", res, errs)
	}
	// Each revision reads the version it applied.
	a, _ := f.meta.ForRevision(ctx, ja.AssetID, 1)
	b, _ := f.meta.ForRevision(ctx, jb.AssetID, 1)
	if a.Version == b.Version || a.Version != res[0].Record.Version || b.Version != res[1].Record.Version {
		t.Fatalf("a = %d b = %d", a.Version, b.Version)
	}
}

// A content conflict is recorded without touching storage or snapshots; a
// failed refresh keeps it; a matching snapshot clears it. A failed refresh
// keeps an available snapshot readable.
func TestIntegrationMetadataConflictAndFailure(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	j, ms := f.storeV2(t, "conf", "conf-bytes", 47)
	l := f.metaLease(t, ms)
	// Failed before any success: failed without snapshot.
	if err := f.meta.Failed(ctx, l, "booru_unavailable"); err != nil {
		t.Fatal(err)
	}
	rec, _ := f.meta.ForRevision(ctx, j.AssetID, 1)
	if rec.State != metadata.StateFailed || rec.Version != 0 || rec.Snapshot != nil || rec.ErrorCode != "booru_unavailable" ||
		rec.LastAttemptAt == nil || rec.LastSuccessAt != nil {
		t.Fatalf("failed first = %+v", rec)
	}
	if err := f.meta.Failed(ctx, l, "Bad Code"); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("bad code = %v", err)
	}
	app, err := f.meta.Apply(ctx, l, snap(47, "cat"))
	if err != nil || app.Record.State != metadata.StateAvailable || app.Record.ErrorCode != "" {
		t.Fatalf("apply = %+v %v", app, err)
	}
	// Failed after available: the snapshot stays readable.
	_, rl := f.refresh(t, "conf-r1", j.AssetID)
	if err := f.meta.Failed(ctx, rl, "booru_timeout"); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, rl, "booru_timeout")
	rec, _ = f.meta.ForRevision(ctx, j.AssetID, 1)
	if rec.State != metadata.StateFailed || rec.Version != 1 || rec.Snapshot == nil || rec.LastSuccessAt == nil ||
		rec.ErrorCode != "booru_timeout" {
		t.Fatalf("failed after available = %+v", rec)
	}
	if sr, _ := f.store.ForRevision(ctx, j.AssetID, 1); sr.State != storage.StateStored {
		t.Fatal("storage changed")
	}

	// Content conflict.
	storageBefore := f.storageRows(t)
	_, cl := f.refresh(t, "conf-r2", j.AssetID)
	_, err = f.meta.Conflict(ctx, cl, storedMD5)
	wantErr(t, err, jobs.ErrInvalidArgument)
	other := strings.Repeat("cd", 16)
	_, err = f.meta.Apply(ctx, cl, metadata.Snapshot(func() metadata.Snapshot { s := snap(47, "cat"); s.MD5 = other; return s }()))
	wantErr(t, err, jobs.ErrConflict)
	crec, err := f.meta.Conflict(ctx, cl, other)
	if err != nil || crec.State != metadata.StateContentConflict || crec.ConflictMD5 != other || crec.Version != 1 ||
		crec.ErrorCode != CodeMetadataContentConflict || crec.Snapshot == nil {
		t.Fatalf("conflict = %+v %v", crec, err)
	}
	f.failStep(t, cl, CodeMetadataContentConflict)
	if f.storageRows(t) != storageBefore || f.versions(t, 47) != 1 {
		t.Fatal("conflict changed storage or snapshots")
	}
	// A refresh after a conflict is allowed; a failed one keeps the conflict.
	_, fl := f.refresh(t, "conf-r3", j.AssetID)
	if err := f.meta.Failed(ctx, fl, "booru_unavailable"); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, fl, "booru_unavailable")
	if rec, _ = f.meta.ForRevision(ctx, j.AssetID, 1); rec.State != metadata.StateContentConflict || rec.ConflictMD5 != other ||
		rec.ErrorCode != CodeMetadataContentConflict {
		t.Fatalf("failed refresh after conflict = %+v", rec)
	}
	// The post reports the stored content again: available, conflict cleared.
	_, ok := f.refresh(t, "conf-r4", j.AssetID)
	app, err = f.meta.Apply(ctx, ok, snap(47, "cat"))
	if err != nil || app.Record.State != metadata.StateAvailable || app.Record.ConflictMD5 != "" || app.NewVersion {
		t.Fatalf("resolved = %+v %v", app, err)
	}
}

// Readers: not stored is not found; a stored v1 revision is not_acquired.
func TestIntegrationMetadataReader(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	pending, _, _ := f.upload(t, "pending", "pending-bytes")
	_, err := f.meta.ForRevision(ctx, pending.AssetID, 1)
	wantErr(t, err, jobs.ErrNotFound)
	wantErr(t, err, metadata.ErrNotStored)
	v1, _ := f.storeInput(t, "v1", "v1-bytes", "v1-bytes", 48)
	rec, err := f.meta.ForRevision(ctx, v1.AssetID, 1)
	if err != nil || rec.State != metadata.StateNotAcquired || rec.PostID != 48 {
		t.Fatalf("v1 = %+v %v", rec, err)
	}
	_, err = f.meta.ForJob(ctx, v1.ID) // p1-storage-v1 has no metadata step
	wantErr(t, err, jobs.ErrNotFound)

	// A metadata step bound to a revision that is not stored (a refresh
	// plan bound through the generic Create) gets ErrNotStored from Target.
	nj, _ := jobs.P1MetadataRefreshPlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs",
		IdempotencyKey: "generic", AssetID: pending.AssetID, AssetRevision: 1})
	gj, _, err := f.jobs.Create(ctx, nj)
	if err != nil {
		t.Fatal(err)
	}
	gl := f.metaLease(t, f.stepsByName(t, gj.ID)[jobs.P1MetadataStep])
	_, err = f.meta.Target(ctx, gl)
	wantErr(t, err, metadata.ErrNotStored)

	// Invalidated input.
	j, ms := f.storeV2(t, "inval", "inval-bytes", 49)
	l := f.metaLease(t, ms)
	if err := f.assets.InvalidateRevision(ctx, j.AssetID, 1); err != nil {
		t.Fatal(err)
	}
	_, err = f.meta.Target(ctx, l)
	wantErr(t, err, jobs.ErrInputInvalidated)
	_, err = f.meta.Apply(ctx, l, snap(49, "cat"))
	wantErr(t, err, jobs.ErrInputInvalidated)
}

// Refresh job creation: stored only, owner or admin, one in progress per
// revision, idempotent by key; retries respect the bound.
func TestIntegrationMetadataRefreshJobs(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	pending, _, _ := f.upload(t, "rp", "rp-bytes")
	_, _, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, pending.AssetID, 1, "k0", "")
	wantErr(t, err, jobs.ErrInvalidTransition)
	wantErr(t, err, metadata.ErrNotStored)

	j, ms := f.storeV2(t, "rj", "rj-bytes", 50)
	// The v2 job's metadata step is still pending: that job is returned.
	if got, created, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, j.AssetID, 1, "k1", ""); err != nil || created || got.ID != j.ID {
		t.Fatalf("refresh while v2 metadata pending = %+v %v %v", got, created, err)
	}
	if _, err := f.meta.Apply(ctx, f.metaLease(t, ms), snap(50, "cat")); err != nil {
		t.Fatal(err)
	}
	// Access: another principal sees nothing; an admin may refresh.
	_, _, err = f.jobs.CreateMetadataRefresh(ctx, "mallory", false, j.AssetID, 1, "k2", "")
	wantErr(t, err, jobs.ErrNotFound)
	_, _, err = f.jobs.CreateMetadataRefresh(ctx, "mallory", false, "00000000-0000-4000-8000-00000000abcd", 1, "k2", "")
	wantErr(t, err, jobs.ErrNotFound)
	_, _, err = f.jobs.CreateMetadataRefresh(ctx, "admin", true, f.asset.ID, 1, "fixture", "")
	wantErr(t, err, jobs.ErrPlanSourceMismatch)
	r1, created, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, j.AssetID, 1, "k3", "")
	if err != nil || !created || r1.PlanVersion != jobs.P1MetadataRefreshPlanVersion || r1.Scope != MetadataRefreshScope {
		t.Fatalf("refresh = %+v %v %v", r1, created, err)
	}
	if n := f.eventCount(t, r1.ID, metadata.EventRefresh); n != 1 {
		t.Fatalf("refresh events = %d", n)
	}
	// Replay: same job; a second active refresh: conflict (also for an admin).
	again, created, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, j.AssetID, 1, "k3", "")
	if err != nil || created || again.ID != r1.ID {
		t.Fatalf("replay = %+v %v %v", again, created, err)
	}
	if got, created, err := f.jobs.CreateMetadataRefresh(ctx, "admin", true, j.AssetID, 1, "k4", ""); err != nil || created || got.ID != r1.ID {
		t.Fatalf("second active refresh = %+v %v %v", got, created, err)
	}
	other, _ := f.storeV2(t, "rj-other", "rj-other-bytes", 51)
	_, _, err = f.jobs.CreateMetadataRefresh(ctx, "client", false, other.AssetID, 1, "k3", "")
	wantErr(t, err, jobs.ErrConflict) // key reused for another revision

	// Concurrent creations with different keys: exactly one.
	if _, err := f.jobs.RequestCancel(ctx, r1.ID); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	made, existing := 0, 0
	ids := map[string]bool{}
	for i := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, c, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, j.AssetID, 1, "race-"+string(rune('a'+i)), "")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && c:
				made++
				ids[got.ID] = true
			case err == nil:
				existing++
				ids[got.ID] = true
			default:
				t.Errorf("race: %v %v", c, err)
			}
		}()
	}
	wg.Wait()
	if made != 1 || existing != 5 || len(ids) != 1 {
		t.Fatalf("race made=%d existing=%d ids=%v", made, existing, ids)
	}
	var active string
	if err := f.pool.QueryRow(ctx, `SELECT id::text FROM jobs WHERE plan_version = $1 AND state NOT IN
		('succeeded', 'failed', 'canceled', 'superseded')`, jobs.P1MetadataRefreshPlanVersion).Scan(&active); err != nil {
		t.Fatal(err)
	}
	// A failed refresh is retried only while no other metadata job runs.
	al := f.metaLease(t, f.stepsByName(t, active)[jobs.P1MetadataStep])
	if err := f.meta.Failed(ctx, al, "booru_unavailable"); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, al, "booru_unavailable")
	busy, _, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, j.AssetID, 1, "busy", "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.jobs.Retry(ctx, active)
	wantErr(t, err, jobs.ErrConflict)
	if _, err := f.jobs.RequestCancel(ctx, busy.ID); err != nil {
		t.Fatal(err)
	}
	if rj, err := f.jobs.Retry(ctx, active); err != nil || rj.State.Terminal() {
		t.Fatalf("retry = %+v %v", rj, err)
	}
}

// p1-storage-v2 behaves like p1-storage-v1 wherever the ingestion step is
// concerned: effective state, retry gate, reconcile (re-arming the settled
// metadata step), staging release; metadata failure never blocks release
// nor resets storage, and a metadata-only retry works after release.
func TestIntegrationMetadataV2StorageGates(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	sched := NewSchedulerStore(f.pool)

	// Ingestion fails after a send: effective unresolved, retry refused,
	// reconcile re-arms ingestion and the dependency-canceled metadata step.
	j, in := f.uploadV2(t, "gate", "gate-bytes")
	steps := f.stepsByName(t, j.ID)
	l := f.lease(t, steps[jobs.P1IngestionStep])
	op, _, err := f.store.Open(ctx, l, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.MarkSending(ctx, l, op.ID, 3); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, l, "booru_timeout")
	// Metadata still pending (not yet settled): the ingestion ended, so the
	// record is effectively unresolved.
	if rec, _ := f.store.ForRevision(ctx, j.AssetID, 1); rec.State != storage.StateUnresolved {
		t.Fatalf("effective = %s", rec.State)
	}
	if _, err := sched.SettleBlocked(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if st := f.step(t, steps[jobs.P1MetadataStep].ID); st.State != jobs.StateCanceled || st.ErrorCode != jobs.CodeDependencyFailed {
		t.Fatalf("metadata step = %+v", st)
	}
	if js, _ := f.jobs.Get(ctx, j.ID); js.State != jobs.StateFailed {
		t.Fatalf("job = %s", js.State)
	}
	_, err = f.jobs.Retry(ctx, j.ID)
	wantErr(t, err, storage.ErrReconcileRequired)
	if _, err := f.jobs.ReconcileStorage(ctx, j.ID, "admin"); err != nil {
		t.Fatal(err)
	}
	steps = f.stepsByName(t, j.ID)
	if steps[jobs.P1IngestionStep].State != jobs.StatePending || steps[jobs.P1MetadataStep].State != jobs.StatePending {
		t.Fatalf("after reconcile = %+v", steps)
	}

	// Stored, metadata failed: job failed, storage stored, releasable.
	sj, ms := f.storeV2(t, "rel", "rel-bytes", 52)
	if rec, _ := f.store.ForRevision(ctx, sj.AssetID, 1); rec.State != storage.StateStored {
		t.Fatal("not stored")
	}
	f.ageAll(t, sj.AssetID)
	if ok, _ := f.staging.ReleaseStaged(ctx, sj.AssetID, 1, time.Hour, time.Hour, false); ok {
		t.Fatal("released while the metadata step is pending")
	}
	ml := f.metaLease(t, ms)
	if err := f.meta.Failed(ctx, ml, "booru_unavailable"); err != nil {
		t.Fatal(err)
	}
	f.failStep(t, ml, "booru_unavailable")
	if js, _ := f.jobs.Get(ctx, sj.ID); js.State != jobs.StateFailed {
		t.Fatalf("job = %s", js.State)
	}
	if rec, _ := f.store.ForRevision(ctx, sj.AssetID, 1); rec.State != storage.StateStored {
		t.Fatal("metadata failure changed storage")
	}
	f.ageAll(t, sj.AssetID)
	if l, _ := f.staging.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 100); !releasable(l, sj.AssetID) {
		t.Fatal("not listed after the v2 job failed in metadata")
	}
	if ok, err := f.staging.ReleaseStaged(ctx, sj.AssetID, 1, time.Hour, time.Hour, false); err != nil || !ok {
		t.Fatalf("release = %v %v", ok, err)
	}
	// Metadata-only retry after release is allowed (no staged bytes read).
	rj, err := f.jobs.Retry(ctx, sj.ID)
	if err != nil {
		t.Fatalf("metadata-only retry after release: %v", err)
	}
	if st := f.stepsByName(t, rj.ID); st[jobs.P1IngestionStep].State != jobs.StateSucceeded || st[jobs.P1MetadataStep].State != jobs.StatePending {
		t.Fatalf("retry steps = %+v", st)
	}
	app, err := f.meta.Apply(ctx, f.metaLease(t, f.stepsByName(t, rj.ID)[jobs.P1MetadataStep]), snap(52, "cat"))
	if err != nil || app.Record.State != metadata.StateAvailable {
		t.Fatalf("apply after release = %+v %v", app, err)
	}
	// A refresh after release is allowed too.
	if _, _, err := f.jobs.CreateMetadataRefresh(ctx, "client", false, sj.AssetID, 1, "after-release", ""); err != nil {
		t.Fatalf("refresh after release: %v", err)
	}
	// A p1-storage-v1 retry after release stays refused.
	v1, _ := f.storeInput(t, "v1rel", "v1rel-bytes", "v1rel-bytes", 53)
	f.ageAll(t, v1.AssetID)
	if ok, _ := f.staging.ReleaseStaged(ctx, v1.AssetID, 1, time.Hour, time.Hour, false); !ok {
		t.Fatal("v1 not released")
	}
	nj, _ := jobs.P1StorageMetadataPlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: "v2-after",
		AssetID: v1.AssetID, AssetRevision: 1})
	_, _, err = f.jobs.Create(ctx, nj)
	wantErr(t, err, jobs.ErrInputInvalidated)
	// The refresh plan is never accepted with an upload.
	_, _, err = f.jobs.CreateStaged(ctx, uploadContent("up/refresh.png", "refresh-bytes"), func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P1MetadataRefreshPlan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "POST/v1/uploads",
			IdempotencyKey: "refresh-upload", AssetID: assetID, AssetRevision: rev}, sha256.Sum256([]byte("x")))
	})
	wantErr(t, err, jobs.ErrInvalidArgument)
}

func TestIntegrationMetadataHeartbeatRole(t *testing.T) {
	f := newMetadataFixture(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(f.pool)
	b := newBeat(t, "worker-metadata", heartbeat.StatusReady)
	if err := hs.Upsert(ctx, b); err != nil {
		t.Fatal(err)
	}
	_, ms := f.storeV2(t, "hb", "hb-bytes", 54)
	f.claim(t, f.queue(t, ms.ID), heartbeat.LeaseOwner("worker-metadata", b.InstanceID), time.Minute)
	ws, orphans, err := hs.Workers(ctx, 10)
	if err != nil || len(ws) != 1 || len(orphans) != 0 || ws[0].Role != "worker-metadata" || ws[0].ActiveSteps != 1 {
		t.Fatalf("workers = %+v orphans = %+v %v", ws, orphans, err)
	}
	ov, err := hs.Overview(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range ov.Roles {
		found = found || (r.Role == "worker-metadata" && r.Ready == 1)
	}
	if !found {
		t.Fatalf("overview = %+v", ov.Roles)
	}
}
