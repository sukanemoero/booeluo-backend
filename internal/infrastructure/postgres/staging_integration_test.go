package postgres

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func stagedContent(ref, data string) jobs.AssetContent {
	return jobs.AssetContent{SourceType: jobs.SourceStagedMock, StorageRef: ref, Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))}
}

func stagedBuilder(key string, hash [32]byte) func(string, int) (jobs.NewJob, error) {
	return func(assetID string, rev int) (jobs.NewJob, error) {
		return jobs.P0EmbeddingPlan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "POST/v1/uploads",
			IdempotencyKey: key, AssetID: assetID, AssetRevision: rev}, hash)
	}
}

func TestIntegrationCreateStaged(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	h1 := [32]byte{1}
	j, created, err := f.jobs.CreateStaged(ctx, stagedContent("aa/one.png", "one"), stagedBuilder("k1", h1))
	if err != nil || !created || j.RequestHash != h1 || j.AssetGeneration != 1 {
		t.Fatalf("create = %+v %v %v", j, created, err)
	}
	a, err := f.assets.GetBySourceKey(ctx, jobs.SourceStagedMock, "aa/one.png")
	if err != nil || a.ID != j.AssetID || a.Content.Size != 3 {
		t.Fatalf("asset = %+v %v", a, err)
	}
	// Replay and conflict roll the new asset back.
	j2, created, err := f.jobs.CreateStaged(ctx, stagedContent("aa/two.png", "one"), stagedBuilder("k1", h1))
	if err != nil || created || j2.ID != j.ID {
		t.Fatalf("replay = %+v %v %v", j2, created, err)
	}
	if _, _, err := f.jobs.CreateStaged(ctx, stagedContent("aa/three.png", "x"), stagedBuilder("k1", [32]byte{2})); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("conflict = %v", err)
	}
	if n := f.count(t, "SELECT count(*) FROM assets WHERE source_type = 'staged_mock'"); n != 1 {
		t.Fatalf("staged assets = %d", n)
	}
	// Invalid input never reaches the database.
	if _, _, err := f.jobs.CreateStaged(ctx, content("aa/f.png", "x"), stagedBuilder("k9", h1)); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("fixture content = %v", err)
	}
	if _, _, err := f.jobs.CreateStaged(ctx, stagedContent("aa/b.png", "x"), func(string, int) (jobs.NewJob, error) {
		return jobs.P0EmbeddingPlan().NewStagedJob(jobs.Submission{Principal: "client", Scope: "s", IdempotencyKey: "k8",
			AssetID: f.asset.ID, AssetRevision: 1}, h1)
	}); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("job bound to another asset = %v", err)
	}

	// Concurrent same key, bypassing any pre-check: one job, one asset.
	var wg sync.WaitGroup
	var mu sync.Mutex
	createdN, replays := 0, 0
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, c, err := f.jobs.CreateStaged(ctx, stagedContent(fmt.Sprintf("bb/race-%d.png", i), "race"), stagedBuilder("race", [32]byte{9}))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				t.Errorf("race %d: %v", i, err)
			case c:
				createdN++
			default:
				replays++
			}
		}()
	}
	wg.Wait()
	if createdN != 1 || replays != 7 {
		t.Fatalf("created %d replays %d", createdN, replays)
	}
	if n := f.count(t, "SELECT count(*) FROM assets WHERE source_key LIKE 'bb/race-%'"); n != 1 {
		t.Fatalf("race assets = %d", n)
	}
}

func TestIntegrationStagedLookupAndRelease(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	st := NewStagingStore(f.pool)
	j, _, err := f.jobs.CreateStaged(ctx, stagedContent("cc/a.png", "a"), stagedBuilder("a", [32]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	m, err := st.LookupStaged(ctx, []string{"cc/a.png", "cc/none.png", "images/cat.png"})
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 1 || !m["cc/a.png"].Active || !m["cc/a.png"].Referenced || m["cc/a.png"].AssetID != j.AssetID {
		t.Fatalf("lookup = %+v", m)
	}
	// Referenced: neither listed nor released, however old.
	if _, err := f.pool.Exec(ctx, `UPDATE asset_revisions SET created_at = now() - interval '3 days' WHERE asset_id = $1`, j.AssetID); err != nil {
		t.Fatal(err)
	}
	if l, err := st.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 10); err != nil || len(l) != 0 {
		t.Fatalf("releasable = %+v %v", l, err)
	}
	if ok, err := st.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false); err != nil || ok {
		t.Fatalf("release referenced = %v %v", ok, err)
	}
	// Terminal but recently active: retained.
	if _, err := f.jobs.RequestCancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	if l, _ := st.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 10); len(l) != 0 {
		t.Fatalf("recent job released: %+v", l)
	}
	if ok, _ := st.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false); ok {
		t.Fatal("released within retention")
	}
	// Idle beyond retention: listed and released once.
	if _, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '2 hours' WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	l, err := st.ListReleasable(ctx, time.Hour, time.Hour, false, nil, 10)
	if err != nil || len(l) != 1 || l[0].StorageRef != "cc/a.png" {
		t.Fatalf("releasable = %+v %v", l, err)
	}
	// The cursor continues after the listed candidate.
	if l2, err := st.ListReleasable(ctx, time.Hour, time.Hour, false, &jobs.StagedCursor{CreatedAt: l[0].CreatedAt, AssetID: l[0].AssetID}, 10); err != nil || len(l2) != 0 {
		t.Fatalf("after cursor = %+v %v", l2, err)
	}
	if l2, err := st.ListReleasable(ctx, time.Hour, time.Hour, false, &jobs.StagedCursor{CreatedAt: l[0].CreatedAt.Add(-time.Microsecond), AssetID: l[0].AssetID}, 10); err != nil || len(l2) != 1 {
		t.Fatalf("before cursor = %+v %v", l2, err)
	}
	if ok, err := st.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false); err != nil || !ok {
		t.Fatalf("release = %v %v", ok, err)
	}
	if ok, err := st.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false); err != nil || ok {
		t.Fatalf("second release = %v %v", ok, err)
	}
	a, _ := f.assets.Get(ctx, j.AssetID)
	if a.Lifecycle != jobs.AssetDeleted || a.RevisionLifecycle != jobs.RevisionInvalidated || a.Generation != 2 {
		t.Fatalf("released asset = %+v", a)
	}
	m, _ = st.LookupStaged(ctx, []string{"cc/a.png"})
	if r := m["cc/a.png"]; r.Active || r.Referenced {
		t.Fatalf("lookup after release = %+v", r)
	}
	// A job can no longer be created for the released input.
	nj, _ := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs", IdempotencyKey: "after",
		AssetID: j.AssetID, AssetRevision: 1})
	if _, _, err := f.jobs.Create(ctx, nj); !errors.Is(err, jobs.ErrInputInvalidated) {
		t.Fatalf("create on released input = %v", err)
	}
	// Fixtures are never released.
	if _, err := st.ReleaseStaged(ctx, f.asset.ID, 1, time.Hour, time.Hour, false); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("release fixture = %v", err)
	}
	if _, err := st.ListReleasable(ctx, 0, 0, false, nil, 10); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("zero retention = %v", err)
	}
	if _, err := st.LookupStaged(ctx, make([]string, MaxStagedLookup+1)); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("oversized lookup = %v", err)
	}
}

// Release and job creation on the same input serialize: whichever commits
// first wins, and an input is never released while a job references it.
func TestIntegrationReleaseRacesCreate(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	st := NewStagingStore(f.pool)
	for i := range 10 {
		j, _, err := f.jobs.CreateStaged(ctx, stagedContent(fmt.Sprintf("dd/r%d.png", i), "r"), stagedBuilder(fmt.Sprintf("r%d", i), [32]byte{byte(i + 1)}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.jobs.RequestCancel(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '2 hours' WHERE id = $1;`, j.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := f.pool.Exec(ctx, `UPDATE asset_revisions SET created_at = now() - interval '2 hours' WHERE asset_id = $1`, j.AssetID); err != nil {
			t.Fatal(err)
		}
		nj, _ := jobs.P0EmbeddingPlan().NewJob(jobs.Submission{Principal: "client", Scope: "POST/v1/jobs",
			IdempotencyKey: fmt.Sprintf("new-%d", i), AssetID: j.AssetID, AssetRevision: 1})
		var wg sync.WaitGroup
		var released bool
		var relErr, createErr error
		var newJob jobs.Job
		wg.Add(2)
		go func() {
			defer wg.Done()
			released, relErr = st.ReleaseStaged(ctx, j.AssetID, 1, time.Hour, time.Hour, false)
		}()
		go func() { defer wg.Done(); newJob, _, createErr = f.jobs.Create(ctx, nj) }()
		wg.Wait()
		if relErr != nil {
			t.Fatal(relErr)
		}
		switch {
		case released && createErr == nil:
			t.Fatalf("round %d: released although job %s was created", i, newJob.ID)
		case !released && createErr != nil:
			t.Fatalf("round %d: neither released nor created: %v", i, createErr)
		case released && !errors.Is(createErr, jobs.ErrInputInvalidated):
			t.Fatalf("round %d: create error = %v", i, createErr)
		}
	}
}

// --- staged input ownership (0006) ---------------------------------------------

// jobFor returns a job request of principal for the given asset revision.
func (f *fixture) jobFor(principal, key, assetID string, revision int) jobs.NewJob {
	nj := f.newJobRequest(key, 3)
	nj.Principal, nj.AssetID, nj.AssetRevision = principal, assetID, revision
	hash, err := jobs.JobRequest{AssetID: assetID, AssetRevision: revision, PlanVersion: nj.PlanVersion,
		ProfileBindings: jobs.ProfileBindings(nj.Steps)}.Hash()
	if err != nil {
		panic(err)
	}
	nj.RequestHash = hash
	return nj
}

// Create binds a staged input only for its uploader or with AnyStagedOwner;
// another principal gets jobs.ErrNotFound, also once the input is inactive
// (before the lifecycle is checked). Fixtures are shared.
func TestIntegrationCreateStagedOwnerAccess(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	up, created, err := f.jobs.CreateStaged(ctx, stagedContent("aa/owned.png", "owned"), stagedBuilder("u1", [32]byte{9}))
	if err != nil || !created {
		t.Fatalf("staged = %v %v", created, err)
	}
	if n := f.count(t, "SELECT count(*) FROM assets WHERE id = $1 AND owner_principal = 'client'", up.AssetID); n != 1 {
		t.Fatalf("owner not recorded (%d)", n)
	}
	if n := f.count(t, "SELECT count(*) FROM assets WHERE id = $1 AND owner_principal IS NULL", f.asset.ID); n != 1 {
		t.Fatal("fixture asset has an owner")
	}

	if _, created, err := f.jobs.Create(ctx, f.jobFor("client", "k-owner", up.AssetID, 1)); err != nil || !created {
		t.Fatalf("owner = %v %v", created, err)
	}
	admin := f.jobFor("admin", "k-admin", up.AssetID, 1)
	admin.AnyStagedOwner = true
	if _, created, err := f.jobs.Create(ctx, admin); err != nil || !created {
		t.Fatalf("admin = %v %v", created, err)
	}
	if _, created, err := f.jobs.Create(ctx, f.jobFor("other", "k-fixture", f.asset.ID, f.asset.Revision)); err != nil || !created {
		t.Fatalf("fixture by other = %v %v", created, err)
	}
	before := f.count(t, "SELECT count(*) FROM jobs")
	_, _, err = f.jobs.Create(ctx, f.jobFor("other", "k-other", up.AssetID, 1))
	wantErr(t, err, jobs.ErrNotFound)

	if _, err := f.pool.Exec(ctx, `UPDATE asset_revisions SET lifecycle = 'invalidated' WHERE asset_id = $1`, up.AssetID); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.jobs.Create(ctx, f.jobFor("other", "k-other-2", up.AssetID, 1))
	wantErr(t, err, jobs.ErrNotFound)
	_, _, err = f.jobs.Create(ctx, f.jobFor("client", "k-owner-2", up.AssetID, 1))
	wantErr(t, err, jobs.ErrInputInvalidated)
	if n := f.count(t, "SELECT count(*) FROM jobs"); n != before {
		t.Fatalf("rejected creates inserted jobs: %d -> %d", before, n)
	}
	// The owner column only exists on staged inputs.
	_, err = f.pool.Exec(ctx, `UPDATE assets SET owner_principal = 'x' WHERE id = $1`, f.asset.ID)
	wantErr(t, mapErr(err), jobs.ErrInvalidArgument)
}

// 0006 applies on top of a 0005 schema and backfills the owner of an
// existing staged input from its upload job; fixtures stay NULL.
func TestIntegrationMigration0006Upgrade(t *testing.T) {
	pool := emptySchemaPool(t)
	ctx := testCtx(t)
	ms, err := Migrations()
	if err != nil || len(ms) < 6 {
		t.Fatalf("migrations = %d, %v", len(ms), err)
	}
	if applied, err := testMigrator(t, pool, ms[:5]).Apply(ctx); err != nil || len(applied) != 5 {
		t.Fatalf("apply 0001-0005 = %v, %v", applied, err)
	}
	ids := map[string]string{}
	for _, a := range []struct{ st, key string }{{"staged_mock", "aa/old.png"}, {"staged_mock", "aa/nojob.png"}, {"fixture", "images/f.png"}} {
		var id string
		if err := pool.QueryRow(ctx, `
			WITH a AS (INSERT INTO assets (source_type, source_key) VALUES ($1, $2) RETURNING id),
			     r AS (INSERT INTO asset_revisions (asset_id, revision, sha256, size_bytes, storage_ref)
			           SELECT id, 1, decode(repeat('ab', 32), 'hex'), 3, $2 FROM a RETURNING asset_id)
			SELECT asset_id::text FROM r`, a.st, a.key).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids[a.key] = id
	}
	// The upload job, then a later job of another principal (an admin).
	for i, p := range []string{"uploader", "admin"} {
		if _, err := pool.Exec(ctx, `INSERT INTO jobs (principal, scope, idempotency_key, request_hash, asset_id, asset_revision,
			asset_generation, plan_version, plan, created_at) VALUES ($1, 's', 'k', decode(repeat('cd', 32), 'hex'), $2, 1, 1, 'v1', '{}',
			now() + $3 * interval '1 second')`, p, ids["aa/old.png"], i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO jobs (principal, scope, idempotency_key, request_hash, asset_id, asset_revision,
		asset_generation, plan_version, plan) VALUES ('someone', 's', 'k', decode(repeat('cd', 32), 'hex'), $1, 1, 1, 'v1', '{}')`,
		ids["images/f.png"]); err != nil {
		t.Fatal(err)
	}
	if applied, err := testMigrator(t, pool, ms[:6]).Apply(ctx); err != nil || len(applied) != 1 || applied[0] != 6 {
		t.Fatalf("apply 0006 = %v, %v", applied, err)
	}
	owner := func(key string) *string {
		var o *string
		if err := pool.QueryRow(ctx, `SELECT owner_principal FROM assets WHERE id = $1`, ids[key]).Scan(&o); err != nil {
			t.Fatal(err)
		}
		return o
	}
	if o := owner("aa/old.png"); o == nil || *o != "uploader" {
		t.Fatalf("backfilled owner = %v", o)
	}
	if owner("aa/nojob.png") != nil || owner("images/f.png") != nil {
		t.Fatal("owner set without an upload job or on a fixture")
	}
}
