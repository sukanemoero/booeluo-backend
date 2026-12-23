package postgres

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/heartbeat"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func newBeat(t *testing.T, role string, st heartbeat.Status) heartbeat.Beat {
	t.Helper()
	id, err := heartbeat.NewInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	return heartbeat.Beat{InstanceID: id, Role: role, Status: st, StaleAfter: 30 * time.Second,
		Checks: []heartbeat.Check{{Name: "postgres", Required: true, Status: "ok", Code: "ok", DurationMS: 2}}}
}

// Upsert keeps started_at and advances last_seen_at (database time);
// MarkStopped and a later beat; role conflicts and invalid beats are
// rejected; the table lives in the configured schema.
func TestIntegrationHeartbeatUpsert(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(pool)
	if n := countRows(t, pool, `SELECT count(*) FROM pg_tables WHERE tablename = 'service_heartbeats' AND schemaname = $1`,
		testSchema(t, pool)); n != 1 {
		t.Fatalf("service_heartbeats in schema %s: %d", testSchema(t, pool), n)
	}
	b := newBeat(t, "coordinator", heartbeat.StatusReady)
	b.Label, b.Version = "coord-a", "v0.1.0-p0"
	if err := hs.Upsert(ctx, b); err != nil {
		t.Fatal(err)
	}
	ov, err := hs.Overview(ctx, 10)
	if err != nil || len(ov.Instances) != 1 {
		t.Fatalf("overview = %+v, %v", ov, err)
	}
	first := ov.Instances[0]
	if first.InstanceID != b.InstanceID || first.Role != "coordinator" || first.Label != "coord-a" || first.Version != "v0.1.0-p0" ||
		first.Status != heartbeat.StatusReady || first.Stale || first.StaleAfter != 30*time.Second || len(first.Checks) != 1 ||
		first.Checks[0] != b.Checks[0] || first.StoppedAt != nil || !first.StartedAt.Equal(first.LastSeenAt) {
		t.Fatalf("instance = %+v", first)
	}
	b.Status, b.Checks = heartbeat.StatusNotReady, []heartbeat.Check{{Name: "postgres", Required: true, Status: "failing", Code: "database_unavailable"}}
	if err := hs.Upsert(ctx, b); err != nil {
		t.Fatal(err)
	}
	ov, _ = hs.Overview(ctx, 10)
	second := ov.Instances[0]
	if !second.StartedAt.Equal(first.StartedAt) || !second.LastSeenAt.After(first.LastSeenAt) || second.Status != heartbeat.StatusNotReady ||
		second.Checks[0].Code != "database_unavailable" {
		t.Fatalf("after second beat = %+v", second)
	}
	if err := hs.MarkStopped(ctx, b.InstanceID, "coordinator"); err != nil {
		t.Fatal(err)
	}
	ov, _ = hs.Overview(ctx, 10)
	if in := ov.Instances[0]; in.Status != heartbeat.StatusStopped || in.StoppedAt == nil || in.Stale ||
		ov.Roles[1].Stopped != 1 || ov.Roles[1].Ready != 0 {
		t.Fatalf("stopped = %+v %+v", in, ov.Roles)
	}
	// A missing row is not an error; another role cannot stop the row.
	if err := hs.MarkStopped(ctx, "00000000-0000-4000-8000-000000000000", "api"); err != nil {
		t.Fatal(err)
	}
	b.Status = heartbeat.StatusReady
	if err := hs.Upsert(ctx, b); err != nil {
		t.Fatal(err)
	}
	ov, _ = hs.Overview(ctx, 10)
	if in := ov.Instances[0]; in.Status != heartbeat.StatusReady || in.StoppedAt != nil {
		t.Fatalf("beat after stopped = %+v", in)
	}
	// The same instance ID under another role is a conflict.
	other := b
	other.Role = "outbox"
	if err := hs.Upsert(ctx, other); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("role conflict = %v", err)
	}
	// Invalid beats never reach the database; the CHECKs back that up.
	bad := b
	bad.Checks = []heartbeat.Check{{Name: "postgres", Status: "ok", Code: "dial tcp 10.0.0.1: refused"}}
	if err := hs.Upsert(ctx, bad); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("invalid beat = %v", err)
	}
	for name, q := range map[string]string{
		"role":     `INSERT INTO service_heartbeats (instance_id, role, status, stale_after_ms) VALUES (gen_random_uuid(), 'migrate', 'ready', 30000)`,
		"label":    `INSERT INTO service_heartbeats (instance_id, role, label, status, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'host name', 'ready', 30000)`,
		"status":   `INSERT INTO service_heartbeats (instance_id, role, status, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'fine', 30000)`,
		"stopped":  `INSERT INTO service_heartbeats (instance_id, role, status, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'stopped', 30000)`,
		"checks":   `INSERT INTO service_heartbeats (instance_id, role, status, checks, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'ready', '{}', 30000)`,
		"stale":    `INSERT INTO service_heartbeats (instance_id, role, status, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'ready', 10)`,
		"too many": `INSERT INTO service_heartbeats (instance_id, role, status, checks, stale_after_ms) SELECT gen_random_uuid(), 'api', 'ready', jsonb_agg(i), 30000 FROM generate_series(1, 33) i`,
		"too big":  `INSERT INTO service_heartbeats (instance_id, role, status, checks, stale_after_ms) VALUES (gen_random_uuid(), 'api', 'ready', jsonb_build_array(repeat('x', 9000)), 30000)`,
	} {
		if _, err := pool.Exec(ctx, q); pgCode(err) != pgCheckViolation {
			t.Errorf("%s: err = %v, want a check violation", name, err)
		}
	}
}

// Staleness uses each row's own stale_after and database time; the
// overview counts every row while listing a bounded number; retention
// deletes old rows in bounded batches.
func TestIntegrationHeartbeatStaleAndRetention(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(pool)
	var beats []heartbeat.Beat
	for _, role := range heartbeat.Roles {
		b := newBeat(t, role, heartbeat.StatusReady)
		beats = append(beats, b)
		if err := hs.Upsert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	ov, err := hs.Overview(ctx, 10)
	if err != nil || ov.Status() != "ok" || len(ov.Instances) != len(heartbeat.Roles) || ov.Truncated || ov.At.IsZero() {
		t.Fatalf("all ready = %+v, %v", ov, err)
	}
	// The outbox instance stops refreshing: stale after its 30s.
	age := func(id string, d time.Duration) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE service_heartbeats SET started_at = started_at - $2 * interval '1 millisecond',
			last_seen_at = last_seen_at - $2 * interval '1 millisecond' WHERE instance_id = $1`, id, d.Milliseconds()); err != nil {
			t.Fatal(err)
		}
	}
	age(beats[2].InstanceID, 29*time.Second)
	if ov, _ = hs.Overview(ctx, 10); ov.Roles[2].Stale != 0 || ov.Status() != "ok" {
		t.Fatalf("not yet stale = %+v", ov.Roles)
	}
	age(beats[2].InstanceID, 2*time.Second)
	ov, _ = hs.Overview(ctx, 10)
	if ov.Roles[2].Stale != 1 || ov.Roles[2].Ready != 0 || ov.Status() != "failing" {
		t.Fatalf("stale = %+v", ov.Roles)
	}
	var staleListed bool
	for _, in := range ov.Instances {
		if in.InstanceID == beats[2].InstanceID {
			staleListed = in.Stale
		}
	}
	if !staleListed {
		t.Fatal("stale instance not flagged")
	}
	// A replacement outbox instance makes the role ok again; the stale
	// row stays visible.
	repl := newBeat(t, "outbox", heartbeat.StatusReady)
	if err := hs.Upsert(ctx, repl); err != nil {
		t.Fatal(err)
	}
	if ov, _ = hs.Overview(ctx, 10); ov.Roles[2].Ready != 1 || ov.Roles[2].Stale != 1 || ov.Status() != "ok" {
		t.Fatalf("replacement = %+v", ov.Roles)
	}
	// A not ready worker degrades.
	nr := beats[3]
	nr.Status = heartbeat.StatusNotReady
	if err := hs.Upsert(ctx, nr); err != nil {
		t.Fatal(err)
	}
	if ov, _ = hs.Overview(ctx, 10); ov.Status() != "failing" || ov.Roles[3].NotReady != 1 {
		t.Fatalf("not ready worker = %+v", ov.Roles)
	}
	extra := newBeat(t, "worker-embedding", heartbeat.StatusReady)
	if err := hs.Upsert(ctx, extra); err != nil {
		t.Fatal(err)
	}
	if ov, _ = hs.Overview(ctx, 10); ov.Status() != "degraded" {
		t.Fatalf("degraded = %+v", ov.Roles)
	}
	// Bounded per role, complete counts.
	if err := hs.MarkStopped(ctx, beats[0].InstanceID, "api"); err != nil {
		t.Fatal(err)
	}
	ov, err = hs.Overview(ctx, 1)
	if err != nil || len(ov.Instances) != len(heartbeat.Roles) || !ov.Truncated || ov.Roles[0].Stopped != 1 || ov.Roles[0].Truncated ||
		!ov.Roles[2].Truncated || !ov.Roles[3].Truncated || ov.Roles[3].Ready+ov.Roles[3].NotReady != 2 {
		t.Fatalf("bounded = %+v, %v", ov, err)
	}
	for _, in := range ov.Instances {
		if in.Role == "outbox" && in.InstanceID != repl.InstanceID {
			t.Fatalf("outbox listed %s, want the fresh replacement first", in.InstanceID)
		}
	}
	for _, lim := range []int{0, MaxHeartbeatList + 1} {
		if _, err := hs.Overview(ctx, lim); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Fatalf("limit %d = %v", lim, err)
		}
	}

	// Retention: only rows older than it, at most limit per call.
	age(beats[0].InstanceID, 3*time.Hour)
	age(beats[2].InstanceID, 3*time.Hour)
	age(beats[1].InstanceID, 90*time.Minute)
	n, err := hs.Cleanup(ctx, 2*time.Hour, 1)
	if err != nil || n != 1 {
		t.Fatalf("cleanup = %d, %v", n, err)
	}
	n, err = hs.Cleanup(ctx, 2*time.Hour, 100)
	if err != nil || n != 1 {
		t.Fatalf("cleanup = %d, %v", n, err)
	}
	if n, _ = hs.Cleanup(ctx, 2*time.Hour, 100); n != 0 {
		t.Fatalf("repeated cleanup deleted %d", n)
	}
	if got := countRows(t, pool, `SELECT count(*) FROM service_heartbeats`); got != len(heartbeat.Roles) {
		t.Fatalf("rows after cleanup = %d, want %d", got, len(heartbeat.Roles))
	}
	if _, err := hs.Cleanup(ctx, 0, 1); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("zero retention = %v", err)
	}
}

// A role with more rows than the per-role cap (e.g. crash-looping) never
// hides another role's instances; per role, not stopped rows come first,
// newest first; the 0005 jsonb CHECK rejects non-array values as a CHECK
// violation.
func TestIntegrationHeartbeatPerRoleCap(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(pool)
	api := newBeat(t, "api", heartbeat.StatusReady)
	coord := newBeat(t, "coordinator", heartbeat.StatusReady)
	for _, b := range []heartbeat.Beat{api, coord} {
		if err := hs.Upsert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	const perRole, workers = 5, 12
	var ids []string
	for i := range workers {
		b := newBeat(t, "worker-embedding", heartbeat.StatusReady)
		ids = append(ids, b.InstanceID)
		if err := hs.Upsert(ctx, b); err != nil {
			t.Fatal(err)
		}
		// Older rows first: row i was last seen (workers - i) minutes ago.
		if _, err := pool.Exec(ctx, `UPDATE service_heartbeats SET started_at = started_at - $2 * interval '1 minute',
			last_seen_at = last_seen_at - $2 * interval '1 minute' WHERE instance_id = $1`, b.InstanceID, workers-i); err != nil {
			t.Fatal(err)
		}
	}
	// The newest worker is stopped: it must sort after every not stopped one.
	if err := hs.MarkStopped(ctx, ids[workers-1], "worker-embedding"); err != nil {
		t.Fatal(err)
	}
	ov, err := hs.Overview(ctx, perRole)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	per := map[string]int{}
	for _, in := range ov.Instances {
		per[in.Role]++
		if in.Role == "worker-embedding" {
			got = append(got, in.InstanceID)
		}
	}
	if per["api"] != 1 || per["coordinator"] != 1 || per["worker-embedding"] != perRole || !ov.Truncated ||
		!ov.Roles[3].Truncated || ov.Roles[0].Truncated || ov.Roles[1].Truncated ||
		ov.Roles[3].Stale+ov.Roles[3].Ready != workers-1 || ov.Roles[3].Stopped != 1 {
		t.Fatalf("per-role cap: per %v roles %+v", per, ov.Roles)
	}
	// Not stopped, newest first: ids[10], ids[9], ... (the stopped ids[11] is cut).
	for i, id := range got {
		if id != ids[workers-2-i] {
			t.Fatalf("worker order %v, want newest not stopped first", got)
		}
	}
	ws, _, err := hs.Workers(ctx, 3)
	if err != nil || len(ws) != 3 || ws[0].InstanceID != ids[workers-2] {
		t.Fatalf("workers = %+v, %v", ws, err)
	}
	for name, v := range map[string]string{"object": `'{}'`, "scalar": `'"x"'`, "number": `'3'`, "null json": `'null'`} {
		_, err := pool.Exec(ctx, `INSERT INTO service_heartbeats (instance_id, role, status, checks, stale_after_ms)
			VALUES (gen_random_uuid(), 'api', 'ready', `+v+`::jsonb, 30000)`)
		if pgCode(err) != pgCheckViolation {
			t.Errorf("%s checks: err = %v, want a check violation (23514)", name, err)
		}
	}
}

// Concurrent writers (distinct instances and the same instance) never fail.
func TestIntegrationHeartbeatConcurrentWriters(t *testing.T) {
	pool := migratedPool(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(pool)
	shared := newBeat(t, "api", heartbeat.StatusReady)
	const writers, beatsEach = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, writers*beatsEach*2)
	for w := range writers {
		own := newBeat(t, heartbeat.Roles[w%len(heartbeat.Roles)], heartbeat.StatusReady)
		wg.Go(func() {
			for i := range beatsEach {
				own.Status = []heartbeat.Status{heartbeat.StatusReady, heartbeat.StatusNotReady}[i%2]
				if err := hs.Upsert(ctx, own); err != nil {
					errs <- fmt.Errorf("own: %w", err)
				}
				if err := hs.Upsert(ctx, shared); err != nil {
					errs <- fmt.Errorf("shared: %w", err)
				}
			}
			if err := hs.MarkStopped(ctx, own.InstanceID, own.Role); err != nil {
				errs <- err
			}
		})
	}
	wg.Go(func() {
		for range beatsEach {
			if _, err := hs.Cleanup(ctx, time.Hour, 10); err != nil {
				errs <- fmt.Errorf("cleanup: %w", err)
			}
			if _, err := hs.Overview(ctx, 100); err != nil {
				errs <- fmt.Errorf("overview: %w", err)
			}
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	ov, err := hs.Overview(ctx, 100)
	if err != nil || len(ov.Instances) != writers+1 {
		t.Fatalf("instances = %d, %v", len(ov.Instances), err)
	}
	stopped := 0
	for _, r := range ov.Roles {
		stopped += r.Stopped
	}
	if stopped != writers || ov.Roles[0].Ready != 1 {
		t.Fatalf("roles = %+v", ov.Roles)
	}
}

// Workers attributes active step leases to worker instances by lease owner
// and lists unattributed lease owners separately.
func TestIntegrationHeartbeatWorkers(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	hs := NewHeartbeatStore(f.pool)
	busy := newBeat(t, "worker-embedding", heartbeat.StatusReady)
	idle := newBeat(t, "worker-embedding", heartbeat.StatusReady)
	api := newBeat(t, "api", heartbeat.StatusReady)
	for _, b := range []heartbeat.Beat{busy, idle, api} {
		if err := hs.Upsert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	if err := hs.MarkStopped(ctx, idle.InstanceID, "worker-embedding"); err != nil {
		t.Fatal(err)
	}
	_, s1 := f.createJob(t, "a", 3)
	_, s2 := f.createJob(t, "b", 3)
	_, s3 := f.createJob(t, "c", 3)
	f.claim(t, f.queue(t, s1.ID), heartbeat.LeaseOwner("worker-embedding", busy.InstanceID), time.Minute)
	f.claim(t, f.queue(t, s2.ID), heartbeat.LeaseOwner("worker-embedding", busy.InstanceID), time.Minute)
	f.claim(t, f.queue(t, s3.ID), "worker-embedding-legacy-host-abc", time.Minute)

	ws, orphans, err := hs.Workers(ctx, 10)
	if err != nil || len(ws) != 2 || len(orphans) != 1 {
		t.Fatalf("workers = %+v orphans = %+v, %v", ws, orphans, err)
	}
	w := ws[0]
	if w.InstanceID != busy.InstanceID || w.ActiveSteps != 2 || w.LeaseOwner != "worker-embedding-"+busy.InstanceID ||
		w.OldestStartedAt == nil || w.LeaseExpiresAt == nil || w.Status != heartbeat.StatusReady {
		t.Fatalf("busy worker = %+v", w)
	}
	if w := ws[1]; w.InstanceID != idle.InstanceID || w.ActiveSteps != 0 || w.LeaseExpiresAt != nil || w.Status != heartbeat.StatusStopped {
		t.Fatalf("idle stopped worker = %+v", w)
	}
	if o := orphans[0]; o.Owner != "worker-embedding-legacy-host-abc" || o.ActiveSteps != 1 {
		t.Fatalf("orphan = %+v", o)
	}
	if ws, _, _ := hs.Workers(ctx, 1); len(ws) != 1 {
		t.Fatalf("bounded workers = %d", len(ws))
	}
	if _, _, err := hs.Workers(ctx, 0); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("zero limit = %v", err)
	}
}

func countRows(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(testCtx(t), sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", sql, err)
	}
	return n
}
