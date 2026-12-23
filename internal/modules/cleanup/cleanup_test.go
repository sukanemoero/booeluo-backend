package cleanup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

var t0 = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

const grace = time.Hour

func TestDecide(t *testing.T) {
	old := File{Name: "ab/x.png", ModTime: t0.Add(-grace)}
	young := File{Name: "ab/y.png", ModTime: t0.Add(-grace + time.Second)}
	cases := []struct {
		name string
		f    File
		rev  *jobs.StagedRevision
		want Action
	}{
		{"young unregistered (upload may still commit)", young, nil, Keep},
		{"young inactive", young, &jobs.StagedRevision{}, Keep},
		{"old unregistered", old, nil, RemoveOrphan},
		{"old active unreferenced (release phase decides)", old, &jobs.StagedRevision{Active: true}, Keep},
		{"old active referenced", old, &jobs.StagedRevision{Active: true, Referenced: true}, Keep},
		{"old inactive referenced", old, &jobs.StagedRevision{Referenced: true}, Keep},
		{"old inactive unreferenced", old, &jobs.StagedRevision{}, RemoveReleased},
	}
	for _, c := range cases {
		if got := Decide(c.f, c.rev, t0, grace); got != c.want {
			t.Errorf("%s: Decide = %v, want %v", c.name, got, c.want)
		}
	}
	if StaleTemp(young, t0, grace) || !StaleTemp(old, t0, grace) {
		t.Error("StaleTemp boundary")
	}
}

// fakeFiles is an in-memory staging storage.
type fakeFiles struct {
	mu        sync.Mutex
	files     map[string]File
	temps     map[string]File
	scanErr   error
	removeErr map[string]error
	removed   []string
}

func (f *fakeFiles) Scan() (staged.Listing, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.scanErr != nil {
		return staged.Listing{}, f.scanErr
	}
	var l staged.Listing
	for _, x := range f.files {
		l.Files = append(l.Files, x)
		l.Bytes += x.Size
	}
	for _, x := range f.temps {
		l.Temps = append(l.Temps, x)
	}
	return l, nil
}

func (f *fakeFiles) Remove(key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.removeErr[key]; err != nil {
		return false, err
	}
	if _, ok := f.files[key]; !ok {
		return false, nil
	}
	delete(f.files, key)
	f.removed = append(f.removed, key)
	return true, nil
}

func (f *fakeFiles) RemoveTemp(name string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.temps[name]; !ok {
		return false, nil
	}
	delete(f.temps, name)
	f.removed = append(f.removed, ".tmp/"+name)
	return true, nil
}

func (f *fakeFiles) Usage() staged.Usage { return staged.Usage{Used: 1, Reserved: 2, Quota: 3} }

// fakeStore holds staged revisions by storage reference. idle lists the
// references whose retention elapsed.
type fakeStore struct {
	mu         sync.Mutex
	revs       map[string]jobs.StagedRevision
	idle       map[string]bool
	lookupErr  error
	listErr    error
	lookups    [][]string
	raceRefs   map[string]bool // ReleaseStaged re-check fails (job created meanwhile)
	releaseErr error
	failIDs    map[string]bool // ReleaseStaged errors for these asset IDs
	listCalls  int
	// Release rules of staged_upload inputs, by reference: unstored are
	// not (verifiably) stored and never releasable; transformed are
	// releasable only with releaseTransformed.
	unstored    map[string]bool
	transformed map[string]bool
	// policies records the releaseTransformed argument of every call.
	policies []bool
	// windows records the (retention, failedUnsentRetention) arguments of
	// every call.
	windows [][2]time.Duration
}

// releasable applies the release rules (caller holds mu).
func (s *fakeStore) releasable(ref string, v jobs.StagedRevision, releaseTransformed bool) bool {
	return v.Active && !v.Referenced && s.idle[ref] && !s.unstored[ref] && (releaseTransformed || !s.transformed[ref])
}

func (s *fakeStore) LookupStaged(_ context.Context, refs []string) (map[string]jobs.StagedRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups = append(s.lookups, refs)
	if s.lookupErr != nil {
		return nil, s.lookupErr
	}
	out := map[string]jobs.StagedRevision{}
	for _, r := range refs {
		if v, ok := s.revs[r]; ok {
			out[r] = v
		}
	}
	return out, nil
}

func (s *fakeStore) ListReleasable(_ context.Context, retention, failedUnsent time.Duration, releaseTransformed bool, after *jobs.StagedCursor, limit int) ([]jobs.StagedRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	s.windows = append(s.windows, [2]time.Duration{retention, failedUnsent})
	s.policies = append(s.policies, releaseTransformed)
	if s.listErr != nil {
		return nil, s.listErr
	}
	var out []jobs.StagedRevision
	for ref, v := range s.revs {
		if s.releasable(ref, v, releaseTransformed) {
			out = append(out, v)
		}
	}
	// Ordered by (CreatedAt, AssetID) like the PostgreSQL adapter.
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].AssetID < out[j].AssetID
	})
	if after != nil {
		i := 0
		for i < len(out) && (out[i].CreatedAt.Before(after.CreatedAt) ||
			out[i].CreatedAt.Equal(after.CreatedAt) && out[i].AssetID <= after.AssetID) {
			i++
		}
		out = out[i:]
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *fakeStore) ReleaseStaged(_ context.Context, assetID string, _ int, retention, failedUnsent time.Duration, releaseTransformed bool) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windows = append(s.windows, [2]time.Duration{retention, failedUnsent})
	s.policies = append(s.policies, releaseTransformed)
	if s.releaseErr != nil {
		return false, s.releaseErr
	}
	if s.failIDs[assetID] {
		return false, errors.New("release failed")
	}
	for ref, v := range s.revs {
		if v.AssetID != assetID {
			continue
		}
		if s.raceRefs[ref] || !s.releasable(ref, v, releaseTransformed) {
			return false, nil
		}
		v.Active = false
		s.revs[ref] = v
		return true, nil
	}
	return false, jobs.ErrNotFound
}

// failedUnsent is the failed-unsent retention of newRec.
const failedUnsent = 7 * 24 * time.Hour

func newRec(t *testing.T, files *fakeFiles, store *fakeStore, batch int) *Reconciler {
	t.Helper()
	r, err := New(files, store, Options{Interval: time.Minute, OrphanGrace: grace, Retention: 24 * time.Hour, FailedUnsentRetention: failedUnsent,
		BatchSize: batch, Now: func() time.Time { return t0 }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func file(name string, age time.Duration) File {
	return File{Name: name, Size: 10, ModTime: t0.Add(-age)}
}

func rev(id, ref string, active, referenced bool) jobs.StagedRevision {
	return jobs.StagedRevision{AssetID: id, Revision: 1, StorageRef: ref, Active: active, Referenced: referenced}
}

func TestTickPolicy(t *testing.T) {
	files := &fakeFiles{
		files: map[string]File{
			"aa/orphan-old":     file("aa/orphan-old", 2*grace),
			"aa/orphan-young":   file("aa/orphan-young", time.Minute),
			"bb/referenced":     file("bb/referenced", 48*time.Hour),
			"bb/active-recent":  file("bb/active-recent", 2*grace),
			"bb/active-idle":    file("bb/active-idle", 48*time.Hour),
			"bb/inactive":       file("bb/inactive", 2*grace),
			"bb/inactive-inuse": file("bb/inactive-inuse", 2*grace),
			"bb/race":           file("bb/race", 48*time.Hour),
		},
		temps: map[string]File{"old.part": file("old.part", 2*grace), "new.part": file("new.part", time.Second)},
	}
	store := &fakeStore{
		revs: map[string]jobs.StagedRevision{
			"bb/referenced":     rev("a1", "bb/referenced", true, true),
			"bb/active-recent":  rev("a2", "bb/active-recent", true, false),
			"bb/active-idle":    rev("a3", "bb/active-idle", true, false),
			"bb/inactive":       rev("a4", "bb/inactive", false, false),
			"bb/inactive-inuse": rev("a5", "bb/inactive-inuse", false, true),
			"bb/race":           rev("a6", "bb/race", true, false),
		},
		idle:     map[string]bool{"bb/active-idle": true, "bb/race": true, "bb/referenced": true},
		raceRefs: map[string]bool{"bb/race": true},
	}
	r := newRec(t, files, store, 100)
	res, err := r.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := Result{TempsRemoved: 1, Released: 1, ReleasedRemoved: 1, OrphansRemoved: 1, InactiveRemoved: 1, Files: 8, Temps: 2}
	if res != want {
		t.Fatalf("result = %+v, want %+v", res, want)
	}
	sort.Strings(files.removed)
	if got := strings.Join(files.removed, " "); got != ".tmp/old.part aa/orphan-old bb/active-idle bb/inactive" {
		t.Fatalf("removed = %s", got)
	}
	for _, keep := range []string{"aa/orphan-young", "bb/referenced", "bb/active-recent", "bb/inactive-inuse", "bb/race"} {
		if _, ok := files.files[keep]; !ok {
			t.Errorf("%s was removed", keep)
		}
	}
	if store.revs["bb/active-idle"].Active || !store.revs["bb/race"].Active {
		t.Error("release state wrong")
	}
	// Young files are never looked up.
	for _, l := range store.lookups {
		for _, ref := range l {
			if ref == "aa/orphan-young" {
				t.Error("young file looked up")
			}
		}
	}
	// Both retentions reach the store unchanged.
	if len(store.windows) == 0 {
		t.Fatal("store not called")
	}
	for _, w := range store.windows {
		if w != [2]time.Duration{24 * time.Hour, failedUnsent} {
			t.Fatalf("store got retentions %v", w)
		}
	}
	// A second tick finds nothing more to do.
	res, err = r.Tick(context.Background())
	if err != nil || res.TempsRemoved+res.Released+res.OrphansRemoved+res.InactiveRemoved != 0 {
		t.Fatalf("second tick = %+v %v", res, err)
	}
	var buf bytes.Buffer
	if err := r.WriteMetrics(&buf); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"booeluo_staging_cleanup_runs_total 2", "booeluo_staging_cleanup_orphans_removed_total 1",
		"booeluo_staging_cleanup_released_total 1", "booeluo_staging_cleanup_temps_removed_total 1", "booeluo_staging_quota_bytes 3",
		"booeluo_staging_files 5"} {
		if !strings.Contains(buf.String(), line+"\n") {
			t.Errorf("metrics lack %q:\n%s", line, buf.String())
		}
	}
}

func TestTickBudgetAndErrors(t *testing.T) {
	files := &fakeFiles{files: map[string]File{}, temps: map[string]File{}}
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		files.files["aa/"+n] = file("aa/"+n, grace+time.Duration(len(n))*time.Second)
	}
	store := &fakeStore{revs: map[string]jobs.StagedRevision{}}
	r := newRec(t, files, store, 2)
	res, err := r.Tick(context.Background())
	if err != nil || res.OrphansRemoved != 2 || !res.Backlog {
		t.Fatalf("budgeted tick = %+v %v", res, err)
	}
	// Lookups are chunked by the batch size.
	for _, l := range store.lookups {
		if len(l) > 2 {
			t.Fatalf("lookup of %d refs", len(l))
		}
	}
	res, _ = r.Tick(context.Background())
	res2, _ := r.Tick(context.Background())
	if res.OrphansRemoved+res2.OrphansRemoved != 3 || len(files.files) != 0 {
		t.Fatalf("remaining = %v", files.files)
	}

	// A failed lookup removes nothing (unknown means keep).
	files.files["aa/x"] = file("aa/x", 2*grace)
	store.lookupErr = errors.New("db down")
	if _, err := r.Tick(context.Background()); err == nil {
		t.Fatal("lookup error not reported")
	}
	if _, ok := files.files["aa/x"]; !ok {
		t.Fatal("file removed although the lookup failed")
	}
	store.lookupErr = nil
	// Scan failure.
	files.scanErr = errors.New("io")
	if _, err := r.Tick(context.Background()); err == nil {
		t.Fatal("scan error not reported")
	}
	if s := r.Stats(); s.FailedRuns != 2 {
		t.Fatalf("stats = %+v", s)
	}
	files.scanErr = nil
	// A release whose file removal fails is finished by the orphan phase
	// of a later tick (inactive, unreferenced).
	files.files["bb/rel"] = file("bb/rel", 2*grace)
	store.revs["bb/rel"] = rev("r1", "bb/rel", true, false)
	store.idle = map[string]bool{"bb/rel": true}
	files.removeErr = map[string]error{"bb/rel": errors.New("eio")}
	if res, err := r.Tick(context.Background()); err == nil || res.Released != 1 {
		t.Fatalf("release tick = %+v %v", res, err)
	}
	files.removeErr = nil
	res, err = r.Tick(context.Background())
	if err != nil || res.InactiveRemoved != 1 {
		t.Fatalf("follow-up tick = %+v %v", res, err)
	}
}

func TestOptions(t *testing.T) {
	good := Options{Interval: time.Second, OrphanGrace: time.Second, Retention: time.Second, FailedUnsentRetention: time.Second, BatchSize: MaxBatchSize}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, mut := range []func(*Options){
		func(o *Options) { o.Interval = 0 },
		func(o *Options) { o.OrphanGrace = 0 },
		func(o *Options) { o.Retention = 0 },
		func(o *Options) { o.FailedUnsentRetention = 0 },
		func(o *Options) { o.FailedUnsentRetention = o.Retention - time.Nanosecond },
		func(o *Options) { o.BatchSize = 0 },
		func(o *Options) { o.BatchSize = MaxBatchSize + 1 },
	} {
		o := good
		mut(&o)
		if o.Validate() == nil {
			t.Errorf("invalid options accepted: %+v", o)
		}
	}
	if _, err := New(nil, &fakeStore{}, good); err == nil {
		t.Error("nil files accepted")
	}
}

func TestRunStops(t *testing.T) {
	r := newRec(t, &fakeFiles{files: map[string]File{}, temps: map[string]File{}}, &fakeStore{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
}

// Candidates that keep failing (or keep being re-checked as not
// releasable) cannot starve the candidates behind them: the release phase
// continues after them on the next tick and wraps around at the end.
func TestReleaseDoesNotStarve(t *testing.T) {
	files := &fakeFiles{files: map[string]File{}, temps: map[string]File{}}
	store := &fakeStore{revs: map[string]jobs.StagedRevision{}, idle: map[string]bool{}, failIDs: map[string]bool{}}
	for i := range 6 {
		ref := fmt.Sprintf("aa/f%d", i)
		files.files[ref] = file(ref, time.Minute) // young: phase 3 ignores them
		r := rev(fmt.Sprintf("id%d", i), ref, true, false)
		r.CreatedAt = t0.Add(time.Duration(i) * time.Second)
		store.revs[ref] = r
		store.idle[ref] = true
		if i < 2 {
			store.failIDs[r.AssetID] = true // the two oldest always fail
		}
	}
	r := newRec(t, files, store, 2) // the failing pair fills a whole listing
	released := 0
	for range 4 {
		res, _ := r.Tick(context.Background())
		released += res.Released
	}
	if released != 4 {
		t.Fatalf("released %d of the 4 releasable inputs behind the failing ones", released)
	}
	for i := 2; i < 6; i++ {
		if store.revs[fmt.Sprintf("aa/f%d", i)].Active {
			t.Errorf("input %d not released", i)
		}
	}
	// The failing ones are still retried after the wrap-around.
	if res, err := r.Tick(context.Background()); err == nil || res.Released != 0 {
		t.Fatalf("wrap-around tick = %+v %v", res, err)
	}
}
