// Package storetest is an in-memory metadata.Store for unit tests of the
// metadata handler. It models the contract the handler relies on (see
// metadata.Store), not the PostgreSQL implementation:
//
//   - every method is fenced by the lease: a lease whose fencing token is
//     below MinFencingToken, or whose step was already finished by Apply,
//     is refused with jobs.ErrFenced and changes nothing;
//   - Target returns the stored binding registered with Bind for the
//     lease's job with ReadAt = the store clock (Now), or an error wrapping metadata.ErrNotStored and
//     jobs.ErrInvalidArgument;
//   - with CancelRequested, Target and Apply finish the step canceled and
//     return jobs.ErrCanceled (Apply records nothing); Conflict and Failed
//     are still recorded (as postgres.MetadataStore);
//   - Apply validates the snapshot (metadata.Snapshot.Validate, the
//     store's checks: jobs.ErrInvalidArgument, nothing recorded) and records
//     it at the post as postgres.MetadataStore does: a digest equal to the
//     post's current one creates no version (only the observation
//     advances); a different digest whose observation is superseded by the
//     current version (metadata.Superseded; a version's Snapshot.FetchedAt
//     is its fetch_started_at, the store time when absent) creates no version, points the revision at the
//     current version, advances only its attempt time (last success kept;
//     a revision without one gets the current version's last observation)
//     and appends metadata.unchanged; any other digest — including one equal
//     to an earlier, non-current version (A -> B -> A records 3 versions) —
//     creates version + 1. Otherwise it marks the revision available (last
//     success and attempt now), appends metadata.acquired (new version) or
//     metadata.unchanged and succeeds the step. A snapshot whose MD5 differs
//     from the binding's stored MD5 is refused with jobs.ErrConflict, one of
//     another post with jobs.ErrInvalidArgument;
//   - Conflict marks the revision content_conflict with the reported MD5
//     (an MD5 equal to the stored one is jobs.ErrInvalidArgument); Failed
//     (code like a step error code, jobs.ErrInvalidArgument otherwise)
//     marks it failed with the code, except that a content_conflict state
//     is kept with its code (only the attempt time advances). Neither touches snapshots,
//     versions or the storage binding, and neither finishes the step.
package storetest

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
)

// codeRe is the failure code format (asset_metadata.error_code CHECK).
var codeRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// Method names for fault injection and the call log.
const (
	MethodTarget   = "Target"
	MethodApply    = "Apply"
	MethodConflict = "Conflict"
	MethodFailed   = "Failed"
)

// Call is one recorded call.
type Call struct {
	Method string
	Lease  jobs.Lease
	Code   string
	Err    error
}

// Version is one recorded snapshot version of a post.
type Version struct {
	Version  int
	Digest   [32]byte
	Snapshot metadata.Snapshot
	// FirstObserved / LastObserved are store times.
	FirstObserved, LastObserved time.Time
	// Provenance: the attempt that created the version.
	JobID, StepID string
	Attempt       int
	FencingToken  int64
}

type binding struct {
	assetID  string
	revision int
	target   metadata.Target
}

type postKey struct {
	instance booru.InstanceID
	id       int64
}

type post struct {
	versions []Version
	current  int
}

// Store is an in-memory metadata.Store. Safe for concurrent use.
type Store struct {
	mu sync.Mutex
	// Now is the store's clock (database time); default time.Now.
	Now func() time.Time
	// MinFencingToken fences leases with a lower token.
	MinFencingToken int64
	// CancelRequested makes Target and Apply finish the step canceled.
	CancelRequested bool

	bindings  map[string]binding // by job ID
	posts     map[postKey]*post
	records   map[string]*metadata.Record // by asset/revision
	finished  map[string]bool             // step IDs succeeded by Apply
	faults    map[string][]error
	calls     []Call
	events    []string
	succeeded int
	// superseded counts superseded observations (metadata.unchanged with
	// superseded_observation in the PostgreSQL store).
	superseded int
}

var _ metadata.Store = (*Store)(nil)

// New returns an empty Store.
func New() *Store {
	return &Store{bindings: map[string]binding{}, posts: map[postKey]*post{}, records: map[string]*metadata.Record{},
		finished: map[string]bool{}, faults: map[string][]error{}}
}

// Bind registers the stored binding of a job's asset revision (what B3's
// asset_storage holds for a stored revision).
func (s *Store) Bind(jobID, assetID string, revision int, t metadata.Target) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bindings[jobID] = binding{assetID: assetID, revision: revision, target: t}
}

// Reopen forgets that a step finished (a new step of another job may use
// the same step ID in tests).
func (s *Store) Reopen(stepID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.finished, stepID)
}

// FailNext makes the next calls of method fail with errs (one per call),
// without any change.
func (s *Store) FailNext(method string, errs ...error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults[method] = append(s.faults[method], errs...)
}

// Calls returns the call log.
func (s *Store) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// Count returns how many calls of method succeeded.
func (s *Store) Count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c.Method == method && c.Err == nil {
			n++
		}
	}
	return n
}

// Events returns the appended event types.
func (s *Store) Events() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// Succeeded counts steps succeeded by Apply.
func (s *Store) Succeeded() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.succeeded
}

// Superseded counts Apply calls whose observation was superseded.
func (s *Store) Superseded() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.superseded
}

// Record returns the metadata record of an asset revision (false when no
// attempt recorded anything yet).
func (s *Store) Record(assetID string, revision int) (metadata.Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[recKey(assetID, revision)]
	if !ok {
		return metadata.Record{}, false
	}
	return cloneRecord(*r), true
}

// Versions returns the recorded versions of a post and its current
// version (0 when none).
func (s *Store) Versions(instance booru.InstanceID, postID int64) ([]Version, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.posts[postKey{instance, postID}]
	if !ok {
		return nil, 0
	}
	out := make([]Version, len(p.versions))
	for i, v := range p.versions {
		v.Snapshot = cloneSnapshot(v.Snapshot)
		out[i] = v
	}
	return out, p.current
}

func recKey(assetID string, revision int) string { return fmt.Sprintf("%s/%d", assetID, revision) }

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// begin records the call and returns an injected fault or the fencing
// error. Called with s.mu held.
func (s *Store) begin(method string, l jobs.Lease) error {
	if q := s.faults[method]; len(q) > 0 {
		s.faults[method] = q[1:]
		return q[0]
	}
	if l.FencingToken < s.MinFencingToken || s.finished[l.StepID] {
		return fmt.Errorf("storetest %s: %w", method, jobs.ErrFenced)
	}
	return nil
}

func (s *Store) record(method string, l jobs.Lease, code string, err error) {
	s.calls = append(s.calls, Call{Method: method, Lease: l, Code: code, Err: err})
}

// binding returns the lease's stored binding. Called with s.mu held.
func (s *Store) binding(l jobs.Lease) (binding, error) {
	b, ok := s.bindings[l.JobID]
	if !ok {
		return binding{}, fmt.Errorf("storetest: job %s: %w: %w", l.JobID, metadata.ErrNotStored, jobs.ErrInvalidArgument)
	}
	return b, nil
}

// rec returns (creating) the revision's record. Called with s.mu held.
func (s *Store) rec(b binding) *metadata.Record {
	k := recKey(b.assetID, b.revision)
	r, ok := s.records[k]
	if !ok {
		r = &metadata.Record{AssetID: b.assetID, AssetRevision: b.revision, State: metadata.StateNotAcquired,
			Instance: b.target.Instance, PostID: b.target.PostID}
		s.records[k] = r
	}
	return r
}

// Target implements metadata.Store.
func (s *Store) Target(_ context.Context, l jobs.Lease) (metadata.Target, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodTarget, l)
	var b binding
	if err == nil {
		b, err = s.binding(l)
	}
	if err == nil && s.CancelRequested {
		s.finished[l.StepID] = true
		err = fmt.Errorf("storetest: metadata not read: %w", jobs.ErrCanceled)
	}
	s.record(MethodTarget, l, "", err)
	if err != nil {
		return metadata.Target{}, err
	}
	t := b.target
	t.ReadAt = s.now() // store (database) time before the Booru read
	return t, nil
}

// Apply implements metadata.Store.
func (s *Store) Apply(_ context.Context, l jobs.Lease, snap metadata.Snapshot) (metadata.Applied, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodApply, l)
	var b binding
	if err == nil {
		b, err = s.binding(l)
	}
	switch {
	case err != nil:
	case snap.Validate() != nil:
		err = fmt.Errorf("storetest: %w", snap.Validate())
	case snap.Instance != b.target.Instance || snap.PostID != b.target.PostID:
		err = fmt.Errorf("storetest: snapshot of %s/%d does not match the binding: %w", snap.Instance, snap.PostID, jobs.ErrInvalidArgument)
	case snap.MD5 != b.target.StoredMD5:
		err = fmt.Errorf("storetest: snapshot md5 differs from the stored md5: %w", jobs.ErrConflict)
	case s.CancelRequested:
		s.finished[l.StepID] = true
		err = fmt.Errorf("storetest: metadata not recorded: %w", jobs.ErrCanceled)
	}
	s.record(MethodApply, l, "", err)
	if err != nil {
		return metadata.Applied{}, err
	}
	now := s.now()
	k := postKey{b.target.Instance, b.target.PostID}
	p, ok := s.posts[k]
	if !ok {
		p = &post{}
		s.posts[k] = p
	}
	d := snap.Digest()
	newVersion, superseded := true, false
	if p.current > 0 {
		cur := &p.versions[p.current-1]
		switch {
		case cur.Digest == d:
			newVersion = false
			if now.After(cur.LastObserved) {
				cur.LastObserved = now
			}
		case metadata.Superseded(snap, cur.Snapshot):
			newVersion, superseded = false, true
		}
	}
	if newVersion {
		vs := cloneSnapshot(snap)
		if vs.FetchedAt.IsZero() { // fetch_started_at DEFAULT now()
			vs.FetchedAt = now
		}
		v := Version{Version: len(p.versions) + 1, Digest: d, Snapshot: vs, FirstObserved: now,
			LastObserved: now, JobID: l.JobID, StepID: l.StepID, Attempt: l.Attempt, FencingToken: l.FencingToken}
		p.versions = append(p.versions, v)
		p.current = v.Version
	}
	r := s.rec(b)
	cur := p.versions[p.current-1]
	sn := cloneSnapshot(cur.Snapshot)
	dg := cur.Digest
	obs, attempt := cur.LastObserved, now
	r.State, r.Version, r.Snapshot, r.Digest, r.ObservedAt = metadata.StateAvailable, cur.Version, &sn, &dg, &obs
	r.LastAttemptAt, r.ErrorCode, r.ConflictMD5 = &attempt, "", ""
	switch {
	case !superseded:
		success := now
		r.LastSuccessAt = &success
	case r.LastSuccessAt == nil:
		confirmed := cur.LastObserved
		r.LastSuccessAt = &confirmed
	}
	if newVersion {
		s.events = append(s.events, metadata.EventAcquired)
	} else {
		s.events = append(s.events, metadata.EventUnchanged)
	}
	if superseded {
		s.superseded++
	}
	s.finished[l.StepID] = true
	s.succeeded++
	return metadata.Applied{Record: cloneRecord(*r), NewVersion: newVersion}, nil
}

// Conflict implements metadata.Store.
func (s *Store) Conflict(_ context.Context, l jobs.Lease, reportedMD5 string) (metadata.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodConflict, l)
	var b binding
	if err == nil {
		b, err = s.binding(l)
	}
	if err == nil && reportedMD5 == b.target.StoredMD5 {
		err = fmt.Errorf("storetest: conflict with the stored md5: %w", jobs.ErrInvalidArgument)
	}
	s.record(MethodConflict, l, reportedMD5, err)
	if err != nil {
		return metadata.Record{}, err
	}
	r := s.rec(b)
	now := s.now()
	r.State, r.ConflictMD5, r.LastAttemptAt, r.ErrorCode = metadata.StateContentConflict, reportedMD5, &now, "metadata_content_conflict"
	s.events = append(s.events, metadata.EventConflict)
	return cloneRecord(*r), nil
}

// Failed implements metadata.Store.
func (s *Store) Failed(_ context.Context, l jobs.Lease, code string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodFailed, l)
	var b binding
	if err == nil {
		b, err = s.binding(l)
	}
	if err == nil && !codeRe.MatchString(code) {
		err = fmt.Errorf("storetest: failure code %q: %w", code, jobs.ErrInvalidArgument)
	}
	s.record(MethodFailed, l, code, err)
	if err != nil {
		return err
	}
	r := s.rec(b)
	now := s.now()
	r.LastAttemptAt = &now
	if r.State != metadata.StateContentConflict {
		r.State, r.ErrorCode = metadata.StateFailed, code
	}
	s.events = append(s.events, metadata.EventFailed)
	return nil
}

func cloneSnapshot(s metadata.Snapshot) metadata.Snapshot {
	s.Tags = slices.Clone(s.Tags)
	if s.TagTypes != nil {
		t := make(booru.TagTypes, len(s.TagTypes))
		for k, v := range s.TagTypes {
			t[k] = v
		}
		s.TagTypes = t
	}
	return s
}

func cloneRecord(r metadata.Record) metadata.Record {
	if r.Snapshot != nil {
		sn := cloneSnapshot(*r.Snapshot)
		r.Snapshot = &sn
	}
	return r
}
