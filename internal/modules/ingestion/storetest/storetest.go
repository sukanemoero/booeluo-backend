// Package storetest is an in-memory storage.Store for unit tests of the
// ingestion handler. It models the contract the handler relies on (see
// storage.Store): every method is fenced by the lease (a lease whose
// fencing token is below MinFencingToken is refused with jobs.ErrFenced and
// changes nothing), MarkSending counts sends and refuses beyond maxSends
// with storage.ErrSendLimit, Observe records evidence (an OpPending
// observation answers the MarkSending it follows: the request never left,
// so it is not counted), and CompleteStored binds, records the verified
// content, succeeds the step and is idempotent for identical content.
//
// It is not the PostgreSQL implementation; it encodes the assumptions the
// handler makes about it, listed in the B3 integration notes.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/storage"
)

// Method names for fault injection and the call log.
const (
	MethodOpen           = "Open"
	MethodMarkSending    = "MarkSending"
	MethodObserve        = "Observe"
	MethodUnresolved     = "Unresolved"
	MethodCompleteStored = "CompleteStored"
)

// Call is one recorded call.
type Call struct {
	Method      string
	Observation storage.Observation
	Code        string
	Err         error
}

// Store is an in-memory storage.Store. Safe for concurrent use.
type Store struct {
	mu sync.Mutex
	// Now is the store's clock (database time); default time.Now.
	Now func() time.Time
	// MinFencingToken fences leases with a lower token.
	MinFencingToken int64
	// CancelRequested makes CompleteStored record the binding and return
	// jobs.ErrCanceled.
	CancelRequested bool
	// RejectPending makes Observe refuse OpPending observations with
	// jobs.ErrInvalidArgument (a store without that contract extension).
	RejectPending bool

	ops       map[string]*storage.Operation
	keys      map[string]string
	records   map[string]*storage.Record
	prov      map[string]storage.Provenance
	faults    map[string][]error
	calls     []Call
	events    []string
	succeeded int
	nextID    int
}

var _ storage.Store = (*Store)(nil)

// New returns an empty Store.
func New() *Store {
	return &Store{ops: map[string]*storage.Operation{}, keys: map[string]string{}, records: map[string]*storage.Record{},
		prov: map[string]storage.Provenance{}, faults: map[string][]error{}}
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

// Succeeded counts steps succeeded by CompleteStored.
func (s *Store) Succeeded() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.succeeded
}

// Operation returns the operation of an asset revision (any instance).
func (s *Store) Operation(assetID string, revision int) (storage.Operation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, op := range s.ops {
		if op.AssetID == assetID && op.AssetRevision == revision {
			return *op, true
		}
	}
	return storage.Operation{}, false
}

// Record returns the storage record of an asset revision.
func (s *Store) Record(assetID string, revision int) (storage.Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[recKey(assetID, revision)]
	if !ok {
		return storage.Record{}, false
	}
	return *r, true
}

// SetOperation overwrites an operation (test setup, e.g. an old send).
func (s *Store) SetOperation(op storage.Operation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.ops[op.ID]; ok {
		*cur = op
	}
}

func recKey(assetID string, revision int) string { return assetID + "/" + strconv.Itoa(revision) }

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// begin checks injected faults and the fence. Called with s.mu held.
func (s *Store) begin(method string, l jobs.Lease) error {
	if q := s.faults[method]; len(q) > 0 {
		s.faults[method] = q[1:]
		return q[0]
	}
	if l.FencingToken < s.MinFencingToken {
		return fmt.Errorf("storetest %s: %w", method, jobs.ErrFenced)
	}
	return nil
}

func (s *Store) record(c Call) { s.calls = append(s.calls, c) }

// Open implements storage.Store.
func (s *Store) Open(_ context.Context, l jobs.Lease, in storage.Input) (storage.Operation, storage.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.begin(MethodOpen, l); err != nil {
		s.record(Call{Method: MethodOpen, Err: err})
		return storage.Operation{}, storage.Record{}, err
	}
	key := recKey(in.AssetID, in.AssetRevision) + "@" + string(in.Instance)
	id, ok := s.keys[key]
	if !ok {
		s.nextID++
		id = fmt.Sprintf("op-%d", s.nextID)
		now := s.now()
		s.keys[key] = id
		s.ops[id] = &storage.Operation{ID: id, AssetID: in.AssetID, AssetRevision: in.AssetRevision, Instance: in.Instance,
			State: storage.OpPending, CreatedAt: now, UpdatedAt: now}
	}
	rk := recKey(in.AssetID, in.AssetRevision)
	r, ok := s.records[rk]
	if !ok {
		now := s.now()
		r = &storage.Record{AssetID: in.AssetID, AssetRevision: in.AssetRevision, State: storage.StatePending,
			Instance: in.Instance, UploadSHA256: in.UploadSHA256, UploadSize: in.UploadSize, MediaType: in.MediaType,
			CreatedAt: now, UpdatedAt: now}
		s.records[rk] = r
	} else if r.UploadSHA256 != in.UploadSHA256 || r.UploadSize != in.UploadSize {
		err := fmt.Errorf("storetest open: %w: input differs from the recorded revision", jobs.ErrConflict)
		s.record(Call{Method: MethodOpen, Err: err})
		return storage.Operation{}, storage.Record{}, err
	}
	s.record(Call{Method: MethodOpen})
	return *s.ops[id], *r, nil
}

func (s *Store) op(id string) (*storage.Operation, *storage.Record, error) {
	op, ok := s.ops[id]
	if !ok {
		return nil, nil, fmt.Errorf("storetest: %w: operation", jobs.ErrNotFound)
	}
	return op, s.records[recKey(op.AssetID, op.AssetRevision)], nil
}

// MarkSending implements storage.Store.
func (s *Store) MarkSending(_ context.Context, l jobs.Lease, opID string, maxSends int) (storage.Operation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodMarkSending, l)
	var op *storage.Operation
	var r *storage.Record
	if err == nil {
		op, r, err = s.op(opID)
	}
	if err == nil {
		switch {
		case op.State == storage.OpUnresolved:
			err = fmt.Errorf("storetest mark sending: %w", storage.ErrReconcileRequired)
		case op.State == storage.OpUploaded || op.State == storage.OpVerified:
			err = fmt.Errorf("storetest mark sending: %w: post already known", jobs.ErrInvalidTransition)
		case op.SendCount >= maxSends:
			err = storage.ErrSendLimit
		}
	}
	if err != nil {
		s.record(Call{Method: MethodMarkSending, Err: err})
		return storage.Operation{}, err
	}
	now := s.now()
	op.SendCount++
	op.LastSendAt = &now
	op.State = storage.OpSending
	op.UpdatedAt = now
	r.State = storage.StateUploading
	s.events = append(s.events, storage.EventUploading)
	s.record(Call{Method: MethodMarkSending})
	return *op, nil
}

// Observe implements storage.Store.
func (s *Store) Observe(_ context.Context, l jobs.Lease, opID string, o storage.Observation) (storage.Operation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodObserve, l)
	var op *storage.Operation
	var r *storage.Record
	if err == nil {
		op, r, err = s.op(opID)
	}
	if err == nil {
		switch {
		case op.State == storage.OpUnresolved:
			err = fmt.Errorf("storetest observe: %w", storage.ErrReconcileRequired)
		case o.State == storage.OpPending && s.RejectPending:
			err = fmt.Errorf("storetest observe: %w: state pending", jobs.ErrInvalidArgument)
		case len(o.Evidence) > storage.MaxEvidenceBytes || (len(o.Evidence) > 0 && !json.Valid(o.Evidence)):
			err = fmt.Errorf("storetest observe: %w: evidence", jobs.ErrInvalidArgument)
		case o.State == storage.OpUploaded && (o.PostID <= 0 || o.Provenance == ""):
			err = fmt.Errorf("storetest observe: %w: uploaded needs a post and provenance", jobs.ErrInvalidArgument)
		case o.State == storage.OpUploaded && op.PostID > 0 && op.PostID != o.PostID:
			err = fmt.Errorf("storetest observe: %w: a different post is already bound", jobs.ErrConflict)
		case o.State == storage.OpPending && op.State != storage.OpSending:
			err = fmt.Errorf("storetest observe: %w: pending only answers a recorded send", jobs.ErrInvalidTransition)
		case o.State != storage.OpPending && o.State != storage.OpUncertain && o.State != storage.OpUploaded && o.State != storage.OpFailed:
			err = fmt.Errorf("storetest observe: %w: state %s", jobs.ErrInvalidArgument, o.State)
		}
	}
	if err != nil {
		s.record(Call{Method: MethodObserve, Observation: o, Err: err})
		return storage.Operation{}, err
	}
	now := s.now()
	op.State, op.ErrorCode, op.UpdatedAt = o.State, o.Code, now
	switch o.State {
	case storage.OpPending:
		op.SendCount--
		r.State = storage.StatePending
	case storage.OpUncertain:
		r.State = storage.StateUncertain
		s.events = append(s.events, storage.EventUncertain)
	case storage.OpUploaded:
		op.PostID = o.PostID
		if _, ok := s.prov[opID]; !ok {
			s.prov[opID] = o.Provenance
		}
		r.State = storage.StateVerificationPending
	case storage.OpFailed:
		r.State = storage.StateFailed
		s.events = append(s.events, storage.EventFailed)
	}
	s.record(Call{Method: MethodObserve, Observation: o})
	return *op, nil
}

// Unresolved implements storage.Store.
func (s *Store) Unresolved(_ context.Context, l jobs.Lease, opID, code, reason string, evidence json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodUnresolved, l)
	var op *storage.Operation
	var r *storage.Record
	if err == nil {
		op, r, err = s.op(opID)
	}
	if err == nil && (len(evidence) > storage.MaxEvidenceBytes || len(reason) > 512 || code == "") {
		err = fmt.Errorf("storetest unresolved: %w", jobs.ErrInvalidArgument)
	}
	if err != nil {
		s.record(Call{Method: MethodUnresolved, Code: code, Err: err})
		return err
	}
	op.State, op.ErrorCode, op.UpdatedAt = storage.OpUnresolved, code, s.now()
	r.State, r.UnresolvedReason = storage.StateUnresolved, reason
	s.events = append(s.events, storage.EventUnresolved)
	s.record(Call{Method: MethodUnresolved, Code: code})
	return nil
}

// CompleteStored implements storage.Store.
func (s *Store) CompleteStored(_ context.Context, l jobs.Lease, opID string, c storage.StoredContent) (storage.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.begin(MethodCompleteStored, l)
	var op *storage.Operation
	var r *storage.Record
	if err == nil {
		op, r, err = s.op(opID)
	}
	if err == nil {
		switch {
		case c.PostID <= 0 || c.StoredSize <= 0 || len(c.BooruMD5) != 32 || c.Provenance == "":
			err = fmt.Errorf("storetest complete: %w: content", jobs.ErrInvalidArgument)
		case op.State != storage.OpUploaded && op.State != storage.OpVerified:
			// As in PostgreSQL: a post must be observed (or the record
			// replayed through a verified operation).
			err = fmt.Errorf("storetest complete: %w: operation is %s", jobs.ErrInvalidTransition, op.State)
		case op.PostID > 0 && op.PostID != c.PostID:
			err = fmt.Errorf("storetest complete: %w: a different post is bound", jobs.ErrConflict)
		case r.State == storage.StateStored && (r.PostID != c.PostID || *r.StoredSHA256 != c.StoredSHA256):
			err = fmt.Errorf("storetest complete: %w: stored content differs", jobs.ErrConflict)
		}
	}
	if err != nil {
		s.record(Call{Method: MethodCompleteStored, Err: err})
		return storage.Record{}, err
	}
	now := s.now()
	if r.State != storage.StateStored {
		prov := c.Provenance
		if p, ok := s.prov[opID]; ok {
			prov = p
		}
		sum, size, tr := c.StoredSHA256, c.StoredSize, c.StoredSHA256 != r.UploadSHA256
		r.State, r.PostID, r.Provenance, r.BooruMD5 = storage.StateStored, c.PostID, prov, c.BooruMD5
		r.StoredSHA256, r.StoredSize, r.Transformed, r.VerifiedAt, r.UpdatedAt = &sum, &size, &tr, &now, now
		op.State, op.PostID, op.UpdatedAt = storage.OpVerified, c.PostID, now
		s.events = append(s.events, storage.EventStored)
		if tr {
			s.events = append(s.events, storage.EventTransformed)
		}
	}
	s.record(Call{Method: MethodCompleteStored})
	if s.CancelRequested {
		return *r, fmt.Errorf("storetest complete: %w", jobs.ErrCanceled)
	}
	s.succeeded++
	return *r, nil
}

// ErrInjected is a convenience error for FailNext.
var ErrInjected = errors.New("storetest: injected failure")
