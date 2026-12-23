// Package storage is the domain contract of permanent image storage (P1
// B3): the binding of a Processing asset revision to a Booru post, the
// verified stored content, and the durable upload operation that survives
// worker attempts.
//
// Invariants (enforced by the store and migration 0007):
//
//   - One storage record per asset revision; at most one effective post
//     binding per asset revision. A post (instance, external id) may back
//     several asset revisions (identical content uploaded twice); access is
//     always decided by the asset, never by the post.
//   - UploadSHA256 (the submitted bytes, = the asset revision digest),
//     StoredSHA256 (bytes read back from the Booru) and BooruMD5 (reported
//     by the Booru) are kept separately. Transformed = StoredSHA256 differs
//     from UploadSHA256; it is a reported fact (Moebooru strips JPEG
//     metadata segments), never treated as corruption by itself.
//   - An external upload is not part of a database transaction. Before any
//     send, the operation records it (MarkSending, a committed fenced
//     write). A send whose outcome is unknown leaves the operation
//     uncertain; the next attempt reconciles before it may send again. No
//     exactly-once claim is made.
//   - The staged input is retained unless the record is Stored and the
//     retention policy allows release (Transformed inputs are retained
//     unless api.uploads.cleanup.release_transformed). Failed, canceled,
//     uncertain and unresolved inputs are never released automatically.
//   - Cancellation never deletes a Booru post; a binding that was confirmed
//     is recorded even when the job ends canceled.
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// State is the storage state of one asset revision.
type State string

// Storage states (asset_storage.state).
const (
	// StatePending: accepted, nothing sent yet.
	StatePending State = "pending"
	// StateUploading: a send is recorded and may be in flight.
	StateUploading State = "uploading"
	// StateUncertain: a send may have reached the Booru but its outcome is
	// unknown; the next attempt reconciles before any further send.
	StateUncertain State = "uncertain"
	// StateVerificationPending: the post is known; the stored original has
	// not been verified yet.
	StateVerificationPending State = "verification_pending"
	// StateStored: the post binding and the verified stored content are
	// committed.
	StateStored State = "stored"
	// StateFailed: definitively not stored (rejected before anything was
	// created, e.g. invalid input or unauthorized).
	StateFailed State = "failed"
	// StateUnresolved: the outcome could not be established; staging is
	// retained and an operator reconcile is required.
	StateUnresolved State = "unresolved"
)

// Valid reports whether s is a known state.
func (s State) Valid() bool {
	switch s {
	case StatePending, StateUploading, StateUncertain, StateVerificationPending, StateStored, StateFailed, StateUnresolved:
		return true
	}
	return false
}

// Provenance records how a binding was established.
type Provenance string

// Provenances.
const (
	// ProvenanceCreated: the Booru answered a send with a new post.
	ProvenanceCreated Provenance = "created"
	// ProvenanceDuplicate: the Booru answered a send with an existing post
	// holding the same stored content (Moebooru 423).
	ProvenanceDuplicate Provenance = "duplicate_existing"
	// ProvenanceReconciled: established after an uncertain send, by lookup
	// or by a re-send of the identical bytes.
	ProvenanceReconciled Provenance = "reconciled"
)

// OperationState is the state of the durable upload operation.
type OperationState string

// Operation states (booru_upload_operations.state).
const (
	OpPending    OperationState = "pending"
	OpSending    OperationState = "sending"
	OpUncertain  OperationState = "uncertain"
	OpUploaded   OperationState = "uploaded"
	OpVerified   OperationState = "verified"
	OpFailed     OperationState = "failed"
	OpUnresolved OperationState = "unresolved"
)

// Input identifies the staged input of an ingestion attempt.
type Input struct {
	AssetID       string
	AssetRevision int
	Instance      booru.InstanceID
	UploadSHA256  [32]byte
	UploadSize    int64
	// MediaType is the validated media type of the submitted bytes
	// (image/png, image/jpeg).
	MediaType string
}

// Operation is the durable upload operation of one input on one instance.
type Operation struct {
	ID            string
	AssetID       string
	AssetRevision int
	Instance      booru.InstanceID
	State         OperationState
	// SendCount counts recorded sends (MarkSending).
	SendCount  int
	LastSendAt *time.Time
	// PostID is the external post once known (0 otherwise).
	PostID    int64
	ErrorCode string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Observation is evidence recorded after a send or a reconcile lookup.
type Observation struct {
	// State is OpUncertain (outcome unknown), OpUploaded (post known) or
	// OpFailed (definitively not created).
	State OperationState
	// PostID and Provenance are set with OpUploaded.
	PostID     int64
	Provenance Provenance
	// Code is a stable machine code (e.g. booru_uncertain, booru_invalid).
	Code string
	// Evidence is bounded, secret-free detail (HTTP status class, lookup
	// counts); at most MaxEvidenceBytes when encoded.
	Evidence json.RawMessage
}

// MaxEvidenceBytes bounds Observation.Evidence.
const MaxEvidenceBytes = 4096

// StoredContent is the verified stored original.
type StoredContent struct {
	PostID       int64
	Provenance   Provenance
	StoredSHA256 [32]byte
	StoredSize   int64
	// BooruMD5 is the lower-case hex MD5 reported by the Booru; the adapter
	// verified it equals the MD5 of the bytes read back.
	BooruMD5   string
	PostStatus booru.PostStatus
}

// Record is the storage view of one asset revision (API/SSE).
type Record struct {
	AssetID       string
	AssetRevision int
	State         State
	Instance      booru.InstanceID
	PostID        int64
	UploadSHA256  [32]byte
	UploadSize    int64
	MediaType     string
	StoredSHA256  *[32]byte
	StoredSize    *int64
	BooruMD5      string
	Transformed   *bool
	Provenance    Provenance
	// UnresolvedReason is a safe message (no secrets, paths or URLs).
	UnresolvedReason string
	StagingReleased  bool
	// StagingDiscarded: the staged original was released without ever
	// being sent (canceled or failed upload, after the staging retention);
	// the revision is invalidated and nothing was stored.
	StagingDiscarded bool
	ExactReused bool
	ResolvedAssetID string
	ResolvedRevision int
	VerifiedAt       *time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// Store is the fenced persistence port of the ingestion worker. Every
// method takes the attempt's lease and runs one transaction that first
// verifies the lease (ownership, fencing token, dispatch generation,
// expiry) exactly like the step commit primitives; a stale attempt gets
// jobs.ErrFenced / ErrStaleDispatch / ErrLeaseLost and changes nothing.
// These are the only durable writes an ingestion handler may make before
// its Commit (worker runtime: fenced checkpoints).
type Store interface {
	// Open loads, or creates in state pending, the operation and storage
	// record of the attempt's input (idempotent). It also returns the
	// current storage record.
	Open(ctx context.Context, l jobs.Lease, in Input) (Operation, Record, error)
	// MarkSending records that a send is about to start (SendCount+1,
	// state sending, storage uploading). It must be committed before the
	// HTTP request and fails with ErrSendLimit when SendCount already
	// reached maxSends.
	MarkSending(ctx context.Context, l jobs.Lease, opID string, maxSends int) (Operation, error)
	// Observe records the evidence of a send or reconcile lookup
	// (uncertain, uploaded with a post, or failed).
	Observe(ctx context.Context, l jobs.Lease, opID string, o Observation) (Operation, error)
	// Unresolved marks the operation and storage record unresolved with a
	// safe reason; the step is then failed permanently by the runtime.
	Unresolved(ctx context.Context, l jobs.Lease, opID, code, reason string, evidence json.RawMessage) error
	// CompleteStored is the ingestion Commit: in one fenced transaction it
	// upserts the post, binds it to the asset revision, records the verified
	// content (Transformed derived from the hashes), marks the operation
	// verified, appends the storage events and succeeds the step. If
	// cancellation was requested, the binding and content are still
	// recorded, the step becomes canceled and jobs.ErrCanceled is returned.
	CompleteStored(ctx context.Context, l jobs.Lease, opID string, c StoredContent) (Record, error)
}

// Reader is the read port of the API (owner checks are done by the API on
// the job/asset first).
type Reader interface {
	// ForRevision returns the storage record of an asset revision, or
	// jobs.ErrNotFound when the revision has none (P0 inputs).
	ForRevision(ctx context.Context, assetID string, revision int) (Record, error)
}

// Errors.
var (
	// ErrSendLimit: the operation reached ingestion.max_sends.
	ErrSendLimit = errors.New("storage: send limit reached")
	// ErrReconcileRequired: an explicit (operator) retry of an uncertain or
	// unresolved storage job needs the duplicate-risk acknowledgement.
	ErrReconcileRequired = errors.New("storage: reconcile acknowledgement required")
)

// Job event types appended by the store (payloads carry no secrets, paths
// or URLs).
const (
	EventUploading   = "storage.uploading"
	EventUncertain   = "storage.uncertain"
	EventStored      = "storage.stored"
	EventTransformed = "storage.transformed"
	EventUnresolved  = "storage.unresolved"
	EventFailed      = "storage.failed"
	EventReconcile   = "storage.reconcile_requested"
	EventReleased    = "staging.released"
	// EventDiscarded: the staged original of a canceled or failed upload
	// that never sent anything to the Booru was released after the
	// staging retention (the revision is invalidated, the asset deleted).
	EventDiscarded = "staging.discarded"
)
