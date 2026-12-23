// Package lifecycle is the integrity watchdog and the asset lifecycle
// controller (knowledge/03-booru-integrity.md sections 4-6).
//
// The watchdog is read-only toward the Booru and the stored originals: it
// observes posts (API) and, optionally, original content (SHA-256), records
// every observation as evidence, and moves an asset revision's integrity
// status only after several consecutive conclusive observations behind a
// passed health gate. It distinguishes:
//
//	missing           post present, original confirmed absent, storage healthy
//	changed           stored content differs from the verified digest (quarantined)
//	deletion_pending  the Booru reports the post deleted
//	deleted           confirmed deletion (intent + Booru, or an operator)
//	unknown           post absent / not visible: never treated as deleted
//
// Unauthorized, unavailable, throttled and other errors are inconclusive:
// they never move a status, and any of them in a batch (or a probe failure
// before it) aborts the batch's transitions (storage/API outage gate). A
// batch in which more than MaxChangeFraction of the targets would move is
// recorded as evidence only (mass-change guard) and needs an operator.
//
// No original is ever deleted. A confirmed deletion (ConfirmDeletion) bumps
// the asset generation, marks the asset deleted and its revisions
// invalidated, and invalidates the derived, readable layers (artifacts,
// vectors, observations, previews, AI graph edges, open writeback
// proposals) in one transaction; shared entities and human edges are kept
// (read paths filter them by asset lifecycle). In-flight work that commits
// later is fenced by the generation it was bound to.
package lifecycle

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
)

// Status is an integrity status.
type Status string

// Statuses.
const (
	StatusActive          Status = "active"
	StatusMissing         Status = "missing"
	StatusChanged         Status = "changed"
	StatusDeletionPending Status = "deletion_pending"
	StatusDeleted         Status = "deleted"
	StatusUnknown         Status = "unknown"
)

// Kind is an observation kind.
type Kind string

// Observation kinds.
const (
	KindOK              Kind = "ok"
	KindPostAbsent      Kind = "post_absent"
	KindPostDeleted     Kind = "post_deleted"
	KindMD5Mismatch     Kind = "md5_mismatch"
	KindOriginalMissing Kind = "original_missing"
	KindDigestMismatch  Kind = "digest_mismatch"
	KindUnauthorized    Kind = "unauthorized"
	KindUnavailable     Kind = "unavailable"
	KindThrottled       Kind = "throttled"
	KindError           Kind = "error"
)

// Conclusive reports whether k is evidence about the asset (as opposed to
// about the health of the Booru or storage).
func (k Kind) Conclusive() bool {
	switch k {
	case KindOK, KindPostAbsent, KindPostDeleted, KindMD5Mismatch, KindOriginalMissing, KindDigestMismatch:
		return true
	}
	return false
}

// StatusFor is the status a conclusive observation points to.
func StatusFor(k Kind) Status {
	switch k {
	case KindOK:
		return StatusActive
	case KindPostAbsent:
		return StatusUnknown
	case KindPostDeleted:
		return StatusDeletionPending
	case KindOriginalMissing:
		return StatusMissing
	case KindMD5Mismatch, KindDigestMismatch:
		return StatusChanged
	}
	return ""
}

// Target is one stored asset revision to check.
type Target struct {
	AssetID         string
	Revision        int
	Generation      int64
	Instance        string
	PostID          int64
	StoredSHA256    [32]byte
	BooruMD5        string
	Status          Status
	CandidateStatus Status
	CandidateCount  int
	HasIntent       bool
}

// Thresholds are the consecutive conclusive observations needed to adopt
// a status.
type Thresholds struct {
	Missing, Changed, DeletionPending, Unknown, Recover int
}

func (t Thresholds) of(s Status) int {
	switch s {
	case StatusMissing:
		return t.Missing
	case StatusChanged:
		return t.Changed
	case StatusDeletionPending:
		return t.DeletionPending
	case StatusUnknown:
		return t.Unknown
	case StatusActive:
		return t.Recover
	}
	return 1 << 30
}

// DefaultThresholds: three scans for missing/unknown, two for changed,
// deletion_pending and recovery.
func DefaultThresholds() Thresholds {
	return Thresholds{Missing: 3, Changed: 2, DeletionPending: 2, Unknown: 3, Recover: 2}
}

// Decision is the effect of one observation on a target.
type Decision struct {
	Status          Status
	CandidateStatus Status
	CandidateCount  int
	// Transition: Status differs from the target's status.
	Transition bool
	// ConfirmDeletion: the Booru confirmed a deletion the owner intended.
	ConfirmDeletion bool
}

// Decide applies one observation to a target (pure). Inconclusive kinds
// keep everything; a deleted target never changes automatically.
func Decide(t Target, k Kind, th Thresholds) Decision {
	d := Decision{Status: t.Status, CandidateStatus: t.CandidateStatus, CandidateCount: t.CandidateCount}
	if d.Status == "" {
		d.Status = StatusActive
	}
	if !k.Conclusive() || d.Status == StatusDeleted {
		return d
	}
	want := StatusFor(k)
	if want == d.Status {
		d.CandidateStatus, d.CandidateCount = "", 0
		d.ConfirmDeletion = want == StatusDeletionPending && t.HasIntent
		return d
	}
	if d.CandidateStatus == want {
		d.CandidateCount++
	} else {
		d.CandidateStatus, d.CandidateCount = want, 1
	}
	if d.CandidateCount >= th.of(want) {
		d.Status, d.CandidateStatus, d.CandidateCount, d.Transition = want, "", 0, true
		d.ConfirmDeletion = want == StatusDeletionPending && t.HasIntent
	}
	return d
}

// Booru is the read-only Booru port the watchdog needs (booru.Client
// satisfies it).
type Booru interface {
	Instance() booru.InstanceID
	Probe(ctx context.Context) error
	GetPosts(ctx context.Context, ids []int64) ([]booru.Post, error)
	OpenOriginal(ctx context.Context, p booru.Post) (io.ReadCloser, error)
}

// Item is one checked target with its observation and decision.
type Item struct {
	Target   Target
	Kind     Kind
	Detail   map[string]any
	Decision Decision
}

// Cursor is a resumable scan position (zero: start).
type Cursor struct {
	AssetID  string
	Revision int
}

// DeletionResult reports what a confirmed deletion invalidated.
type DeletionResult struct {
	AssetID          string         `json:"asset_id"`
	GenerationBefore int64          `json:"generation_before"`
	GenerationAfter  int64          `json:"generation_after"`
	Invalidated      map[string]int `json:"invalidated"`
}

// Intent is a recorded deletion intent.
type Intent struct {
	ID          string
	AssetID     string
	RequestedBy string
	Reason      string
	State       string
	CreatedAt   time.Time
}

// ScanSummary is one recorded scan.
type ScanSummary struct {
	ID          string     `json:"id"`
	State       string     `json:"state"`
	Checked     int        `json:"checked"`
	Transitions int        `json:"transitions"`
	ErrorCode   string     `json:"error_code,omitempty"`
	StartedAt   time.Time  `json:"started_at"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
}

// Overview is the lifecycle status view.
type Overview struct {
	ByStatus    map[Status]int `json:"by_status"`
	Quarantined int            `json:"quarantined"`
	OpenIntents int            `json:"open_intents"`
	RecentScans []ScanSummary  `json:"recent_scans"`
}

// ObservationView is one recorded observation.
type ObservationView struct {
	Kind       Kind      `json:"kind"`
	ScanID     string    `json:"scan_id"`
	ObservedAt time.Time `json:"observed_at"`
}

// EventView is one lifecycle transition.
type EventView struct {
	FromStatus string    `json:"from_status,omitempty"`
	ToStatus   string    `json:"to_status"`
	Actor      string    `json:"actor"`
	Reason     string    `json:"reason"`
	CreatedAt  time.Time `json:"created_at"`
}

// AssetView is one asset's lifecycle state.
type AssetView struct {
	AssetID         string            `json:"asset_id"`
	Lifecycle       string            `json:"lifecycle"`
	Generation      int64             `json:"generation"`
	Revision        int               `json:"revision"`
	Status          Status            `json:"status"`
	CandidateStatus Status            `json:"candidate_status,omitempty"`
	CandidateCount  int               `json:"candidate_count"`
	Quarantined     bool              `json:"quarantined"`
	LastVerifiedAt  *time.Time        `json:"last_verified_at,omitempty"`
	OpenIntent      *Intent           `json:"-"`
	Observations    []ObservationView `json:"observations"`
	Events          []EventView       `json:"events"`
}

// Store is the lifecycle persistence port.
type Store interface {
	StartScan(ctx context.Context) (string, error)
	FinishScan(ctx context.Context, id, state string, checked, transitions int, health map[string]string, errCode string) error
	Cursor(ctx context.Context, name string) (Cursor, error)
	// Targets lists stored current revisions of active assets after the
	// cursor, in (asset, revision) order.
	Targets(ctx context.Context, after Cursor, limit int) ([]Target, error)
	// ApplyBatch records the items' observations and, when apply is true,
	// their decisions (integrity rows, transition events) fenced by each
	// target's generation, and advances the named cursor to next; one
	// transaction. Returns the number of transitions applied.
	ApplyBatch(ctx context.Context, scanID string, items []Item, apply bool, cursor string, next *Cursor) (int, error)
	// ConfirmDeletion performs a confirmed deletion if the current
	// revision's integrity status is one of allowed (ErrConflict otherwise).
	ConfirmDeletion(ctx context.Context, assetID, actor, reason string, allowed []Status) (DeletionResult, error)
	RecordIntent(ctx context.Context, assetID, by, reason string) (Intent, Status, error)
	CancelIntent(ctx context.Context, assetID, by string) error
	Overview(ctx context.Context, recentScans int) (Overview, error)
	Asset(ctx context.Context, assetID string, limit int) (AssetView, error)
}

// Errors.
var (
	ErrNotFound        = errors.New("lifecycle: not found")
	ErrConflict        = errors.New("lifecycle: conflict")
	ErrInvalidArgument = errors.New("lifecycle: invalid argument")
	ErrDisabled        = errors.New("lifecycle: watchdog not configured")
)
