// Package metadata is the domain contract of source metadata (P1 B4): a
// versioned, source-backed snapshot of a Booru post's original metadata,
// read through the authorized Booru API after verified permanent storage,
// and the per-asset-revision availability of that metadata.
//
// Invariants (enforced by the store and migration 0008):
//
//   - Snapshots belong to the Booru post identity (booru_posts): one post may
//     back several asset revisions and they share its snapshots. Access is
//     always decided by the asset (its owner or an admin), never by the post.
//   - A snapshot is deterministic: Digest is the SHA-256 of the canonical
//     encoding of its source fields (CanonicalFields; never the observation
//     time or provenance). Recording a snapshot whose digest equals the
//     post's current one creates no new version (idempotent; only the
//     observation time advances). A different digest creates version + 1,
//     unless the observation is superseded (Superseded, ordered by
//     upstream signals and database-time fetch starts): a stale
//     observation never replaces a newer current snapshot. Change detection
//     never relies on the Booru's change sequence alone (Moebooru does not
//     bump it for source-only edits); the change sequence and the upstream
//     update time are only ordering signals.
//   - Metadata versions are separate from image content revisions: tag,
//     rating, source or status changes never invalidate verified stored
//     content or results derived from it.
//   - A post whose reported MD5 differs from the asset revision's verified
//     stored MD5 is a content change, not a metadata update: no snapshot is
//     applied to that revision; it is recorded as a content conflict and the
//     verified storage stays untouched (content replacement is not handled
//     in P1 B4).
//   - A deleted, missing or unavailable post never implies that the stored
//     original was deleted; storage is never reset by metadata work.
//   - Metadata strings are untrusted data: bounded, stored and returned as
//     data, never interpreted; attribution URLs are never fetched.
package metadata

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Bounds of a snapshot (also enforced by CHECK constraints).
const (
	MaxTags        = 1000
	MaxTagBytes    = 200
	MaxSourceBytes = 1000
	MaxTypeBytes   = 32
	// MaxFileExtBytes bounds the file extension.
	MaxFileExtBytes = 16
	// MaxTagTypesBytes bounds the compact JSON encoding of the tag types
	// (EncodeTagTypes). The migration's CHECK on the stored jsonb text is
	// more generous (PostgreSQL renders jsonb with extra spaces), so this is
	// always the effective bound.
	MaxTagTypesBytes = 262144
)

// Snapshot is the source metadata of one post as reported by the Booru.
type Snapshot struct {
	Instance booru.InstanceID
	PostID   int64
	// Tags in the Booru's order; TagTypes only for the tags the Booru typed.
	Tags     []string
	TagTypes booru.TagTypes
	Source   string
	Rating   booru.Rating
	Status   booru.PostStatus
	Width    int
	Height   int
	FileSize int64
	FileExt  string
	// MD5 is the Booru-reported digest of the stored original.
	MD5 string
	// Upstream timestamps and change sequence as reported (zero if absent).
	UpstreamCreatedAt time.Time
	UpstreamUpdatedAt time.Time
	Change            int64

	// FetchedAt is when the attempt's Booru read started, in database
	// time: the attempt takes it from Target.ReadAt (captured in Target's
	// transaction, before the read), never from the worker's clock. It is
	// not a source field: it is excluded from CanonicalFields and the
	// digest. The store records it with each version it creates
	// (booru_post_metadata.fetch_started_at) and uses it only to order
	// observations (Superseded).
	FetchedAt time.Time
}

// Superseded reports whether observation obs, whose digest differs from
// the post's current snapshot cur (cur.FetchedAt: the fetch start of the
// read that created the current version), is stale and must not replace
// it:
//
//   - the monotone upstream signals (change sequence, upstream update
//     time; each compared only when reported on both sides) clearly say
//     obs is older: one of them is lower and the other is not higher;
//   - or no signal orders them (both equal or not reported) and the
//     current version's read started after obs's read started: the
//     current version reflects a later read of the post.
//
// Contradictory signals (one higher, one lower) are not superseded: the
// observation is recorded as a new version. Missing fetch times never
// supersede. Both fetch times are database time (Target.ReadAt), so the
// worker's clock plays no part; fetch starts are compared, not commit
// times, so a read that started later is never dropped because an
// earlier read committed after it. Times are compared at microsecond
// precision (PostgreSQL timestamptz), so a value that went through the
// database orders the same as the in-memory one.
func Superseded(obs, cur Snapshot) bool {
	lower, higher := false, false
	if obs.Change > 0 && cur.Change > 0 {
		lower = lower || obs.Change < cur.Change
		higher = higher || obs.Change > cur.Change
	}
	if ou, cu := micros(obs.UpstreamUpdatedAt), micros(cur.UpstreamUpdatedAt); !ou.IsZero() && !cu.IsZero() {
		lower = lower || ou.Before(cu)
		higher = higher || ou.After(cu)
	}
	switch {
	case lower && !higher:
		return true
	case lower || higher:
		return false
	}
	of, cf := micros(obs.FetchedAt), micros(cur.FetchedAt)
	return !of.IsZero() && !cf.IsZero() && cf.After(of)
}

// micros truncates t to microseconds (the timestamptz precision) and drops
// the monotonic clock reading.
func micros(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.Round(0).Truncate(time.Microsecond)
}

var (
	instanceIDRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	md5Re        = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// HasControl reports whether s contains a control character
// (unicode.IsControl).
func HasControl(s string) bool { return strings.IndexFunc(s, unicode.IsControl) >= 0 }

// ValidTag reports whether t is storable as a tag: 1..MaxTagBytes bytes of
// UTF-8 without control characters.
func ValidTag(t string) bool {
	return t != "" && len(t) <= MaxTagBytes && utf8.ValidString(t) && !HasControl(t)
}

// ValidTagType reports whether ty is storable as a tag type: 1..MaxTypeBytes
// bytes of UTF-8 without control characters.
func ValidTagType(ty string) bool {
	return ty != "" && len(ty) <= MaxTypeBytes && utf8.ValidString(ty) && !HasControl(ty)
}

// ValidFileExt reports whether ext is storable as a file extension: at most
// MaxFileExtBytes bytes of UTF-8 without control characters.
func ValidFileExt(ext string) bool {
	return len(ext) <= MaxFileExtBytes && utf8.ValidString(ext) && !HasControl(ext)
}

// Validate enforces the snapshot bounds (also CHECK constraints of
// migration 0008). A snapshot outside them is jobs.ErrInvalidArgument; it
// is never truncated: a truncated tag list would be recorded as the post's
// truth.
func (s Snapshot) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: metadata snapshot: "+format, append([]any{jobs.ErrInvalidArgument}, a...)...)
	}
	switch {
	case !instanceIDRe.MatchString(string(s.Instance)):
		return bad("booru instance id %q", s.Instance)
	case s.PostID < 1:
		return bad("post id must be positive")
	case len(s.Tags) > MaxTags:
		return bad("%d tags exceed %d", len(s.Tags), MaxTags)
	case len(s.TagTypes) > MaxTags:
		return bad("%d tag types exceed %d", len(s.TagTypes), MaxTags)
	case len(s.Source) > MaxSourceBytes || !utf8.ValidString(s.Source) || strings.ContainsRune(s.Source, 0):
		return bad("source must be at most %d bytes of UTF-8 without NUL", MaxSourceBytes)
	case s.Width < 0 || s.Height < 0 || s.FileSize < 0 || s.Change < 0:
		return bad("dimensions, file size and change must not be negative")
	case !ValidFileExt(s.FileExt):
		return bad("file extension must be at most %d bytes of UTF-8 without control characters", MaxFileExtBytes)
	case !md5Re.MatchString(s.MD5):
		return bad("md5 must be 32 lower-case hex digits")
	}
	switch s.Rating {
	case booru.RatingSafe, booru.RatingQuestionable, booru.RatingExplicit, "":
	default:
		return bad("rating %q", s.Rating)
	}
	switch s.Status {
	case booru.PostActive, booru.PostPending, booru.PostFlagged, booru.PostDeleted, "":
	default:
		return bad("post status %q", s.Status)
	}
	for _, t := range s.Tags {
		if !ValidTag(t) {
			return bad("every tag must be 1..%d bytes of UTF-8 without control characters", MaxTagBytes)
		}
	}
	for t, ty := range s.TagTypes {
		if !ValidTag(t) {
			return bad("every typed tag must be 1..%d bytes of UTF-8 without control characters", MaxTagBytes)
		}
		if !ValidTagType(ty) {
			return bad("every tag type must be 1..%d bytes of UTF-8 without control characters", MaxTypeBytes)
		}
	}
	_, err := EncodeTagTypes(s.TagTypes)
	return err
}

// EncodeTagTypes returns the compact JSON object of tt (no HTML escaping;
// nil is {}), or jobs.ErrInvalidArgument when it exceeds MaxTagTypesBytes.
func EncodeTagTypes(tt booru.TagTypes) (string, error) {
	if tt == nil {
		tt = booru.TagTypes{}
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]string(tt)); err != nil {
		return "", fmt.Errorf("%w: tag types: %v", jobs.ErrInvalidArgument, err)
	}
	out := strings.TrimSpace(b.String())
	if len(out) > MaxTagTypesBytes {
		return "", fmt.Errorf("%w: tag types exceed %d bytes", jobs.ErrInvalidArgument, MaxTagTypesBytes)
	}
	return out, nil
}

// canonical is the encoding hashed by Digest: field order fixed, tag types
// sorted by tag.
type canonical struct {
	Instance  string      `json:"instance"`
	PostID    int64       `json:"post_id"`
	Tags      []string    `json:"tags"`
	TagTypes  [][2]string `json:"tag_types"`
	Source    string      `json:"source"`
	Rating    string      `json:"rating"`
	Status    string      `json:"status"`
	Width     int         `json:"width"`
	Height    int         `json:"height"`
	FileSize  int64       `json:"file_size"`
	FileExt   string      `json:"file_ext"`
	MD5       string      `json:"md5"`
	CreatedAt int64       `json:"created_at"`
	UpdatedAt int64       `json:"updated_at"`
	Change    int64       `json:"change"`
}

// CanonicalFields returns the deterministic encoding of s's source fields.
func (s Snapshot) CanonicalFields() []byte {
	c := canonical{Instance: string(s.Instance), PostID: s.PostID, Tags: append([]string{}, s.Tags...),
		Source: s.Source, Rating: string(s.Rating), Status: string(s.Status), Width: s.Width, Height: s.Height,
		FileSize: s.FileSize, FileExt: s.FileExt, MD5: s.MD5, Change: s.Change}
	if !s.UpstreamCreatedAt.IsZero() {
		c.CreatedAt = s.UpstreamCreatedAt.Unix()
	}
	if !s.UpstreamUpdatedAt.IsZero() {
		c.UpdatedAt = s.UpstreamUpdatedAt.Unix()
	}
	c.TagTypes = make([][2]string, 0, len(s.TagTypes))
	for t, ty := range s.TagTypes {
		c.TagTypes = append(c.TagTypes, [2]string{t, ty})
	}
	sort.Slice(c.TagTypes, func(i, j int) bool { return c.TagTypes[i][0] < c.TagTypes[j][0] })
	b, _ := json.Marshal(c) // only strings, ints and slices: cannot fail
	return b
}

// Digest is the SHA-256 of CanonicalFields.
func (s Snapshot) Digest() [32]byte { return sha256.Sum256(s.CanonicalFields()) }

// State is the metadata availability of one asset revision.
type State string

// Metadata states (asset_metadata.state; Stale is derived on read).
const (
	// StateNotAcquired: no metadata attempt has succeeded yet.
	StateNotAcquired State = "not_acquired"
	// StateAvailable: a snapshot is current (it may have zero tags: an
	// acquired empty tag list is available, not missing).
	StateAvailable State = "available"
	// StateStale: available, but the last success is older than
	// api.metadata_stale_after (derived by readers, never stored).
	StateStale State = "stale"
	// StateFailed: the last refresh failed; an earlier snapshot (if any)
	// stays readable.
	StateFailed State = "failed"
	// StateContentConflict: the post's reported MD5 differs from the
	// verified stored content; no snapshot is applied to this revision.
	StateContentConflict State = "content_conflict"
)

// Record is the metadata view of one asset revision.
type Record struct {
	AssetID       string
	AssetRevision int
	State         State
	Instance      booru.InstanceID
	PostID        int64
	// Version and Snapshot are the latest applied snapshot (Version 0 and
	// a nil Snapshot when none was ever applied).
	Version  int
	Snapshot *Snapshot
	Digest   *[32]byte
	// ObservedAt is when the applied snapshot was last confirmed;
	// LastSuccessAt / LastAttemptAt / ErrorCode describe refreshes.
	ObservedAt    *time.Time
	LastSuccessAt *time.Time
	LastAttemptAt *time.Time
	ErrorCode     string
	// ConflictMD5 is the Booru-reported MD5 that conflicted (content
	// conflict only).
	ConflictMD5 string
}

// Applied is the outcome of recording a snapshot.
type Applied struct {
	Record Record
	// NewVersion is true when the snapshot created a version (its digest
	// differed from the post's current one).
	NewVersion bool
}

// Store is the fenced persistence port of the metadata worker. Every method
// verifies the attempt's lease (ownership, fencing token, dispatch
// generation, expiry) in its transaction; a stale attempt changes nothing.
type Store interface {
	// Target returns the stored post binding of the attempt's asset
	// revision (instance, post ID, verified stored MD5): the metadata step
	// runs only for a revision whose storage is stored. jobs.ErrInvalidArgument
	// / jobs.ErrInputInvalidated otherwise. Target.ReadAt is the database
	// time of the read (the attempt's Snapshot.FetchedAt).
	Target(ctx context.Context, l jobs.Lease) (Target, error)
	// Apply is the metadata Commit: it records the snapshot at the post
	// (new version only for a new digest), points the revision at it,
	// marks it available, appends metadata events and succeeds the step.
	Apply(ctx context.Context, l jobs.Lease, s Snapshot) (Applied, error)
	// Conflict records a content conflict (fenced checkpoint): the revision
	// becomes content_conflict with the reported MD5, an event is appended,
	// storage and earlier snapshots are untouched. The handler then fails
	// the step permanently (code metadata_content_conflict), so the
	// conflict is visible and actionable; storage stays stored.
	Conflict(ctx context.Context, l jobs.Lease, reportedMD5 string) (Record, error)
	// Failed records a failed refresh (safe code) without touching any
	// earlier snapshot or the storage; the runtime then fails the step.
	Failed(ctx context.Context, l jobs.Lease, code string) error
}

// Target is the stored binding a metadata attempt reads.
type Target struct {
	Instance  booru.InstanceID
	PostID    int64
	StoredMD5 string
	// ReadAt is the database time at which Target read the binding (in
	// its fenced transaction, before the attempt's Booru read): the
	// attempt's Snapshot.FetchedAt.
	ReadAt time.Time
}

// Reader is the read port of the API.
type Reader interface {
	// ForRevision returns the metadata record of an asset revision, with
	// State StateNotAcquired and Version 0 when no attempt succeeded yet,
	// or jobs.ErrNotFound when the revision has no stored binding.
	ForRevision(ctx context.Context, assetID string, revision int) (Record, error)
}

// Errors.
var (
	// ErrNotStored: the revision has no verified stored binding.
	ErrNotStored = errors.New("metadata: asset revision is not stored")
	// ErrRefreshTooSoon: a refresh was requested within the cooldown after
	// the revision's last metadata attempt or refresh request (the error
	// is a *RefreshTooSoonError carrying the remaining wait).
	ErrRefreshTooSoon = errors.New("metadata: refresh requested too soon")
)

// RefreshTooSoonError is ErrRefreshTooSoon with the remaining wait.
type RefreshTooSoonError struct {
	RetryAfter time.Duration
}

func (e *RefreshTooSoonError) Error() string {
	return fmt.Sprintf("%v: retry after %s", ErrRefreshTooSoon, e.RetryAfter)
}

// Unwrap returns ErrRefreshTooSoon.
func (e *RefreshTooSoonError) Unwrap() error { return ErrRefreshTooSoon }

// Job event types (payloads never carry secrets, paths or URLs).
const (
	EventAcquired  = "metadata.acquired"
	EventUnchanged = "metadata.unchanged"
	EventConflict  = "metadata.content_conflict"
	EventFailed    = "metadata.failed"
	EventRefresh   = "metadata.refresh_requested"
)
