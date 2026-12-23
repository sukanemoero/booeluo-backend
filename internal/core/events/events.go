// Package events defines non-job event streams for SSE (S1 contract).
//
// Job progress keeps using the per-job cursor of job_events. Events that
// are not owned by one job (asset/attribute/semantic updates, backend and
// provider status) go to a named stream with its own gapless cursor:
// stream_events(stream, seq), where seq is allocated under the
// event_streams row lock in the same transaction as the state change it
// describes, so a reader that resumes with "seq > cursor" never skips a
// committed event. Retention moves event_streams.retained_from_seq; a
// cursor below it gets an explicit reset (events expired), exactly like
// the per-job SSE stream.
//
// Events are notifications of committed state, never the source of truth,
// and carry identities only (no image bytes, prompts or secrets).
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Streams seeded by migration 0014.
const (
	StreamSystem = "system"
	StreamAssets = "assets"
)

// SubjectKind is what an event is about.
type SubjectKind string

// Subject kinds.
const (
	SubjectSystem   SubjectKind = "system"
	SubjectAsset    SubjectKind = "asset"
	SubjectJob      SubjectKind = "job"
	SubjectBackend  SubjectKind = "backend"
	SubjectProvider SubjectKind = "provider"
	SubjectSnapshot SubjectKind = "snapshot"
)

// Bounds.
const (
	MaxPayloadBytes = 8 << 10
	MaxListLimit    = 500
)

var (
	streamRe    = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,62}$`)
	eventTypeRe = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)
	subjectIDRe = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)
)

// Event is one committed stream event.
type Event struct {
	Stream      string
	Seq         int64
	Type        string
	SubjectKind SubjectKind
	SubjectID   string
	// JobID optionally correlates the event with a job.
	JobID     string
	Payload   json.RawMessage
	CreatedAt time.Time
}

// Validate checks an event to append (Seq and CreatedAt are assigned by
// the store).
func (e Event) Validate() error {
	bad := func(why string) error { return fmt.Errorf("%w: event: %s", jobs.ErrInvalidArgument, why) }
	if !streamRe.MatchString(e.Stream) {
		return bad("stream name is invalid")
	}
	if !eventTypeRe.MatchString(e.Type) {
		return bad("type is invalid")
	}
	switch e.SubjectKind {
	case SubjectSystem, SubjectAsset, SubjectJob, SubjectBackend, SubjectProvider, SubjectSnapshot:
	default:
		return bad("unknown subject kind")
	}
	if e.SubjectID != "" && !subjectIDRe.MatchString(e.SubjectID) {
		return bad("subject id is invalid")
	}
	if e.JobID != "" && !content.ValidUUID(e.JobID) {
		return bad("job id must be a lowercase UUID")
	}
	return content.ValidObject(e.Payload, MaxPayloadBytes, "event payload")
}

// Page is a bounded read after a cursor.
type Page struct {
	Events []Event
	// LatestSeq is the stream's last allocated sequence.
	LatestSeq int64
	// RetainedFrom is the first sequence still retained; a cursor below
	// RetainedFrom-1 means events were lost to retention (reset).
	RetainedFrom int64
}

// Reader reads committed events.
type Reader interface {
	ListAfter(ctx context.Context, stream string, after int64, limit int) (Page, error)
}
