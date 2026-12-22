// Package messaging defines the broker-independent message contracts of the
// processing engine: the versioned dispatch envelope carried on
// imagegraph.jobs.<step> subjects, its strict decoder, and the outbox record
// and publish acknowledgement types shared by the outbox publisher and its
// adapters. It has no broker or database dependency.
//
// Messages are notifications, not sources of truth: they carry identities
// and the dispatch generation only. Workers load the authoritative plan,
// input reference and state from PostgreSQL and validate the generation.
// Envelopes never contain image bytes, vectors, URLs, file paths or
// credentials, and the decoder rejects any field it does not know.
//
// Delivery is at least once. The outbox publishes with a stable message ID
// (JetStream Nats-Msg-Id) so a republish inside the stream's duplicate
// window is dropped by the broker, but a duplicate can still be delivered
// (republish after the window, redelivery after AckWait); consumers must be
// idempotent and must not rely on broker deduplication.
package messaging

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// SchemaVersion is the dispatch envelope version produced by this code.
const SchemaVersion = 1

// MaxEnvelopeBytes bounds an encoded envelope. Real envelopes are well under
// 1 KiB; anything larger is malformed.
const MaxEnvelopeBytes = 4 << 10

// Subject namespaces (see the JetStream topology in the NATS adapter).
const (
	JobsSubjectPrefix   = "imagegraph.jobs."
	EventsSubjectPrefix = "imagegraph.events."
)

// Errors returned by the decoder and validators.
var (
	// ErrInvalidMessage: the message is malformed or inconsistent. It is
	// permanent: retrying the same bytes can never succeed.
	ErrInvalidMessage = errors.New("invalid message")
	// ErrUnsupportedVersion: the envelope declares a schema version this
	// code does not understand. Also permanent for this binary.
	ErrUnsupportedVersion = errors.New("unsupported message schema version")
)

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidUUID reports whether s is a canonical lowercase UUID.
func ValidUUID(s string) bool { return uuidRe.MatchString(s) }

// JobsSubject returns the dispatch subject of a step.
func JobsSubject(step string) string { return JobsSubjectPrefix + step }

// Dispatch is schema version 1 of the dispatch envelope.
type Dispatch struct {
	SchemaVersion      int    `json:"schema_version"`
	MessageID          string `json:"message_id"`
	JobID              string `json:"job_id"`
	StepID             string `json:"step_id"`
	AssetID            string `json:"asset_id"`
	AssetRevision      int    `json:"asset_revision"`
	DispatchGeneration int64  `json:"dispatch_generation"`
	Step               string `json:"step"`
	// ProfileID is the provider profile bound to the step; required for
	// the embedding step, empty for a step without a profile binding.
	ProfileID string `json:"profile_id"`
	TraceID   string `json:"trace_id"`
}

// dispatchFields lists every envelope key; all are required.
var dispatchFields = []string{
	"schema_version", "message_id", "job_id", "step_id", "asset_id", "asset_revision",
	"dispatch_generation", "step", "profile_id", "trace_id",
}

// NewDispatch builds the envelope of a dispatch. An empty traceID gets a
// fresh random one.
func NewDispatch(d jobs.Dispatch, traceID string) (Dispatch, error) {
	if traceID == "" {
		traceID = NewTraceID()
	}
	env := Dispatch{
		SchemaVersion: SchemaVersion, MessageID: d.MessageID, JobID: d.JobID, StepID: d.StepID,
		AssetID: d.AssetID, AssetRevision: d.AssetRevision, DispatchGeneration: d.DispatchGeneration,
		Step: d.StepName, ProfileID: d.ProfileID, TraceID: traceID,
	}
	if err := env.Validate(); err != nil {
		return Dispatch{}, err
	}
	return env, nil
}

// Subject returns the subject the envelope must be published on.
func (d Dispatch) Subject() string { return JobsSubject(d.Step) }

// Validate checks every field.
func (d Dispatch) Validate() error {
	var errs []string
	if d.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, d.SchemaVersion)
	}
	for name, v := range map[string]string{
		"message_id": d.MessageID, "job_id": d.JobID, "step_id": d.StepID,
		"asset_id": d.AssetID, "trace_id": d.TraceID,
	} {
		if !ValidUUID(v) {
			errs = append(errs, name+" must be a lowercase UUID")
		}
	}
	if d.AssetRevision < 1 || d.AssetRevision > math.MaxInt32 {
		errs = append(errs, "asset_revision must be a positive 32-bit integer")
	}
	if d.DispatchGeneration < 1 {
		errs = append(errs, "dispatch_generation must be positive")
	}
	if !jobs.ValidStepName(d.Step) {
		errs = append(errs, "step must be a valid step name")
	}
	switch {
	case d.ProfileID == "" && jobs.StepRequiresProfile(d.Step):
		errs = append(errs, "profile_id is required for the "+d.Step+" step")
	case d.ProfileID != "" && !jobs.ValidProfileID(d.ProfileID):
		errs = append(errs, "profile_id is not a valid profile id")
	}
	if len(errs) > 0 {
		slices.Sort(errs)
		return fmt.Errorf("%w: %s", ErrInvalidMessage, strings.Join(errs, "; "))
	}
	return nil
}

// Marshal validates and encodes the envelope.
func (d Dispatch) Marshal() ([]byte, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}
	if len(b) > MaxEnvelopeBytes {
		return nil, fmt.Errorf("%w: envelope exceeds %d bytes", ErrInvalidMessage, MaxEnvelopeBytes)
	}
	return b, nil
}

// DecodeDispatch strictly decodes an envelope received on subject. It
// rejects oversized input, anything but a single flat JSON object,
// duplicate, unknown, missing or null fields, nested values, invalid field
// values and a subject that does not match the envelope's step. Field names
// are matched exactly (case-sensitive): encoding/json alone would accept
// "JOB_ID" for "job_id".
func DecodeDispatch(subject string, data []byte) (Dispatch, error) {
	if len(data) == 0 || len(data) > MaxEnvelopeBytes {
		return Dispatch{}, fmt.Errorf("%w: envelope must be 1..%d bytes", ErrInvalidMessage, MaxEnvelopeBytes)
	}
	fields, err := flatObject(data)
	if err != nil {
		return Dispatch{}, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}
	// Check the version first so a future envelope with new fields is
	// reported as unsupported rather than malformed.
	num, ok := fields["schema_version"].(json.Number)
	if !ok {
		return Dispatch{}, fmt.Errorf("%w: schema_version must be an integer", ErrInvalidMessage)
	}
	version, err := num.Int64()
	if err != nil {
		return Dispatch{}, fmt.Errorf("%w: schema_version must be an integer", ErrInvalidMessage)
	}
	if version != SchemaVersion {
		return Dispatch{}, fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}
	var unknown, missing []string
	for k := range fields {
		if !slices.Contains(dispatchFields, k) {
			unknown = append(unknown, k)
		}
	}
	for _, k := range dispatchFields {
		if _, ok := fields[k]; !ok {
			missing = append(missing, k)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return Dispatch{}, fmt.Errorf("%w: unknown fields %q", ErrInvalidMessage, unknown)
	}
	if len(missing) > 0 {
		return Dispatch{}, fmt.Errorf("%w: missing fields %s", ErrInvalidMessage, strings.Join(missing, ", "))
	}
	// Every key is now exactly one of the struct's tags, so the
	// case-insensitive matching of encoding/json cannot alias fields.
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var d Dispatch
	if err := dec.Decode(&d); err != nil {
		return Dispatch{}, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}
	if err := d.Validate(); err != nil {
		return Dispatch{}, err
	}
	if subject != d.Subject() {
		return Dispatch{}, fmt.Errorf("%w: subject %q does not match step %q", ErrInvalidMessage, subject, d.Step)
	}
	return d, nil
}

// flatObject verifies that data is exactly one JSON object whose values are
// all non-null scalars with unique (case-sensitive) keys, and returns the
// scalar tokens by key (numbers as json.Number).
func flatObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, errors.New("envelope must be a JSON object")
	}
	fields := make(map[string]any)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, errors.New("malformed JSON")
		}
		key, ok := tok.(string)
		if !ok {
			return nil, errors.New("malformed JSON")
		}
		if _, dup := fields[key]; dup {
			return nil, fmt.Errorf("duplicate field %q", key)
		}
		val, err := dec.Token()
		if err != nil {
			return nil, errors.New("malformed JSON")
		}
		switch val.(type) {
		case json.Delim:
			return nil, fmt.Errorf("field %q must be a scalar", key)
		case nil:
			return nil, fmt.Errorf("field %q must not be null", key)
		}
		fields[key] = val
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, errors.New("malformed JSON")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON object")
	}
	return fields, nil
}

// NewTraceID returns a random (version 4) UUID.
func NewTraceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
