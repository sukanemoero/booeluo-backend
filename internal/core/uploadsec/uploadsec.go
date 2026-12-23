// Package uploadsec holds the contract types of the upload security gate
// (internal/modules/security): security states, the decision subject, the
// immutable verdict and its store port (implemented by
// internal/infrastructure/postgres). Only StatePassed clears content for
// the Booru.
package uploadsec

import (
	"context"
	"errors"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
)

// State is a security state.
type State string

// PolicyVersion is the version of the gate decision rules.
const PolicyVersion = "upload-security-policy.v1"

// States. Codes and UI meaning follow knowledge/11 section 7.
const (
	StatePassed                  State = "passed"
	StateRejectedUnsupportedType State = "rejected_unsupported_type"
	StateRejectedInvalidImage    State = "rejected_invalid_image"
	StateRejectedResourceLimit   State = "rejected_resource_limit"
	StateRejectedMalware         State = "rejected_malware"
	StateRejectedSuspicious      State = "rejected_suspicious"
	StateBlockedScanUnavailable  State = "blocked_scan_unavailable"
	StateBlockedScanInconclusive State = "blocked_scan_inconclusive"
	StateBlockedSignaturesStale  State = "blocked_signatures_stale"
	StateBlockedValidator        State = "blocked_validator_unavailable"
)

// States lists every state.
var States = []State{StatePassed, StateRejectedUnsupportedType, StateRejectedInvalidImage, StateRejectedResourceLimit,
	StateRejectedMalware, StateRejectedSuspicious, StateBlockedScanUnavailable, StateBlockedScanInconclusive,
	StateBlockedSignaturesStale, StateBlockedValidator}

// Valid reports whether s is known.
func (s State) Valid() bool {
	for _, k := range States {
		if k == s {
			return true
		}
	}
	return false
}

// Rejected reports a final rejection of these bytes.
func (s State) Rejected() bool {
	switch s {
	case StateRejectedUnsupportedType, StateRejectedInvalidImage, StateRejectedResourceLimit, StateRejectedMalware, StateRejectedSuspicious:
		return true
	}
	return false
}

// Blocked reports a retryable "no decision" state.
func (s State) Blocked() bool {
	switch s {
	case StateBlockedScanUnavailable, StateBlockedScanInconclusive, StateBlockedSignaturesStale, StateBlockedValidator:
		return true
	}
	return false
}

// Class returns the failure class of a non-passed state.
func (s State) Class() jobs.FailureClass {
	switch s {
	case StateRejectedMalware, StateRejectedSuspicious:
		return jobs.ClassSecurityRejected
	case StateRejectedUnsupportedType, StateRejectedInvalidImage, StateRejectedResourceLimit:
		return jobs.ClassInvalidInput
	}
	return jobs.ClassTransient
}

// Message returns the fixed, safe public message of a state.
func (s State) Message() string {
	switch s {
	case StatePassed:
		return "security checks passed"
	case StateRejectedUnsupportedType:
		return "rejected: not a supported image"
	case StateRejectedInvalidImage:
		return "rejected: the image is damaged or structurally invalid"
	case StateRejectedResourceLimit:
		return "rejected: the image exceeds a size, resolution or decode limit"
	case StateRejectedMalware:
		return "security rejection: the malware scanner detected a threat"
	case StateRejectedSuspicious:
		return "security rejection: suspicious content"
	case StateBlockedScanUnavailable:
		return "waiting: the malware scanner is unavailable"
	case StateBlockedScanInconclusive:
		return "waiting: the malware scan was inconclusive"
	case StateBlockedSignaturesStale:
		return "waiting: the malware signatures are out of date"
	case StateBlockedValidator:
		return "waiting: the isolated image validator is unavailable"
	}
	return "unknown security state"
}

// Subject identifies the content under decision.
type Subject struct {
	AssetID    string
	Revision   int
	Generation int64
	SHA256     [32]byte
	Size       int64
}

// Preview is a safe re-encoded preview (passed verdicts only).
type Preview struct {
	MediaType string
	Width     int
	Height    int
	SHA256    [32]byte
	Bytes     []byte
}

// Verdict is one immutable gate decision.
type Verdict struct {
	ID string
	Subject
	State State
	// Code is a fixed machine code refining State (e.g. png_crc,
	// trailing_data, scanner_timeout).
	Code string
	// Signature is the scanner's signature name for detected/suspicious/
	// limit outcomes.
	Signature        string
	Format           string
	Width, Height    int
	Frames           int
	Engine           malware.Engine
	ValidatorVersion string
	// Isolation is "namespaces" or "rlimits" ("" when no decode ran).
	Isolation         string
	PolicyVersion     string
	PolicyFingerprint [32]byte
	DecidedAt         time.Time
	Preview           *Preview
}

// Store persists verdicts. RecordVerdict is a fenced checkpoint of the
// ingestion attempt l (lease verified in the same transaction; the bound
// asset revision must still be active).
type Store interface {
	RecordVerdict(ctx context.Context, l jobs.Lease, v Verdict) (Verdict, error)
	// ReusablePass returns the newest passed verdict of the subject's
	// asset revision with the same digest, size, policy fingerprint and
	// validator version decided at or after since (jobs.ErrNotFound when
	// none).
	ReusablePass(ctx context.Context, s Subject, policy [32]byte, validator string, since time.Time) (Verdict, error)
}

// ErrContentMismatch: the bytes handed to the gate are not the subject's
// recorded content (digest or size differ); nothing was decided.
var ErrContentMismatch = errors.New("uploadsec: content does not match the subject digest")

// Event types appended to the job's event stream with every recorded
// verdict.
const (
	EventPassed   = "security.passed"
	EventRejected = "security.rejected"
	EventBlocked  = "security.blocked"
)

// EventType returns the job event type of a verdict state.
func EventType(s State) string {
	switch {
	case s == StatePassed:
		return EventPassed
	case s.Rejected():
		return EventRejected
	}
	return EventBlocked
}

// Reader reads recorded verdicts (status views, previews).
type Reader interface {
	// Latest returns the newest verdict of an asset revision without
	// preview bytes (jobs.ErrNotFound when the gate never decided).
	Latest(ctx context.Context, assetID string, revision int) (Verdict, error)
	// Preview returns the active preview of a passed verdict
	// (jobs.ErrNotFound otherwise).
	Preview(ctx context.Context, verdictID string) (Preview, error)
}
