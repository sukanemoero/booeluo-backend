// Package security is the upload security gate (docs/04 section 1,
// knowledge/11). It decides, for the exact bytes of one staged upload,
// whether they may enter the Booru:
//
//	structural walk (allowlist, limits, trailing data, polyglot markers)
//	-> signature freshness -> complete local malware scan (clamd INSTREAM)
//	-> bounded decode in an isolated child process (imagebox)
//	-> verdict bound to (asset, revision, generation, upload SHA-256, size,
//	   engine + signature version, validator version, policy fingerprint)
//	-> safe re-encoded preview (passed only)
//
// Every outcome is persisted as an immutable verdict (a fenced checkpoint of
// the calling ingestion attempt). Only StatePassed clears content. Scanner
// unavailable, timeout, cut connection, unparsable reply, signatures
// unknown/stale/reloaded mid-scan and an unavailable or crashing validator
// are blocked states (retryable, never clean); a detection, a structural
// problem or a resource limit is a rejection (permanent for these bytes).
//
// The gate holds no file paths: callers pass the in-memory bytes they will
// send, the gate re-hashes them and binds the verdict to that digest, so
// "check one file, send another" cannot happen inside one attempt. A
// passed verdict is reused by later attempts only for the same digest,
// size, policy fingerprint and validator version within the reuse window.
package security

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

// Contract types (internal/core/uploadsec), re-exported for callers of
// the gate.
type (
	State   = uploadsec.State
	Subject = uploadsec.Subject
	Preview = uploadsec.Preview
	Verdict = uploadsec.Verdict
	Store   = uploadsec.Store
)

// States (see uploadsec).
const (
	StatePassed                  = uploadsec.StatePassed
	StateRejectedUnsupportedType = uploadsec.StateRejectedUnsupportedType
	StateRejectedInvalidImage    = uploadsec.StateRejectedInvalidImage
	StateRejectedResourceLimit   = uploadsec.StateRejectedResourceLimit
	StateRejectedMalware         = uploadsec.StateRejectedMalware
	StateRejectedSuspicious      = uploadsec.StateRejectedSuspicious
	StateBlockedScanUnavailable  = uploadsec.StateBlockedScanUnavailable
	StateBlockedScanInconclusive = uploadsec.StateBlockedScanInconclusive
	StateBlockedSignaturesStale  = uploadsec.StateBlockedSignaturesStale
	StateBlockedValidator        = uploadsec.StateBlockedValidator
)

// States lists every state.
var States = uploadsec.States

// PolicyVersion is the version of the gate's decision rules.
const PolicyVersion = uploadsec.PolicyVersion

// Policy is the validated, versioned security policy.
type Policy struct {
	// Limits bound the content (format allowlist is PNG and JPEG).
	Limits imaging.Limits
	// MaxSignatureAge: signatures older than this block clearance.
	MaxSignatureAge time.Duration
	// VerdictReuse: a passed verdict for the same digest, policy and
	// validator may be reused for this long (0: never reused).
	VerdictReuse time.Duration
	// PreviewMaxSide is the safe preview's long side (0: no preview).
	PreviewMaxSide int
}

// DefaultPolicy returns the provisional policy.
func DefaultPolicy() Policy {
	return Policy{Limits: imaging.DefaultLimits(), MaxSignatureAge: 72 * time.Hour, VerdictReuse: 24 * time.Hour, PreviewMaxSide: 512}
}

// Validate checks the policy.
func (p Policy) Validate() error {
	if err := p.Limits.Validate(); err != nil {
		return err
	}
	switch {
	case p.MaxSignatureAge < time.Hour || p.MaxSignatureAge > 30*24*time.Hour:
		return errors.New("security: max signature age must be 1h..30d")
	case p.VerdictReuse < 0 || p.VerdictReuse > 7*24*time.Hour:
		return errors.New("security: verdict reuse must be 0..7d")
	case p.PreviewMaxSide < 0 || p.PreviewMaxSide > 2048:
		return errors.New("security: preview max side must be 0..2048")
	}
	return nil
}

// Fingerprint identifies the policy (version and every setting).
func (p Policy) Fingerprint() [32]byte {
	h := sha256.New()
	h.Write([]byte(PolicyVersion))
	for _, v := range []int64{p.Limits.MaxBytes, p.Limits.MaxPixels, int64(p.Limits.MaxDimension), int64(p.Limits.MaxFrames),
		p.Limits.MaxMetadataBytes, int64(p.Limits.MaxSegments), int64(p.MaxSignatureAge), int64(p.VerdictReuse), int64(p.PreviewMaxSide)} {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		h.Write(b[:])
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// Validator decodes in an isolated child (imagebox.Runner).
type Validator interface {
	Validate(ctx context.Context, data []byte, previewMaxSide int) (imagebox.Response, error)
}

// Options configures a Gate.
type Options struct {
	Policy Policy
	Now    func() time.Time
	Logger *slog.Logger
}

// Gate is the security gate.
type Gate struct {
	scanner   malware.Scanner
	validator Validator
	store     Store
	policy    Policy
	fp        [32]byte
	now       func() time.Time
	log       *slog.Logger
}

// New returns a Gate. The scanner must scan at least the policy's byte
// limit completely.
func New(scanner malware.Scanner, validator Validator, store Store, o Options) (*Gate, error) {
	if scanner == nil || validator == nil || store == nil {
		return nil, errors.New("security: scanner, validator and store are required")
	}
	if err := o.Policy.Validate(); err != nil {
		return nil, err
	}
	if scanner.MaxBytes() < o.Policy.Limits.MaxBytes {
		return nil, fmt.Errorf("security: scanner stream limit %d is below the upload limit %d (content would not be scanned completely)",
			scanner.MaxBytes(), o.Policy.Limits.MaxBytes)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Gate{scanner: scanner, validator: validator, store: store, policy: o.Policy, fp: o.Policy.Fingerprint(), now: o.Now, log: o.Logger}, nil
}

// Policy returns the gate's policy.
func (g *Gate) Policy() Policy { return g.policy }

// ErrContentMismatch: the bytes handed to the gate are not the subject's
// recorded content (uploadsec.ErrContentMismatch).
var ErrContentMismatch = uploadsec.ErrContentMismatch

// Clear decides about data (the subject's complete bytes) for the attempt
// l and records the verdict. The returned verdict's State says whether the
// bytes may proceed (StatePassed only). An error means nothing was
// decided (store or lease failure, or the bytes do not match the subject).
func (g *Gate) Clear(ctx context.Context, l jobs.Lease, sub Subject, data []byte) (Verdict, error) {
	if sha256.Sum256(data) != sub.SHA256 || int64(len(data)) != sub.Size {
		return Verdict{}, ErrContentMismatch
	}
	if g.policy.VerdictReuse > 0 {
		v, err := g.store.ReusablePass(ctx, sub, g.fp, imagebox.DecoderVersion, g.now().Add(-g.policy.VerdictReuse))
		switch {
		case err == nil && v.State == StatePassed && v.SHA256 == sub.SHA256 && v.Size == sub.Size:
			g.log.Info("security verdict reused", "verdict_id", v.ID, "decided_at", v.DecidedAt)
			return v, nil
		case err != nil && !errors.Is(err, jobs.ErrNotFound):
			return Verdict{}, err
		}
	}
	v := g.decide(ctx, sub, data)
	stored, err := g.store.RecordVerdict(ctx, l, v)
	if err != nil {
		return Verdict{}, err
	}
	g.log.Info("security verdict", "verdict_id", stored.ID, "state", stored.State, "code", stored.Code,
		"format", stored.Format, "engine", stored.Engine.Name, "signature_version", stored.Engine.SignatureVersion)
	return stored, nil
}

// decide runs the checks; it never returns a passed verdict unless every
// check completed and agreed.
func (g *Gate) decide(ctx context.Context, sub Subject, data []byte) Verdict {
	v := Verdict{Subject: sub, ValidatorVersion: imagebox.DecoderVersion, PolicyVersion: PolicyVersion, PolicyFingerprint: g.fp}
	set := func(s State, code string) Verdict {
		v.State, v.Code = s, code
		return v
	}
	// 1. Structure: allowlist, limits, trailing data, polyglot markers. A
	// structural rejection is final, but the bytes are still offered to the
	// scanner (best effort) so that malware is recorded as such for the
	// audit trail; an unavailable scanner never turns the rejection into a
	// blocked state.
	st, err := imaging.Inspect(data, g.policy.Limits)
	if err != nil {
		if s, code, sig, ok := g.bestEffortScan(ctx, data); ok {
			v.Signature = sig
			return set(s, code)
		}
		return set(problemState(err), problemCode(err))
	}
	v.Format, v.Width, v.Height, v.Frames = string(st.Format), st.Width, st.Height, st.Frames

	// 2. Signature freshness, then 3. a complete scan.
	eng, err := g.scanner.Engine(ctx)
	if err != nil {
		return set(scanErrState(err), scanErrCode(err))
	}
	v.Engine = eng
	if !eng.Known() {
		return set(StateBlockedScanInconclusive, "signatures_unknown")
	}
	if age := g.now().Sub(eng.SignatureTime); age > g.policy.MaxSignatureAge {
		return set(StateBlockedSignaturesStale, "signatures_stale")
	}
	res, err := g.scanner.Scan(ctx, data)
	if err != nil {
		return set(scanErrState(err), scanErrCode(err))
	}
	if res.Engine != eng || res.ScannedBytes != int64(len(data)) {
		return set(StateBlockedScanInconclusive, "scan_incomplete")
	}
	switch res.Outcome {
	case malware.OutcomeClean:
	case malware.OutcomeDetected:
		v.Signature = res.Signature
		return set(StateRejectedMalware, "malware_detected")
	case malware.OutcomeSuspicious:
		v.Signature = res.Signature
		return set(StateRejectedSuspicious, "scanner_suspicious")
	case malware.OutcomeLimitExceeded:
		v.Signature = res.Signature
		return set(StateRejectedResourceLimit, "scanner_limit")
	default:
		return set(StateBlockedScanInconclusive, "scan_outcome_unknown")
	}

	// 4. Bounded decode in the isolated child (+ safe preview).
	resp, err := g.validator.Validate(ctx, data, g.policy.PreviewMaxSide)
	switch {
	case errors.Is(err, imagebox.ErrResourceLimit):
		return set(StateRejectedResourceLimit, "decode_limit")
	case err != nil:
		return set(StateBlockedValidator, "validator_unavailable")
	}
	if resp.Isolation.Namespaces {
		v.Isolation = "namespaces"
	} else {
		v.Isolation = "rlimits"
	}
	if resp.Problem != nil {
		return set(problemState(resp.Problem), resp.Problem.Code)
	}
	if s := resp.Structure; s == nil || s.Format != st.Format || s.Width != st.Width || s.Height != st.Height {
		return set(StateBlockedScanInconclusive, "validator_disagrees")
	}
	if p := resp.Preview; p != nil {
		var sum [32]byte
		copy(sum[:], p.SHA256)
		v.Preview = &Preview{MediaType: p.MediaType, Width: p.Width, Height: p.Height, SHA256: sum, Bytes: p.Bytes}
	} else if g.policy.PreviewMaxSide > 0 {
		return set(StateBlockedValidator, "preview_missing")
	}
	return set(StatePassed, "passed")
}

// bestEffortScan scans structurally rejected bytes; ok reports a
// detection (malware or suspicious) to record instead of the structural
// reason.
func (g *Gate) bestEffortScan(ctx context.Context, data []byte) (State, string, string, bool) {
	if int64(len(data)) > g.scanner.MaxBytes() {
		return "", "", "", false
	}
	res, err := g.scanner.Scan(ctx, data)
	if err != nil {
		return "", "", "", false
	}
	switch res.Outcome {
	case malware.OutcomeDetected:
		return StateRejectedMalware, "malware_detected", res.Signature, true
	case malware.OutcomeSuspicious:
		return StateRejectedSuspicious, "scanner_suspicious", res.Signature, true
	}
	return "", "", "", false
}

func problemState(err error) State {
	p, ok := imaging.AsProblem(err)
	if !ok {
		return StateBlockedScanInconclusive
	}
	switch p.Kind {
	case imaging.KindUnsupported:
		return StateRejectedUnsupportedType
	case imaging.KindLimit:
		return StateRejectedResourceLimit
	case imaging.KindSuspicious:
		return StateRejectedSuspicious
	}
	return StateRejectedInvalidImage
}

func problemCode(err error) string {
	if p, ok := imaging.AsProblem(err); ok {
		return p.Code
	}
	return "structure_unknown"
}

// scanErrState maps scanner errors. A stream limit refusal is blocked, not
// rejected: the gate refuses to start unless the scanner's configured limit
// covers the upload limit, so a refusal means the scanner's actual limit
// differs from its configuration (an operator problem; the content may be
// rescanned after the fix) and the bytes were not scanned completely.
func scanErrState(err error) State {
	switch {
	case errors.Is(err, malware.ErrTooLarge), errors.Is(err, malware.ErrInconclusive):
		return StateBlockedScanInconclusive
	}
	return StateBlockedScanUnavailable
}

func scanErrCode(err error) string {
	switch {
	case errors.Is(err, malware.ErrTooLarge):
		return "scanner_stream_limit"
	case errors.Is(err, malware.ErrInconclusive):
		return "scanner_inconclusive"
	}
	return "scanner_unavailable"
}

// PolicyFromConfig maps the security section to the gate policy.
func PolicyFromConfig(s config.SecurityConfig, limits imaging.Limits) Policy {
	return Policy{Limits: limits, MaxSignatureAge: s.MaxSignatureAge, VerdictReuse: s.VerdictReuse, PreviewMaxSide: s.PreviewMaxSide}
}
