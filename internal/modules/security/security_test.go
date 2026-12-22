package security_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image/color"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
	"github.com/sukanemoero/booeluo-backend/internal/modules/security"
)

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

var now = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

type fakeScanner struct {
	mu       sync.Mutex
	engine   malware.Engine
	engErr   error
	scanErr  error
	outcome  func(data []byte) malware.Result
	scanned  int
	maxBytes int64
	drift    bool
}

func newScanner() *fakeScanner {
	return &fakeScanner{engine: malware.Engine{Name: "ClamAV 1.5.5", SignatureVersion: 28203, SignatureTime: now.Add(-6 * time.Hour)},
		maxBytes: 32 << 20,
		outcome: func(d []byte) malware.Result {
			if bytes.Contains(d, it.EICAR()) {
				return malware.Result{Outcome: malware.OutcomeDetected, Signature: "Eicar-Test-Signature"}
			}
			return malware.Result{Outcome: malware.OutcomeClean}
		}}
}

func (f *fakeScanner) Engine(context.Context) (malware.Engine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.engine, f.engErr
}

func (f *fakeScanner) Scan(_ context.Context, d []byte) (malware.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scanned++
	if f.scanErr != nil {
		return malware.Result{}, f.scanErr
	}
	r := f.outcome(d)
	r.Engine, r.ScannedBytes = f.engine, int64(len(d))
	if f.drift {
		r.ScannedBytes--
	}
	return r, nil
}

func (f *fakeScanner) MaxBytes() int64 { return f.maxBytes }

type memStore struct {
	mu       sync.Mutex
	verdicts []security.Verdict
	fail     error
}

func (m *memStore) RecordVerdict(_ context.Context, _ jobs.Lease, v security.Verdict) (security.Verdict, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return security.Verdict{}, m.fail
	}
	v.ID = fmt.Sprintf("00000000-0000-4000-8000-%012d", len(m.verdicts)+1)
	v.DecidedAt = now
	m.verdicts = append(m.verdicts, v)
	return v, nil
}

func (m *memStore) ReusablePass(_ context.Context, s security.Subject, fp [32]byte, validator string, since time.Time) (security.Verdict, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(m.verdicts) - 1; i >= 0; i-- {
		v := m.verdicts[i]
		if v.State == security.StatePassed && v.AssetID == s.AssetID && v.Revision == s.Revision && v.SHA256 == s.SHA256 &&
			v.Size == s.Size && v.PolicyFingerprint == fp && v.ValidatorVersion == validator && !v.DecidedAt.Before(since) {
			return v, nil
		}
	}
	return security.Verdict{}, jobs.ErrNotFound
}

type badValidator struct{ err error }

func (b badValidator) Validate(context.Context, []byte, int) (imagebox.Response, error) {
	return imagebox.Response{}, b.err
}

func runner(t *testing.T) *imagebox.Runner {
	t.Helper()
	r, err := imagebox.NewRunner(imagebox.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func gate(t *testing.T, sc malware.Scanner, v security.Validator, st security.Store, mod func(*security.Policy)) *security.Gate {
	t.Helper()
	p := security.DefaultPolicy()
	if mod != nil {
		mod(&p)
	}
	g, err := security.New(sc, v, st, security.Options{Policy: p, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func subject(b []byte) security.Subject {
	return security.Subject{AssetID: "00000000-0000-4000-8000-0000000000aa", Revision: 1, Generation: 1,
		SHA256: sha256.Sum256(b), Size: int64(len(b))}
}

var lease = jobs.Lease{JobID: "j", StepID: "s", Owner: "o", Attempt: 1, FencingToken: 1}

func TestGateOutcomes(t *testing.T) {
	gray := color.NRGBA{R: 100, G: 120, B: 140, A: 255}
	png := it.PNG(it.Solid(640, 480, gray))
	jpg := it.JPEG(it.Solid(300, 200, gray))
	r := runner(t)
	cases := []struct {
		name  string
		data  []byte
		setup func(*fakeScanner)
		val   security.Validator
		state security.State
		code  string
	}{
		{"png passes", png, nil, nil, security.StatePassed, "passed"},
		{"jpeg passes", jpg, nil, nil, security.StatePassed, "passed"},
		{"eicar file is malware", it.EICAR(), nil, nil, security.StateRejectedMalware, "malware_detected"},
		{"text is not an image", []byte("hello, not an image"), nil, nil, security.StateRejectedUnsupportedType, "unknown_format"},
		{"not an image, scanner down", []byte("hello"), func(f *fakeScanner) { f.scanErr = malware.ErrUnavailable }, nil, security.StateRejectedUnsupportedType, "unknown_format"},
		{"eicar in a jpeg comment", it.WithJPEGSegment(jpg, 0xfe, it.EICAR()), nil, nil, security.StateRejectedMalware, "malware_detected"},
		{"eicar appended (fake scanner matches anywhere)", it.Cat(png, it.EICAR()), nil, nil, security.StateRejectedMalware, "malware_detected"},
		{"zip polyglot", it.Cat(jpg, it.ZipTail), nil, nil, security.StateRejectedInvalidImage, "trailing_data"},
		{"php in png text", it.InsertPNGChunk(png, it.Chunk("tEXt", []byte("c\x00<?php echo 1; ?>"))), nil, nil, security.StateRejectedSuspicious, "suspicious_metadata"},
		{"truncated", it.Truncate(png, len(png)-20), nil, nil, security.StateRejectedInvalidImage, "png_truncated"},
		{"oversize header", it.PNGWithHeader(20000, 20000), nil, nil, security.StateRejectedResourceLimit, "dimension_limit"},
		{"apng", it.APNG(png, 3), nil, nil, security.StateRejectedResourceLimit, "frame_limit"},
		{"bad pixel data", it.PNGWithHeader(64, 64), nil, nil, security.StateRejectedInvalidImage, "pixel_decode"},
		{"scanner down", png, func(f *fakeScanner) { f.engErr = fmt.Errorf("%w: refused", malware.ErrUnavailable) }, nil, security.StateBlockedScanUnavailable, "scanner_unavailable"},
		{"scan timeout", png, func(f *fakeScanner) { f.scanErr = fmt.Errorf("%w: timeout", malware.ErrUnavailable) }, nil, security.StateBlockedScanUnavailable, "scanner_unavailable"},
		{"garbled reply", png, func(f *fakeScanner) { f.scanErr = malware.ErrInconclusive }, nil, security.StateBlockedScanInconclusive, "scanner_inconclusive"},
		{"stream limit refused", png, func(f *fakeScanner) { f.scanErr = malware.ErrTooLarge }, nil, security.StateBlockedScanInconclusive, "scanner_stream_limit"},
		{"stale signatures", png, func(f *fakeScanner) { f.engine.SignatureTime = now.Add(-100 * time.Hour) }, nil, security.StateBlockedSignaturesStale, "signatures_stale"},
		{"unknown signatures", png, func(f *fakeScanner) { f.engine.SignatureVersion = 0 }, nil, security.StateBlockedScanInconclusive, "signatures_unknown"},
		{"partial scan", png, func(f *fakeScanner) { f.drift = true }, nil, security.StateBlockedScanInconclusive, "scan_incomplete"},
		{"scanner limit exceeded", png, func(f *fakeScanner) {
			f.outcome = func([]byte) malware.Result {
				return malware.Result{Outcome: malware.OutcomeLimitExceeded, Signature: "Heuristics.Limits.Exceeded.MaxScanSize"}
			}
		}, nil, security.StateRejectedResourceLimit, "scanner_limit"},
		{"heuristic", png, func(f *fakeScanner) {
			f.outcome = func([]byte) malware.Result {
				return malware.Result{Outcome: malware.OutcomeSuspicious, Signature: "Heuristics.Broken.Media"}
			}
		}, nil, security.StateRejectedSuspicious, "scanner_suspicious"},
		{"unknown outcome", png, func(f *fakeScanner) {
			f.outcome = func([]byte) malware.Result { return malware.Result{Outcome: "maybe"} }
		}, nil, security.StateBlockedScanInconclusive, "scan_outcome_unknown"},
		{"validator crashed", png, nil, badValidator{imagebox.ErrCrashed}, security.StateBlockedValidator, "validator_unavailable"},
		{"validator down", png, nil, badValidator{imagebox.ErrUnavailable}, security.StateBlockedValidator, "validator_unavailable"},
		{"decode limit", png, nil, badValidator{imagebox.ErrResourceLimit}, security.StateRejectedResourceLimit, "decode_limit"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sc := newScanner()
			if c.setup != nil {
				c.setup(sc)
			}
			var val security.Validator = r
			if c.val != nil {
				val = c.val
			}
			st := &memStore{}
			v, err := gate(t, sc, val, st, nil).Clear(context.Background(), lease, subject(c.data), c.data)
			if err != nil {
				t.Fatal(err)
			}
			if v.State != c.state || v.Code != c.code {
				t.Fatalf("got %s/%s, want %s/%s", v.State, v.Code, c.state, c.code)
			}
			if len(st.verdicts) != 1 || st.verdicts[0].State != v.State {
				t.Fatalf("verdict not recorded: %+v", st.verdicts)
			}
			if (v.State == security.StatePassed) != (v.Preview != nil) {
				t.Fatalf("preview present iff passed: %v", v.Preview != nil)
			}
			if v.State == security.StatePassed && (v.Engine.SignatureVersion == 0 || v.Isolation == "" || v.Format == "") {
				t.Fatalf("passed verdict without bindings: %+v", v)
			}
			if !v.State.Valid() || v.State != security.StatePassed && !v.State.Rejected() && !v.State.Blocked() {
				t.Fatalf("state %s neither passed, rejected nor blocked", v.State)
			}
		})
	}
}

func TestGateBindsBytesAndReuses(t *testing.T) {
	png := it.PNG(it.Gradient(600, 300))
	sc, st := newScanner(), &memStore{}
	g := gate(t, sc, runner(t), st, nil)
	sub := subject(png)
	// Bytes that differ from the subject digest are never decided.
	other := append([]byte{}, png...)
	other[len(other)-20] ^= 1
	if _, err := g.Clear(context.Background(), lease, sub, other); !errors.Is(err, security.ErrContentMismatch) {
		t.Fatalf("substituted bytes: %v", err)
	}
	if len(st.verdicts) != 0 || sc.scanned != 0 {
		t.Fatal("substituted bytes were scanned or recorded")
	}
	v1, err := g.Clear(context.Background(), lease, sub, png)
	if err != nil || v1.State != security.StatePassed {
		t.Fatalf("first: %v %+v", err, v1)
	}
	v2, err := g.Clear(context.Background(), lease, sub, png)
	if err != nil || v2.ID != v1.ID || sc.scanned != 1 {
		t.Fatalf("reuse: %v %s %s scans %d", err, v2.ID, v1.ID, sc.scanned)
	}
	// A changed policy does not reuse the old verdict.
	g2 := gate(t, sc, runner(t), st, func(p *security.Policy) { p.PreviewMaxSide = 256 })
	v3, err := g2.Clear(context.Background(), lease, sub, png)
	if err != nil || v3.ID == v1.ID || sc.scanned != 2 || v3.Preview.Width != 256 {
		t.Fatalf("policy change: %v %+v", err, v3)
	}
	// Reuse disabled: always rescanned.
	g3 := gate(t, sc, runner(t), st, func(p *security.Policy) { p.VerdictReuse = 0 })
	if _, err := g3.Clear(context.Background(), lease, sub, png); err != nil || sc.scanned != 3 {
		t.Fatalf("no reuse: %v %d", err, sc.scanned)
	}
	// A store failure decides nothing.
	st.fail = errors.New("db down")
	if _, err := g3.Clear(context.Background(), lease, sub, png); err == nil {
		t.Fatal("verdict without a store")
	}
}

func TestGateRefusesScannerBelowUploadLimit(t *testing.T) {
	sc := newScanner()
	sc.maxBytes = 1 << 20
	if _, err := security.New(sc, runner(t), &memStore{}, security.Options{Policy: security.DefaultPolicy()}); err == nil {
		t.Fatal("gate accepted a scanner that cannot scan the whole upload")
	}
	if _, err := security.New(sc, nil, &memStore{}, security.Options{Policy: security.DefaultPolicy()}); err == nil {
		t.Fatal("nil validator accepted")
	}
	p := security.DefaultPolicy()
	p.MaxSignatureAge = time.Minute
	if p.Validate() == nil {
		t.Fatal("policy with 1m signature age accepted")
	}
}

func TestStateClasses(t *testing.T) {
	for _, s := range security.States {
		if s == security.StatePassed {
			continue
		}
		c := s.Class()
		if s.Rejected() && c.Category() != jobs.CategoryPermanent || s.Blocked() && c.Category() != jobs.CategoryTransient {
			t.Fatalf("%s: class %s", s, c)
		}
		if s.Message() == "" || s.Message() == "unknown security state" {
			t.Fatalf("%s: no message", s)
		}
	}
	if security.StateRejectedMalware.Class() != jobs.ClassSecurityRejected {
		t.Fatal("malware class")
	}
	_ = imaging.DefaultLimits()
}
