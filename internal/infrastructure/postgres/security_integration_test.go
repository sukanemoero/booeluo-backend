package postgres

import (
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/core/uploadsec"
)

func passedVerdict(j jobs.Job, data string) uploadsec.Verdict {
	b := []byte("preview-bytes")
	return uploadsec.Verdict{
		Subject: uploadsec.Subject{AssetID: j.AssetID, Revision: j.AssetRevision, Generation: j.AssetGeneration,
			SHA256: sha256.Sum256([]byte(data)), Size: int64(len(data))},
		State: uploadsec.StatePassed, Code: "passed", Format: "png", Width: 10, Height: 20, Frames: 1,
		Engine:           malware.Engine{Name: "ClamAV 1.5.5", SignatureVersion: 28203, SignatureTime: time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)},
		ValidatorVersion: "validator.v1", Isolation: "namespaces", PolicyVersion: uploadsec.PolicyVersion,
		PolicyFingerprint: sha256.Sum256([]byte("policy")),
		Preview:           &uploadsec.Preview{MediaType: "image/jpeg", Width: 5, Height: 10, SHA256: sha256.Sum256(b), Bytes: b},
	}
}

func TestIntegrationSecurityVerdicts(t *testing.T) {
	f := newStorageFixture(t)
	sec := NewSecurityStore(f.pool)
	ctx := testCtx(t)
	j, st, _ := f.upload(t, "sec-1", "sec-bytes")

	// Not leased yet: fenced.
	if _, err := sec.RecordVerdict(ctx, jobs.Lease{JobID: j.ID, StepID: st.ID, Owner: "x", Attempt: 1, FencingToken: 1},
		passedVerdict(j, "sec-bytes")); err == nil {
		t.Fatal("verdict recorded without a lease")
	}
	l := f.lease(t, st)

	// A blocked verdict first (scanner down), then a pass.
	blocked := passedVerdict(j, "sec-bytes")
	blocked.State, blocked.Code, blocked.Preview = uploadsec.StateBlockedScanUnavailable, "scanner_unavailable", nil
	blocked.Format, blocked.Width, blocked.Height, blocked.Frames, blocked.Engine, blocked.Isolation = "", 0, 0, 0, malware.Engine{}, ""
	bv, err := sec.RecordVerdict(ctx, l, blocked)
	if err != nil || bv.ID == "" {
		t.Fatalf("blocked: %v", err)
	}
	if _, err := sec.ReusablePass(ctx, blocked.Subject, blocked.PolicyFingerprint, "validator.v1", time.Time{}); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("blocked verdict reusable: %v", err)
	}
	pv, err := sec.RecordVerdict(ctx, l, passedVerdict(j, "sec-bytes"))
	if err != nil {
		t.Fatalf("passed: %v", err)
	}
	got, err := sec.ReusablePass(ctx, blocked.Subject, blocked.PolicyFingerprint, "validator.v1", time.Now().Add(-time.Hour))
	if err != nil || got.ID != pv.ID || got.Engine.SignatureVersion != 28203 || got.Isolation != "namespaces" || got.Width != 10 {
		t.Fatalf("reusable: %+v %v", got, err)
	}
	// Other validator, policy, digest or a too-old window: not reusable.
	for name, call := range map[string]func() error{
		"validator": func() error {
			_, err := sec.ReusablePass(ctx, blocked.Subject, blocked.PolicyFingerprint, "validator.v2", time.Time{})
			return err
		},
		"policy": func() error {
			_, err := sec.ReusablePass(ctx, blocked.Subject, sha256.Sum256([]byte("other")), "validator.v1", time.Time{})
			return err
		},
		"digest": func() error {
			s := blocked.Subject
			s.SHA256[0] ^= 1
			_, err := sec.ReusablePass(ctx, s, blocked.PolicyFingerprint, "validator.v1", time.Time{})
			return err
		},
		"window": func() error {
			_, err := sec.ReusablePass(ctx, blocked.Subject, blocked.PolicyFingerprint, "validator.v1", time.Now().Add(time.Hour))
			return err
		},
	} {
		if err := call(); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	latest, err := sec.Latest(ctx, j.AssetID, 1)
	if err != nil || latest.ID != pv.ID || latest.State != uploadsec.StatePassed {
		t.Fatalf("latest: %+v %v", latest, err)
	}
	p, err := sec.Preview(ctx, pv.ID)
	if err != nil || string(p.Bytes) != "preview-bytes" || p.MediaType != "image/jpeg" {
		t.Fatalf("preview: %v", err)
	}
	if _, err := sec.Preview(ctx, bv.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("blocked preview: %v", err)
	}
	// A quarantined asset's preview is not served (S5 integrity watchdog
	// adopted "changed").
	if _, err := f.pool.Exec(ctx, `INSERT INTO booru_instances (id, kind) VALUES ('qtest', 'moebooru') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status, quarantined)
		VALUES ($1, 1, 'qtest', 999999, 'changed', true)`, j.AssetID); err != nil {
		t.Fatal(err)
	}
	if _, err := sec.Preview(ctx, pv.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("preview of a quarantined asset: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `DELETE FROM asset_integrity WHERE asset_id = $1`, j.AssetID); err != nil {
		t.Fatal(err)
	}
	// Events.
	if n := f.count(t, `SELECT count(*) FROM job_events WHERE job_id = $1 AND type IN ('security.blocked', 'security.passed')`, j.ID); n != 2 {
		t.Fatalf("events = %d", n)
	}

	// Constraints: a passed verdict without engine binding, a preview on a
	// rejected verdict (store refuses; the DB refuses too), a subject that
	// is not the job's input, an update.
	bad := passedVerdict(j, "sec-bytes")
	bad.Engine = malware.Engine{}
	if _, err := sec.RecordVerdict(ctx, l, bad); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("unbound pass: %v", err)
	}
	rej := passedVerdict(j, "sec-bytes")
	rej.State, rej.Code = uploadsec.StateRejectedMalware, "malware_detected"
	if _, err := sec.RecordVerdict(ctx, l, rej); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("preview on rejection: %v", err)
	}
	rej.Preview, rej.Signature = nil, "Eicar-Test-Signature"
	rv, err := sec.RecordVerdict(ctx, l, rej)
	if err != nil {
		t.Fatalf("rejected: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO upload_security_previews (verdict_id, media_type, width, height, sha256, bytes)
		VALUES ($1, 'image/png', 1, 1, sha256('x'::bytea), 'x'::bytea)`, rv.ID); err == nil {
		t.Fatal("database accepted a preview of a rejected verdict")
	}
	other := passedVerdict(j, "sec-bytes")
	other.Revision = 2
	if _, err := sec.RecordVerdict(ctx, l, other); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("foreign subject: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE upload_security_verdicts SET state = 'passed' WHERE id = $1`, rv.ID); err == nil {
		t.Fatal("verdict updated")
	}
	sig := passedVerdict(j, "sec-bytes")
	sig.Signature = "x"
	if _, err := sec.RecordVerdict(ctx, l, sig); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("passed with signature: %v", err)
	}
}
