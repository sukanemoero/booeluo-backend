package postgres

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// insertOutboxRows inserts n unreferenced pending rows and returns their ids.
func (f *fixture) insertOutboxRows(t *testing.T, n int) []int64 {
	t.Helper()
	ids := make([]int64, 0, n)
	for range n {
		var id int64
		if err := f.pool.QueryRow(testCtx(t), `
			INSERT INTO outbox (message_id, subject, schema_version, payload)
			VALUES (gen_random_uuid(), 'imagegraph.jobs.embedding', 1, '{}') RETURNING id`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func (f *fixture) outboxRow(t *testing.T, id int64) (status string, attempts int, claimedBy *string, lastError *string) {
	t.Helper()
	if err := f.pool.QueryRow(testCtx(t), `SELECT status, attempts, claimed_by, last_error FROM outbox WHERE id = $1`, id).
		Scan(&status, &attempts, &claimedBy, &lastError); err != nil {
		t.Fatal(err)
	}
	return
}

// waitClaimExpired waits (in database time) until row id's claim expired.
func (f *fixture) waitClaimExpired(t *testing.T, id int64) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		var expired bool
		if err := f.pool.QueryRow(testCtx(t), `SELECT claim_expires_at <= clock_timestamp() FROM outbox WHERE id = $1`, id).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		if expired {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("claim did not expire")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestIntegrationOutboxClaimMarkPublished(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	store := NewOutboxStore(f.pool)
	_, s := f.createJob(t, "k1", 3)
	d := f.queue(t, s.ID)

	recs, err := store.Claim(ctx, "pub-a", 10, time.Minute)
	if err != nil || len(recs) != 1 {
		t.Fatalf("claim = %v, %v", recs, err)
	}
	r := recs[0]
	if r.MessageID != d.MessageID || r.JobID != d.JobID || r.StepID != d.StepID || r.Attempts != 0 || r.ClaimExpiresAt.IsZero() {
		t.Fatalf("record = %+v", r)
	}
	// The queued envelope is the real, strictly decodable dispatch message.
	if err := messaging.ValidateOutboxRecord(r); err != nil {
		t.Fatalf("queued envelope invalid: %v", err)
	}
	env, _ := messaging.DecodeDispatch(r.Subject, r.Payload)
	if env.DispatchGeneration != d.DispatchGeneration || env.AssetID != f.asset.ID || env.ProfileID != f.profile.ID {
		t.Fatalf("envelope = %+v", env)
	}

	// Claimed rows are not claimable by others while the claim is live.
	if again, err := store.Claim(ctx, "pub-b", 10, time.Minute); err != nil || len(again) != 0 {
		t.Fatalf("second claim = %v, %v", again, err)
	}
	wantErr(t, store.MarkPublished(ctx, "pub-b", r.ID), jobs.ErrFenced)
	if err := store.MarkPublished(ctx, "pub-a", r.ID); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE id = $1 AND status = 'published' AND published_at IS NOT NULL AND claimed_by IS NULL`, r.ID); n != 1 {
		t.Fatal("row not published")
	}
	// Published rows are never claimed or marked again.
	wantErr(t, store.MarkPublished(ctx, "pub-a", r.ID), jobs.ErrFenced)
	if again, _ := store.Claim(ctx, "pub-a", 10, time.Minute); len(again) != 0 {
		t.Fatal("published row claimed again")
	}
	wantErr(t, store.MarkPublished(ctx, "pub-a", 1<<40), jobs.ErrNotFound)

	for _, bad := range []error{
		func() error { _, err := store.Claim(ctx, "", 1, time.Minute); return err }(),
		func() error { _, err := store.Claim(ctx, "x", 0, time.Minute); return err }(),
		func() error { _, err := store.Claim(ctx, "x", 1, 0); return err }(),
		func() error { _, err := store.RecordFailure(ctx, "x", 1, -time.Second, 1, ""); return err }(),
	} {
		wantErr(t, bad, jobs.ErrInvalidArgument)
	}
}

func TestIntegrationOutboxExpiredClaimReclaimed(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	store := NewOutboxStore(f.pool)
	ids := f.insertOutboxRows(t, 1)

	recs, err := store.Claim(ctx, "crashed", 10, time.Second)
	if err != nil || len(recs) != 1 {
		t.Fatalf("claim = %v, %v", recs, err)
	}
	f.waitClaimExpired(t, ids[0])

	recs, err = store.Claim(ctx, "successor", 10, time.Minute)
	if err != nil || len(recs) != 1 || recs[0].ID != ids[0] {
		t.Fatalf("reclaim = %v, %v", recs, err)
	}
	// The former claimant is fenced from every mutation.
	wantErr(t, store.MarkPublished(ctx, "crashed", ids[0]), jobs.ErrFenced)
	_, err = store.RecordFailure(ctx, "crashed", ids[0], time.Second, 5, "x")
	wantErr(t, err, jobs.ErrFenced)
	wantErr(t, store.MarkDead(ctx, "crashed", ids[0], "x"), jobs.ErrFenced)
	if n, err := store.Release(ctx, "crashed", ids); err != nil || n != 0 {
		t.Fatalf("release by former claimant = %d, %v", n, err)
	}
	if err := store.MarkPublished(ctx, "successor", ids[0]); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationOutboxFailureBackoffAndDead(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	store := NewOutboxStore(f.pool)
	ids := f.insertOutboxRows(t, 1)
	id := ids[0]

	if _, err := store.Claim(ctx, "pub", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	reason := "nats: timeout " + strings.Repeat("é", 2000) + "\x00"
	out, err := store.RecordFailure(ctx, "pub", id, time.Hour, 2, reason)
	if err != nil || out.Dead || out.Attempts != 1 {
		t.Fatalf("first failure = %+v, %v", out, err)
	}
	// next_attempt_at = DB now + delay; the claim is cleared.
	var due time.Duration
	if err := f.pool.QueryRow(ctx, `SELECT extract(epoch FROM next_attempt_at - clock_timestamp()) * interval '1 second' FROM outbox WHERE id = $1`, id).Scan(&due); err != nil {
		t.Fatal(err)
	}
	if due < 59*time.Minute || due > time.Hour {
		t.Fatalf("next attempt in %s, want ~1h", due)
	}
	status, attempts, claimedBy, lastErr := f.outboxRow(t, id)
	if status != "pending" || attempts != 1 || claimedBy != nil || lastErr == nil || len([]rune(*lastErr)) > 1024 || strings.Contains(*lastErr, "\x00") {
		t.Fatalf("row = %s %d %v %v", status, attempts, claimedBy, lastErr)
	}
	// Not due: not claimable.
	if recs, _ := store.Claim(ctx, "pub", 1, time.Minute); len(recs) != 0 {
		t.Fatal("row claimed before it was due")
	}
	// Make it due (test shortcut instead of waiting an hour), fail again:
	// the attempt limit is reached and the row is dead.
	if _, err := f.pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = clock_timestamp() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if recs, err := store.Claim(ctx, "pub", 1, time.Minute); err != nil || len(recs) != 1 || recs[0].Attempts != 1 {
		t.Fatalf("claim due row = %v, %v", recs, err)
	}
	out, err = store.RecordFailure(ctx, "pub", id, time.Second, 2, "nats: no responders")
	if err != nil || !out.Dead || out.Attempts != 2 || !out.NextAttemptAt.IsZero() {
		t.Fatalf("second failure = %+v, %v", out, err)
	}
	status, attempts, claimedBy, _ = f.outboxRow(t, id)
	if status != "dead" || attempts != 2 || claimedBy != nil {
		t.Fatalf("row = %s %d %v", status, attempts, claimedBy)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = clock_timestamp() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if recs, _ := store.Claim(ctx, "pub", 1, time.Minute); len(recs) != 0 {
		t.Fatal("dead row claimed")
	}
}

func TestIntegrationOutboxMarkDeadAndRelease(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	store := NewOutboxStore(f.pool)
	ids := f.insertOutboxRows(t, 3)
	recs, err := store.Claim(ctx, "pub", 3, time.Minute)
	if err != nil || len(recs) != 3 || recs[0].ID != ids[0] || recs[2].ID != ids[2] {
		t.Fatalf("claim = %v, %v", recs, err)
	}
	if err := store.MarkDead(ctx, "pub", ids[0], "malformed"); err != nil {
		t.Fatal(err)
	}
	if n, err := store.Release(ctx, "pub", ids[1:]); err != nil || n != 2 {
		t.Fatalf("release = %d, %v", n, err)
	}
	status, attempts, _, _ := f.outboxRow(t, ids[0])
	if status != "dead" || attempts != 1 {
		t.Fatalf("dead row = %s %d", status, attempts)
	}
	// Released rows are immediately claimable and no attempt was counted.
	recs, err = store.Claim(ctx, "other", 10, time.Minute)
	if err != nil || len(recs) != 2 || recs[0].Attempts != 0 {
		t.Fatalf("claim released = %v, %v", recs, err)
	}
}

// Concurrent publishers never claim the same row.
func TestIntegrationOutboxConcurrentClaims(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	store := NewOutboxStore(f.pool)
	const rows, workers = 300, 8
	f.insertOutboxRows(t, rows)

	var mu sync.Mutex
	seen := make(map[int64]string)
	var dup []string
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		owner := fmt.Sprintf("pub-%d", w)
		wg.Go(func() {
			for {
				recs, err := store.Claim(ctx, owner, 7, time.Minute)
				if err != nil {
					errs <- err
					return
				}
				if len(recs) == 0 {
					return
				}
				mu.Lock()
				for _, r := range recs {
					if prev, ok := seen[r.ID]; ok {
						dup = append(dup, fmt.Sprintf("%d by %s and %s", r.ID, prev, owner))
					}
					seen[r.ID] = owner
				}
				mu.Unlock()
				for _, r := range recs {
					if err := store.MarkPublished(ctx, owner, r.ID); err != nil {
						errs <- err
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, jobs.ErrRetryable) {
			t.Fatal(err)
		}
	}
	if len(dup) > 0 {
		t.Fatalf("rows claimed twice: %v", dup)
	}
	if len(seen) != rows {
		t.Fatalf("claimed %d rows, want %d", len(seen), rows)
	}
	if n := f.count(t, `SELECT count(*) FROM outbox WHERE status = 'published'`); n != rows {
		t.Fatalf("published = %d", n)
	}
}
