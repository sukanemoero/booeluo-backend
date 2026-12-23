package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Outbox claim bounds.
const (
	MaxOutboxClaimBatch = 500
	MaxOutboxClaimTTL   = time.Hour
	MaxOutboxRetryDelay = 24 * time.Hour
	maxOutboxError      = 1024
	maxOutboxOwnerLen   = 128
)

// DispatchMessage returns a StepStore.Queue message builder that encodes the
// versioned dispatch envelope (messaging.Dispatch) on imagegraph.jobs.<step>.
// The envelope carries traceID when it is non-empty, otherwise the job's
// persisted trace ID (jobs.Dispatch.TraceID); only if both are empty a fresh
// random trace ID is used.
func DispatchMessage(traceID string) func(jobs.Dispatch) (OutboxMessage, error) {
	return func(d jobs.Dispatch) (OutboxMessage, error) {
		t := traceID
		if t == "" {
			t = d.TraceID
		}
		env, err := messaging.NewDispatch(d, t)
		if err != nil {
			return OutboxMessage{}, err
		}
		b, err := env.Marshal()
		if err != nil {
			return OutboxMessage{}, err
		}
		return OutboxMessage{Subject: env.Subject(), SchemaVersion: env.SchemaVersion, Payload: b}, nil
	}
}

// OutboxStore implements the outbox publisher's durable primitives.
//
// Policy summary (all times are database time, clock_timestamp()):
//   - Claim takes up to limit rows with status pending whose
//     next_attempt_at is due and that are unclaimed or whose claim expired,
//     oldest due first, using FOR UPDATE SKIP LOCKED so concurrent
//     publishers never claim the same row. It sets claimed_by and
//     claim_expires_at = now + ttl.
//   - MarkPublished succeeds only for the current claimant of a pending row
//     (status published, published_at set, claim cleared). It must be
//     called only after the broker acknowledged the publish.
//   - RecordFailure (current claimant only) increments attempts and either
//     schedules the row at now + delay with the claim cleared, or marks it
//     dead once attempts reach maxAttempts.
//   - MarkDead (current claimant only) marks a poison row dead at once.
//   - Release clears the caller's claims on rows it did not attempt, for
//     example during shutdown, without counting an attempt.
//
// A claimant whose claim expired and was taken over gets jobs.ErrFenced from
// every mutating call and changes nothing.
type OutboxStore struct {
	pool *pgxpool.Pool
}

// NewOutboxStore returns an OutboxStore using pool.
func NewOutboxStore(pool *pgxpool.Pool) *OutboxStore { return &OutboxStore{pool: pool} }

func validateOutboxOwner(owner string) error {
	if owner == "" || len(owner) > maxOutboxOwnerLen || !utf8.ValidString(owner) || strings.ContainsAny(owner, "\x00\r\n") {
		return fmt.Errorf("%w: outbox claimant must be 1..%d characters", jobs.ErrInvalidArgument, maxOutboxOwnerLen)
	}
	return nil
}

// Claim claims up to limit due rows for owner for ttl, on every route.
// Rows are returned in id order. Publishers use ForRoute so a row is only
// ever published on the backend it was bound to.
func (s *OutboxStore) Claim(ctx context.Context, owner string, limit int, ttl time.Duration) ([]messaging.OutboxRecord, error) {
	return s.claim(ctx, owner, limit, ttl, nil)
}

// RouteOutbox is an OutboxStore restricted to the rows of one route: its
// Claim only takes rows bound to that backend and route revision (the
// per-backend publisher's store; rows of other routes are never claimed,
// so a failed backend's rows wait for that backend and nothing is
// re-targeted). The other operations address rows by ID and claimant.
type RouteOutbox struct {
	*OutboxStore
	route messaging.Route
}

// ForRoute returns the store of one route.
func (s *OutboxStore) ForRoute(r messaging.Route) (*RouteOutbox, error) {
	if err := r.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", jobs.ErrInvalidArgument, err)
	}
	return &RouteOutbox{OutboxStore: s, route: r}, nil
}

// Route returns the store's route.
func (s *RouteOutbox) Route() messaging.Route { return s.route }

// Claim claims due rows of the store's route only.
func (s *RouteOutbox) Claim(ctx context.Context, owner string, limit int, ttl time.Duration) ([]messaging.OutboxRecord, error) {
	return s.claim(ctx, owner, limit, ttl, &s.route)
}

func (s *OutboxStore) claim(ctx context.Context, owner string, limit int, ttl time.Duration, route *messaging.Route) ([]messaging.OutboxRecord, error) {
	if err := validateOutboxOwner(owner); err != nil {
		return nil, err
	}
	if limit < 1 || limit > MaxOutboxClaimBatch {
		return nil, fmt.Errorf("%w: claim limit must be 1..%d", jobs.ErrInvalidArgument, MaxOutboxClaimBatch)
	}
	if ttl <= 0 || ttl > MaxOutboxClaimTTL {
		return nil, fmt.Errorf("%w: claim ttl must be within (0, %s]", jobs.ErrInvalidArgument, MaxOutboxClaimTTL)
	}
	var backend *string
	var revision int
	if route != nil {
		backend, revision = &route.Backend, route.Revision
	}
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
			SELECT id FROM outbox
			WHERE status = 'pending' AND next_attempt_at <= clock_timestamp()
			  AND (claimed_by IS NULL OR claim_expires_at <= clock_timestamp())
			  AND ($4::text IS NULL OR (backend = $4 AND route_revision = $5))
			ORDER BY next_attempt_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED)
		UPDATE outbox o
		SET claimed_by = $2, claim_expires_at = clock_timestamp() + $3::interval
		FROM due WHERE o.id = due.id
		RETURNING o.id, o.message_id::text, o.subject, o.schema_version, o.payload::text,
		          coalesce(o.job_id::text, ''), coalesce(o.step_id::text, ''), o.attempts, o.claim_expires_at,
		          o.backend, o.route_revision`,
		limit, owner, ttl, backend, revision)
	if err != nil {
		return nil, mapErr(err)
	}
	recs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (messaging.OutboxRecord, error) {
		var r messaging.OutboxRecord
		var payload string
		err := row.Scan(&r.ID, &r.MessageID, &r.Subject, &r.SchemaVersion, &payload, &r.JobID, &r.StepID, &r.Attempts, &r.ClaimExpiresAt,
			&r.Route.Backend, &r.Route.Revision)
		r.Payload = []byte(payload)
		return r, err
	})
	if err != nil {
		return nil, mapErr(err)
	}
	slices.SortFunc(recs, func(a, b messaging.OutboxRecord) int { return cmp.Compare(a.ID, b.ID) })
	return recs, nil
}

// MarkPublished records a broker-acknowledged publish. Only the current
// claimant of a pending row can mark it.
func (s *OutboxStore) MarkPublished(ctx context.Context, owner string, id int64) error {
	if err := validateOutboxOwner(owner); err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox SET status = 'published', published_at = clock_timestamp(),
		       claimed_by = NULL, claim_expires_at = NULL
		WHERE id = $1 AND status = 'pending' AND claimed_by = $2`, id, owner)
	if err != nil {
		return mapErr(err)
	}
	if tag.RowsAffected() == 0 {
		return s.claimLost(ctx, id)
	}
	return nil
}

// RecordFailure records a failed publish attempt by the current claimant.
// The row becomes due again at clock_timestamp() + delay, or dead when the
// incremented attempt count reaches maxAttempts. reason is stored truncated
// as last_error; it must not contain secrets.
func (s *OutboxStore) RecordFailure(ctx context.Context, owner string, id int64, delay time.Duration, maxAttempts int, reason string) (messaging.FailureOutcome, error) {
	if err := validateOutboxOwner(owner); err != nil {
		return messaging.FailureOutcome{}, err
	}
	if delay < 0 || delay > MaxOutboxRetryDelay {
		return messaging.FailureOutcome{}, fmt.Errorf("%w: retry delay must be within 0..%s", jobs.ErrInvalidArgument, MaxOutboxRetryDelay)
	}
	if maxAttempts < 1 {
		return messaging.FailureOutcome{}, fmt.Errorf("%w: max attempts must be positive", jobs.ErrInvalidArgument)
	}
	var out messaging.FailureOutcome
	var status string
	err := s.pool.QueryRow(ctx, `
		UPDATE outbox SET attempts = attempts + 1,
		       status = CASE WHEN attempts + 1 >= $3 THEN 'dead' ELSE 'pending' END,
		       next_attempt_at = CASE WHEN attempts + 1 >= $3 THEN next_attempt_at
		                              ELSE clock_timestamp() + $4::interval END,
		       claimed_by = NULL, claim_expires_at = NULL, last_error = $5
		WHERE id = $1 AND status = 'pending' AND claimed_by = $2
		RETURNING attempts, status, next_attempt_at`,
		id, owner, maxAttempts, delay, truncateError(reason)).Scan(&out.Attempts, &status, &out.NextAttemptAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return messaging.FailureOutcome{}, s.claimLost(ctx, id)
	}
	if err != nil {
		return messaging.FailureOutcome{}, mapErr(err)
	}
	if status == "dead" {
		out.Dead, out.NextAttemptAt = true, time.Time{}
	}
	return out, nil
}

// MarkDead marks a claimed row dead immediately (a permanent failure such as
// a malformed envelope). It counts as an attempt.
func (s *OutboxStore) MarkDead(ctx context.Context, owner string, id int64, reason string) error {
	if err := validateOutboxOwner(owner); err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox SET status = 'dead', attempts = attempts + 1, last_error = $3,
		       claimed_by = NULL, claim_expires_at = NULL
		WHERE id = $1 AND status = 'pending' AND claimed_by = $2`, id, owner, truncateError(reason))
	if err != nil {
		return mapErr(err)
	}
	if tag.RowsAffected() == 0 {
		return s.claimLost(ctx, id)
	}
	return nil
}

// Release clears owner's claims on the given pending rows without counting
// an attempt, so they are immediately claimable again. Rows no longer
// claimed by owner are ignored. It returns the number of released rows.
func (s *OutboxStore) Release(ctx context.Context, owner string, ids []int64) (int, error) {
	if err := validateOutboxOwner(owner); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox SET claimed_by = NULL, claim_expires_at = NULL
		WHERE id = ANY ($1) AND status = 'pending' AND claimed_by = $2`, ids, owner)
	if err != nil {
		return 0, mapErr(err)
	}
	return int(tag.RowsAffected()), nil
}

// claimLost diagnoses a conditional update that matched no row.
func (s *OutboxStore) claimLost(ctx context.Context, id int64) error {
	var status string
	err := s.pool.QueryRow(ctx, `SELECT status FROM outbox WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: outbox row %d", jobs.ErrNotFound, id)
	}
	if err != nil {
		return mapErr(err)
	}
	return fmt.Errorf("%w: outbox row %d is %s and no longer claimed by this publisher", jobs.ErrFenced, id, status)
}

// truncateError bounds an error text to the last_error column limit and
// keeps it valid UTF-8 without NUL bytes.
func truncateError(s string) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "?")
	if len(s) <= maxOutboxError {
		return s
	}
	cut := maxOutboxError
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
