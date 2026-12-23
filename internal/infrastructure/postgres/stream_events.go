package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/events"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// StreamEventStore persists non-job event streams (stream_events, migration
// 0014; internal/core/events): gapless per-stream cursors allocated under
// the event_streams row lock in the writing transaction, bounded reads
// after a cursor, and retention that advances retained_from_seq so a
// reader below it gets an explicit reset.
type StreamEventStore struct{ pool *pgxpool.Pool }

// NewStreamEventStore returns a StreamEventStore using pool.
func NewStreamEventStore(pool *pgxpool.Pool) *StreamEventStore { return &StreamEventStore{pool: pool} }

// AppendStreamEvent appends e in tx (the transaction of the state change it
// describes) and returns its sequence. The event_streams row stays locked
// until commit, so sequences become visible in order without gaps.
func AppendStreamEvent(ctx context.Context, tx pgx.Tx, e events.Event) (int64, error) {
	if err := e.Validate(); err != nil {
		return 0, err
	}
	payload := e.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	var seq int64
	err := tx.QueryRow(ctx, `UPDATE event_streams SET last_seq = last_seq + 1 WHERE stream = $1 RETURNING last_seq`,
		e.Stream).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("%w: event stream %q", jobs.ErrNotFound, e.Stream)
	}
	if err != nil {
		return 0, mapErr(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO stream_events (stream, seq, type, subject_kind, subject_id, job_id, payload)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, '')::uuid, $7)`,
		e.Stream, seq, e.Type, e.SubjectKind, e.SubjectID, e.JobID, []byte(payload)); err != nil {
		return 0, mapErr(fmt.Errorf("postgres: insert stream event: %w", err))
	}
	return seq, nil
}

// Append appends e in its own transaction.
func (s *StreamEventStore) Append(ctx context.Context, e events.Event) (int64, error) {
	var seq int64
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		seq, err = AppendStreamEvent(ctx, tx, e)
		return err
	})
	return seq, err
}

// ListAfter implements events.Reader: up to limit events with seq > after
// in order, with the stream's latest sequence and first retained sequence
// read in the same snapshot.
func (s *StreamEventStore) ListAfter(ctx context.Context, stream string, after int64, limit int) (events.Page, error) {
	if limit < 1 || limit > events.MaxListLimit {
		limit = events.MaxListLimit
	}
	var page events.Page
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT last_seq, retained_from_seq FROM event_streams WHERE stream = $1`, stream).
			Scan(&page.LatestSeq, &page.RetainedFrom)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: event stream %q", jobs.ErrNotFound, stream)
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT stream, seq, type, subject_kind, subject_id, coalesce(job_id::text, ''), payload, created_at
			FROM stream_events WHERE stream = $1 AND seq > $2 ORDER BY seq LIMIT $3`, stream, after, limit)
		if err != nil {
			return err
		}
		page.Events, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (events.Event, error) {
			var e events.Event
			var p []byte
			err := r.Scan(&e.Stream, &e.Seq, &e.Type, &e.SubjectKind, &e.SubjectID, &e.JobID, &p, &e.CreatedAt)
			e.Payload = p
			return e, err
		})
		return err
	})
	if err != nil {
		return events.Page{}, mapErr(err)
	}
	return page, nil
}

// Retain deletes up to limit events of stream created before cutoff
// (oldest first) and advances retained_from_seq past them, in one
// transaction under the stream lock. It returns the number of deleted
// events. A reader whose cursor falls below the retained range gets an
// events_expired reset and must resync from a snapshot.
func (s *StreamEventStore) Retain(ctx context.Context, stream string, cutoff time.Time, limit int) (int64, error) {
	if limit < 1 || limit > 10000 {
		return 0, fmt.Errorf("%w: retention limit must be 1..10000", jobs.ErrInvalidArgument)
	}
	var n int64
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT 1 FROM event_streams WHERE stream = $1 FOR UPDATE`, stream).Scan(new(int)); err != nil {
			return wrapNotFound(err, "event stream")
		}
		var maxSeq *int64
		if err := tx.QueryRow(ctx, `
			WITH doomed AS (
				SELECT seq FROM stream_events WHERE stream = $1 AND created_at < $2 ORDER BY seq LIMIT $3),
			del AS (
				DELETE FROM stream_events e USING doomed d WHERE e.stream = $1 AND e.seq = d.seq RETURNING e.seq)
			SELECT count(*), max(seq) FROM del`, stream, cutoff, limit).Scan(&n, &maxSeq); err != nil {
			return err
		}
		if maxSeq == nil {
			return nil
		}
		_, err := tx.Exec(ctx, `UPDATE event_streams SET retained_from_seq = greatest(retained_from_seq, $2 + 1) WHERE stream = $1`,
			stream, *maxSeq)
		return err
	})
	return n, mapErr(err)
}

// Streams lists the known stream names.
func (s *StreamEventStore) Streams(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT stream FROM event_streams ORDER BY stream`)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
