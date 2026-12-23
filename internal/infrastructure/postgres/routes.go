package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// ErrRouteMismatch reports that a route revision is already registered
// with a different meaning (fingerprint): the configuration changed a
// backend's route without bumping its route_revision, or two processes
// disagree about it. Using the route would silently re-target work.
var ErrRouteMismatch = errors.New("route revision registered with a different meaning")

// RouteStore registers and verifies route revisions
// (messaging_route_revisions, migration 0014).
type RouteStore struct{ pool *pgxpool.Pool }

// NewRouteStore returns a RouteStore using pool.
func NewRouteStore(pool *pgxpool.Pool) *RouteStore { return &RouteStore{pool: pool} }

// legacyCompatible reports whether spec has the meaning of the seeded
// legacy route default/1 (no fingerprint): the default backend with the
// IMAGEGRAPH_JOBS stream and imagegraph.jobs.<step> subjects.
func legacyCompatible(spec messaging.RouteSpec) bool {
	l := messaging.LegacyDefaultSpec()
	return spec.Route == l.Route && spec.Stream == l.Stream && spec.SubjectPrefix == l.SubjectPrefix && spec.Account == ""
}

// Ensure registers every spec of plan that is not registered yet and
// verifies the ones that are: a registered revision with a different
// fingerprint returns ErrRouteMismatch and nothing is registered. The
// seeded legacy route default/1 is accepted for a legacy-compatible spec.
// Safe to call concurrently from every role (insert-if-absent).
func (s *RouteStore) Ensure(ctx context.Context, plan messaging.RoutePlan) error {
	return WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		for _, spec := range plan.Specs() {
			if err := ensureRoute(ctx, tx, spec, true); err != nil {
				return err
			}
		}
		return nil
	})
}

// Verify checks that every spec of plan is registered with the same
// meaning, without registering anything (a worker validates the route it
// consumes; jobs.ErrNotFound for an unregistered revision).
func (s *RouteStore) Verify(ctx context.Context, plan messaging.RoutePlan, backends ...string) error {
	return WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		for _, spec := range plan.Specs() {
			if len(backends) > 0 && !contains(backends, spec.Backend) {
				continue
			}
			if err := ensureRoute(ctx, tx, spec, false); err != nil {
				return err
			}
		}
		return nil
	})
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func ensureRoute(ctx context.Context, tx pgx.Tx, spec messaging.RouteSpec, register bool) error {
	fp := spec.Fingerprint()
	var got []byte
	err := tx.QueryRow(ctx, `SELECT fingerprint FROM messaging_route_revisions WHERE backend = $1 AND revision = $2`,
		spec.Backend, spec.Revision).Scan(&got)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if !register {
			return fmt.Errorf("%w: route %s/%d is not registered (start the coordinator or outbox with this configuration)",
				jobs.ErrNotFound, spec.Backend, spec.Revision)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO messaging_route_revisions (backend, revision, fingerprint, description)
			VALUES ($1, $2, $3, $4) ON CONFLICT (backend, revision) DO NOTHING`,
			spec.Backend, spec.Revision, fp[:], describe(spec))
		if err != nil {
			return mapErr(err)
		}
		// Re-read: a concurrent registration may have won.
		return ensureRoute(ctx, tx, spec, false)
	case err != nil:
		return mapErr(err)
	case got == nil:
		if legacyCompatible(spec) {
			return nil
		}
		return fmt.Errorf("%w: %s/%d is the legacy route; a different stream, subject or account needs a new revision",
			ErrRouteMismatch, spec.Backend, spec.Revision)
	case !bytes.Equal(got, fp[:]):
		return fmt.Errorf("%w: %s/%d (bump nats_backends.%s.route_revision for a changed route)",
			ErrRouteMismatch, spec.Backend, spec.Revision, spec.Backend)
	}
	return nil
}

func describe(spec messaging.RouteSpec) string {
	d := fmt.Sprintf("backend %s: stream %s, subjects %s<step>, steps %v", spec.Backend, spec.Stream, spec.SubjectPrefix, spec.Steps)
	if spec.Account != "" {
		d += ", account " + spec.Account
	}
	if len(d) > 256 {
		d = d[:253] + "..."
	}
	return d
}

// BackendOutbox summarizes the outbox of one route.
type BackendOutbox struct {
	Route         messaging.Route
	Pending       int
	Dead          int
	OldestPending *time.Time
}

// OutboxByRoute returns pending/dead counts and the oldest pending row per
// route (monitoring: a failed backend's rows age without blocking others).
func (s *OutboxStore) OutboxByRoute(ctx context.Context) ([]BackendOutbox, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT backend, route_revision,
		       count(*) FILTER (WHERE status = 'pending'), count(*) FILTER (WHERE status = 'dead'),
		       min(created_at) FILTER (WHERE status = 'pending')
		FROM outbox GROUP BY backend, route_revision ORDER BY backend, route_revision`)
	if err != nil {
		return nil, mapErr(err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (BackendOutbox, error) {
		var b BackendOutbox
		err := r.Scan(&b.Route.Backend, &b.Route.Revision, &b.Pending, &b.Dead, &b.OldestPending)
		return b, err
	})
}
