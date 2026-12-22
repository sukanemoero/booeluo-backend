package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/metadata"
)

// AnalysisRefreshScope is the idempotency scope of the p2-semantic-v3
// region/comparison refresh jobs created by CreateAnalysisRefresh.
const AnalysisRefreshScope = "POST/v1/assets/analysis/refresh"

// EventAnalysisRefresh is appended to an accepted analysis refresh job.
const EventAnalysisRefresh = "analysis.refresh_requested"

// CreateAnalysisRefresh accepts a p2-semantic-v3-refresh job (region and
// comparison branches) for the current revision of a stored staged_upload
// asset, owned by principal (any owner for an admin). The job runs as
// principal: compare_select only plans pairs with assets principal can see.
//
// Idempotency follows CreateMetadataRefresh ((principal, scope, key) is
// unique; a replay returns the existing job with created=false). At most
// one non-terminal refresh job exists per revision: while one exists it is
// returned with created=false.
//
// The job's provider steps are bound to the profile ids of b (the zero
// value means jobs.DefaultSemanticBindings). The bindings only apply to a
// newly created job: a replay under the same key is compared with the
// existing job's own persisted plan document (jobs.BoundPlan), so it is
// still the same request after the configured bindings changed, and the
// existing job is returned with the bindings it was accepted with.
//
// Errors: jobs.ErrInvalidArgument (b leaves region or comparison unbound),
// jobs.ErrNotFound (unknown or invisible asset), jobs.ErrConflict
// (key reused), jobs.ErrInvalidArgument with jobs.ErrPlanSourceMismatch
// (not a staged_upload asset), jobs.ErrInputInvalidated (inactive),
// jobs.ErrInvalidTransition with metadata.ErrNotStored (not stored),
// jobs.ErrQuarantined.
func (s *JobStore) CreateAnalysisRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	return s.createAnalysisRefresh(ctx, principal, admin, assetID, key, traceID, b, jobs.P2SemanticV3RefreshPlanVersion, AnalysisRefreshScope)
}

// CreateRepresentationRefresh uses the same authorization and idempotency
// checks as region refresh, but a separate scope and immutable plan.
func (s *JobStore) CreateRepresentationRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	return s.createAnalysisRefresh(ctx, principal, admin, assetID, key, traceID, b, jobs.P2RepresentationRefreshPlanVersion, "POST/v1/assets/representations/refresh")
}

// CreateFineGrainedRefresh keeps its own idempotency scope.
func (s *JobStore) CreateFineGrainedRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	return s.createAnalysisRefresh(ctx, principal, admin, assetID, key, traceID, b, jobs.P2FineGrainedRefreshPlanVersion, "POST/v1/assets/fine-grained/refresh")
}

// CreateContentRatingRefresh runs vision and rebuilds snapshot-bound
// representations without a new upload. The caller supplies the current
// content-rating-enabled vision binding; the persisted plan pins it.
func (s *JobStore) CreateContentRatingRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	return s.createAnalysisRefresh(ctx, principal, admin, assetID, key, traceID, b, jobs.P2ContentRatingRefreshPlanVersion, "POST/v1/assets/content-rating/refresh")
}

// CreateIndependentContentRatingRefresh runs only the dedicated classifier
// and rebuilds its dependent snapshot representations.
func (s *JobStore) CreateIndependentContentRatingRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings) (jobs.Job, bool, error) {
	return s.createAnalysisRefresh(ctx, principal, admin, assetID, key, traceID, b, jobs.P2IndependentRatingRefreshVersion, "POST/v1/assets/independent-content-rating/refresh")
}

func (s *JobStore) createAnalysisRefresh(ctx context.Context, principal string, admin bool, assetID, key, traceID string, b jobs.SemanticBindings, version, scope string) (jobs.Job, bool, error) {
	var job jobs.Job
	var created bool
	plan, err := jobs.PlanWithBindings(version, b.OrDefault())
	if err != nil {
		return jobs.Job{}, false, err
	}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var gen int64
		var revision int
		var assetLC, revLC string
		var source jobs.SourceType
		var quarantined bool
		err := tx.QueryRow(ctx, `
			SELECT a.generation, a.current_revision, a.lifecycle, r.lifecycle, a.source_type,
			       EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
			FROM assets a JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = a.current_revision
			WHERE a.id = $1 AND ($2::boolean OR a.owner_principal = $3)
			FOR SHARE OF a, r`, assetID, admin, principal).Scan(&gen, &revision, &assetLC, &revLC, &source, &quarantined)
		if err != nil {
			return mapErr(wrapNotFound(err, "asset"))
		}
		sub := jobs.Submission{Principal: principal, Scope: scope,
			IdempotencyKey: key, AssetID: assetID, AssetRevision: revision, TraceID: traceID}
		nj, err := plan.NewJob(sub)
		if err != nil {
			return err
		}
		nj.AnyStagedOwner = admin
		existing, found, err := findRefreshByKey(ctx, tx, sub)
		if err != nil || found {
			job = existing
			return err
		}
		if source != jobs.SourceStagedUpload {
			return fmt.Errorf("%w: %w: only a stored staged_upload revision can be analysed", jobs.ErrInvalidArgument,
				jobs.ErrPlanSourceMismatch)
		}
		if assetLC != string(jobs.AssetActive) || revLC != string(jobs.RevisionActive) {
			return fmt.Errorf("%w: asset revision is not active", jobs.ErrInputInvalidated)
		}
		if quarantined {
			return fmt.Errorf("%w: asset %s", jobs.ErrQuarantined, assetID)
		}
		state, err := lockStorageRow(ctx, tx, assetID, revision)
		if err != nil {
			return err
		}
		if state != "stored" {
			return fmt.Errorf("%w: %w", jobs.ErrInvalidTransition, metadata.ErrNotStored)
		}
		var active string
		err = tx.QueryRow(ctx, `
			SELECT j.id::text FROM jobs j
			WHERE j.asset_id = $1 AND j.asset_revision = $2 AND j.plan_version = $3
			  AND j.state NOT IN ('succeeded', 'failed', 'canceled', 'superseded')
			ORDER BY j.created_at, j.id LIMIT 1`, assetID, revision, version).Scan(&active)
		switch {
		case err == nil:
			job, err = getJob(ctx, tx, active, false)
			return err
		case !errors.Is(err, pgx.ErrNoRows):
			return mapErr(err)
		}
		// The storage row is locked above, serializing admission of these
		// refresh plans. A content-rating refresh changes the snapshot;
		// do not start it while an upload analysis or another refresh is
		// still producing evidence/vectors, or vice versa for refreshes.
		conflictingPlans := []string{jobs.P2ContentRatingRefreshPlanVersion, jobs.P2IndependentRatingRefreshVersion}
		if version == jobs.P2ContentRatingRefreshPlanVersion || version == jobs.P2IndependentRatingRefreshVersion {
			conflictingPlans = append(conflictingPlans, jobs.P2SemanticPlanVersion, jobs.P2SemanticV2PlanVersion,
				jobs.P2SemanticV3PlanVersion, jobs.P2RepresentationPlanVersion, jobs.P2FineGrainedPlanVersion, jobs.P2IndependentRatingPlanVersion,
				jobs.P2SemanticV3RefreshPlanVersion, jobs.P2RepresentationRefreshPlanVersion, jobs.P2FineGrainedRefreshPlanVersion)
		}
		var busy bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs
			WHERE asset_id = $1 AND asset_revision = $2 AND (plan_version = ANY($3::text[]) OR EXISTS (SELECT 1 FROM reprocess_requests rp WHERE rp.job_id = jobs.id))
			AND state NOT IN ('succeeded', 'failed', 'canceled', 'superseded'))`, assetID, revision, conflictingPlans).Scan(&busy); err != nil {
			return mapErr(err)
		}
		if busy {
			return jobs.ErrContentRatingRefreshBusy
		}
		job, created, err = insertJob(ctx, tx, nj, gen)
		if err != nil || !created {
			return err
		}
		if _, err := appendEvent(ctx, tx, job.ID, EventAnalysisRefresh, map[string]any{
			"actor": principal, "admin": admin, "asset_id": assetID, "asset_revision": revision, "plan_version": nj.PlanVersion,
		}); err != nil {
			return err
		}
		job, err = getJob(ctx, tx, job.ID, false)
		return err
	})
	if err != nil {
		return jobs.Job{}, false, mapErr(err)
	}
	return job, created, nil
}

// findRefreshByKey returns the job created under the submission's
// (principal, scope, idempotency key), like findJobByKey, but compares the
// request under the existing job's OWN plan (its persisted document and
// profile bindings, jobs.BoundPlan) instead of the currently configured
// one: the same key for the same asset revision is a replay whatever
// bindings are configured now; anything else is jobs.ErrConflict.
func findRefreshByKey(ctx context.Context, tx pgx.Tx, sub jobs.Submission) (jobs.Job, bool, error) {
	j, err := scanJob(tx.QueryRow(ctx, jobSelect+" WHERE principal = $1 AND scope = $2 AND idempotency_key = $3",
		sub.Principal, sub.Scope, sub.IdempotencyKey))
	if errors.Is(err, jobs.ErrNotFound) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, err
	}
	conflict := fmt.Errorf("%w: idempotency key was used for a different request", jobs.ErrConflict)
	own, err := jobs.BoundPlan(j)
	if err != nil {
		return jobs.Job{}, true, conflict
	}
	same, err := own.NewJob(sub)
	if err != nil || same.RequestHash != j.RequestHash {
		return jobs.Job{}, true, conflict
	}
	return j, true, nil
}
