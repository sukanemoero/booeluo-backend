package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// RecordPhase appends a bounded checkpoint to the existing durable SSE log.
// Lock in the same order as claim/commit, and revalidate the lease before
// appending. A stale, canceled or expired attempt cannot report progress.
func (s *StepStore) RecordPhase(ctx context.Context, l jobs.Lease, p jobs.PhaseCheckpoint) error {
	if !p.Valid() {
		return fmt.Errorf("%w: invalid execution checkpoint", jobs.ErrInvalidArgument)
	}
	return mapErr(WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		j, err := lockJobOfStep(ctx, tx, l.StepID)
		if err != nil {
			return err
		}
		st, err := checkLease(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.Attempt != l.Attempt {
			return jobs.ErrFenced
		}
		if st.State != jobs.StateRunning || j.CancelRequestedAt != nil {
			return jobs.ErrCanceled
		}
		data := map[string]any{"step_id": st.ID, "step": st.Name,
			"attempt": st.Attempt, "dispatch_generation": st.DispatchGeneration, "phase": p.Phase}
		if p.Progress != nil {
			data["progress"] = p.Progress
		}
		if role := observedWorkerRole(st.LeaseOwner); role != "" {
			data["worker_role"] = role
		}
		_, err = appendEvent(ctx, tx, j.ID, jobs.StepPhaseEvent, data)
		return err
	}))
}

// Only known public role labels are exposed, never the raw lease owner.
func observedWorkerRole(owner string) string {
	for _, role := range []string{"worker-ingestion", "worker-metadata", "worker-attributes", "worker-vision", "worker-embedding", "worker-writeback"} {
		if owner == role || strings.HasPrefix(owner, role+"-") {
			return role
		}
	}
	return ""
}

var observedRoutingSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,3}$`)

func observedRouting(raw []byte) jobs.RequestedRouting {
	var r jobs.RequestedRouting
	if json.Unmarshal(raw, &r) != nil {
		return jobs.RequestedRouting{}
	}
	if len(r.Only) > 4 {
		r.Only = nil
	}
	for _, slug := range r.Only {
		if !observedRoutingSlug.MatchString(slug) {
			r.Only = nil
			break
		}
	}
	if r.DataCollection != "deny" {
		r.DataCollection = ""
	}
	return r
}

// ExecutionDetails reads the latest checkpoint and safe provider record for
// each current attempt in one DB statement. The API also compares the
// returned attempt/generation/token to its earlier step snapshot; a racing
// claim or retry cannot graft another attempt's diagnostics onto that view.
// Only selected metadata columns are read, never bodies, result summaries,
// input summaries, raw upstream text or credential-bearing settings.
func (s *JobStore) ExecutionDetails(ctx context.Context, jobID string) (map[string]jobs.StepExecution, error) {
	rows, err := s.pool.Query(ctx, `
        SELECT st.id::text, st.attempt, st.dispatch_generation, st.fencing_token,
               coalesce(e.payload, '{}'::jsonb), e.created_at, e.first_checkpoint_at, e.seq,
               coalesce(p.id::text, ''), coalesce(p.capability, ''), coalesce(p.request_class, ''),
               coalesce(p.connection, ''), coalesce(p.model, ''), coalesce(p.routing, '{}'::jsonb),
               coalesce(p.state, ''), p.http_status, p.duration_ms,
               coalesce(p.error_code, ''), coalesce(p.failure_class, ''),
               coalesce(p.cost_status, ''), coalesce(p.settlement, ''), p.created_at, p.finished_at,
               coalesce(p.request_count, 0)
        FROM job_steps st
        LEFT JOIN LATERAL (
            SELECT ev.payload, ev.created_at, ev.seq, min(ev.created_at) OVER () AS first_checkpoint_at
            FROM job_events ev
            WHERE ev.job_id = st.job_id AND ev.type = $2
              AND ev.payload->>'step_id' = st.id::text
              AND ev.payload->>'attempt' = st.attempt::text
              AND ev.payload->>'dispatch_generation' = st.dispatch_generation::text
            ORDER BY ev.seq DESC LIMIT 1
        ) e ON true
        LEFT JOIN LATERAL (
            SELECT pr.id, pr.capability, pr.request_class, pr.connection, pr.model, pr.routing,
                   pr.state, pr.http_status, pr.duration_ms, pr.error_code, pr.failure_class,
                   pr.cost_status, pr.settlement, pr.created_at, pr.finished_at,
                   count(*) OVER () AS request_count
            FROM provider_requests pr
            WHERE pr.job_id = st.job_id AND pr.step_id = st.id
              AND pr.attempt = st.attempt AND pr.fencing_token = st.fencing_token
            ORDER BY pr.created_at DESC, pr.id DESC LIMIT 1
        ) p ON true
        WHERE st.job_id = $1 AND st.attempt > 0`, jobID, jobs.StepPhaseEvent)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	out := map[string]jobs.StepExecution{}
	for rows.Next() {
		var id string
		var e jobs.StepExecution
		var p jobs.ProviderAttempt
		var checkpoint, routing []byte
		if err := rows.Scan(&id, &e.Attempt, &e.DispatchGeneration, &e.FencingToken,
			&checkpoint, &e.PhaseObservedAt, &e.FirstCheckpointAt, &e.PhaseEventSeq,
			&p.ID, &p.Capability, &p.RequestClass, &p.Connection, &p.Model, &routing,
			&p.State, &p.HTTPStatus, &p.DurationMS, &p.ErrorCode, &p.FailureClass,
			&p.CostStatus, &p.Settlement, &p.CreatedAt, &p.FinishedAt, &e.ProviderRequestCount); err != nil {
			return nil, mapErr(err)
		}
		var cp struct {
			jobs.PhaseCheckpoint
			WorkerRole string `json:"worker_role"`
		}
		if json.Unmarshal(checkpoint, &cp) != nil || !cp.PhaseCheckpoint.Valid() {
			e.Checkpoint = jobs.PhaseCheckpoint{}
			e.PhaseObservedAt, e.FirstCheckpointAt, e.PhaseEventSeq = nil, nil, nil
		} else {
			e.Checkpoint = cp.PhaseCheckpoint
			e.WorkerRole = observedWorkerRole(cp.WorkerRole)
		}
		if p.ID != "" {
			p.RequestedRouting = observedRouting(routing)
			e.Provider = &p
		}
		out[id] = e
	}
	if err := rows.Err(); err != nil {
		return nil, mapErr(err)
	}
	return out, nil
}
