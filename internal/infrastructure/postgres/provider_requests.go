package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// ProviderRequestStore records external provider attempts
// (provider_requests, migration 0018). It implements budget.Recorder.
// Records are an audit of external calls, so they are written even for
// attempts whose lease is later lost; they never hold bodies, prompts,
// images or keys.
type ProviderRequestStore struct {
	pool *pgxpool.Pool
}

// NewProviderRequestStore returns a store using pool.
func NewProviderRequestStore(pool *pgxpool.Pool) *ProviderRequestStore {
	return &ProviderRequestStore{pool: pool}
}

func jsonOrEmpty(b json.RawMessage) []byte {
	if len(b) == 0 {
		return []byte("{}")
	}
	return b
}

func nullJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Begin inserts a dispatched record and returns its ID.
func (s *ProviderRequestStore) Begin(ctx context.Context, r budget.RequestRecord) (string, error) {
	if !r.Capability.Valid() {
		return "", fmt.Errorf("%w: provider request capability is invalid", jobs.ErrInvalidArgument)
	}
	var jobID, stepID, attempt, fencing any
	if r.JobID != "" {
		jobID, stepID, attempt, fencing = r.JobID, r.StepID, r.Attempt, r.FencingToken
	}
	var id string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO provider_requests
		    (capability, request_class, connection, dialect, profile_id, model, routing, logical_id, ledger_attempt,
		     budget_reservation_ref, estimated_usd, reserved_usd, free_model, input_digest, input_summary,
		     job_id, step_id, attempt, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::numeric, $12::numeric, $13, $14, $15, $16, $17, $18, $19)
		RETURNING id::text`,
		string(r.Capability), r.RequestClass, r.Connection, r.Dialect, nullStr(r.ProfileID), r.Model,
		jsonOrEmpty(r.Routing), r.LogicalID, r.LedgerAttempt, r.ReservationRef, r.EstimatedUSD, r.ReservedUSD, r.Free,
		r.InputDigest[:], jsonOrEmpty(r.InputSummary), jobID, stepID, attempt, fencing).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("postgres: insert provider request: %w", err)
	}
	return id, nil
}

// Finish records the outcome. Only dispatched or unknown records can be
// finished (reconciliation of unknown); final records are immutable.
func (s *ProviderRequestStore) Finish(ctx context.Context, id string, r budget.RequestResult) error {
	switch r.State {
	case budget.StateSucceeded, budget.StateFailed, budget.StateUnknown, budget.StateNotSent:
	default:
		return fmt.Errorf("%w: provider request state %q is not final", jobs.ErrInvalidArgument, r.State)
	}
	usage, err := json.Marshal(r.Usage)
	if err != nil {
		return err
	}
	var httpStatus, cost any
	if r.HTTPStatus != 0 {
		httpStatus = r.HTTPStatus
	}
	if r.CostStatus == budget.CostReported || r.CostStatus == budget.CostEstimated {
		cost = r.CostUSD
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE provider_requests SET
		    state = $2, http_status = $3, failure_class = $4, error_code = $5, provider_request_id = $6,
		    reported_model = $7, reported_upstream = $8, usage = $9, cost_usd = $10::numeric, cost_status = $11,
		    settlement = $12, result_summary = $13, duration_ms = $14, finished_at = now()
		WHERE id = $1 AND state IN ('dispatched', 'unknown')`,
		id, r.State, httpStatus, nullStr(string(r.FailureClass)), nullStr(r.ErrorCode), nullStr(r.ProviderRequestID),
		nullStr(r.ReportedModel), nullStr(r.ReportedUpstream), usage, cost, nullStr(r.CostStatus), nullStr(r.Settlement),
		nullJSON(r.ResultSummary), r.Duration.Milliseconds())
	if err != nil {
		return fmt.Errorf("postgres: finish provider request: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: provider request %s is missing or final", jobs.ErrConflict, id)
	}
	return nil
}

// ProviderRequestRow is a read model of one record (tests, status views).
type ProviderRequestRow struct {
	ID             string
	Capability     string
	State          string
	ReservationRef string
	FailureClass   string
	ErrorCode      string
	CostStatus     string
	CostUSD        string
	Settlement     string
}

// Get reads one record.
func (s *ProviderRequestStore) Get(ctx context.Context, id string) (ProviderRequestRow, error) {
	var r ProviderRequestRow
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, capability, state, budget_reservation_ref, coalesce(failure_class, ''), coalesce(error_code, ''),
		       coalesce(cost_status, ''), coalesce(cost_usd::text, ''), coalesce(settlement, '')
		FROM provider_requests WHERE id = $1`, id).
		Scan(&r.ID, &r.Capability, &r.State, &r.ReservationRef, &r.FailureClass, &r.ErrorCode, &r.CostStatus, &r.CostUSD, &r.Settlement)
	if err != nil {
		return r, wrapNotFound(err, "provider request")
	}
	return r, nil
}

var _ budget.Recorder = (*ProviderRequestStore)(nil)
