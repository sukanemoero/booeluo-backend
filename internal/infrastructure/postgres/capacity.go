package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

// retryReadyPredicate is shared by candidate selection and the fenced,
// account-locked dispatch transaction. Count actual open reservations and
// advisory dispatch credits of already redispatched waiters. Do not count a
// credit twice once its current attempt has a matching open paid reservation.
// Fresh, not-yet-deferred work may still race; the ledger is authoritative.
const retryReadyPredicate = `(s.state = 'retry_wait' AND s.due_at <= clock_timestamp()
    AND (s.capacity_wait_account IS NULL OR EXISTS (
        SELECT 1 FROM budget_accounts a
        WHERE a.id = s.capacity_wait_account AND a.max_concurrent_paid >
            (SELECT count(*) FROM budget_reservations b
             WHERE b.account_id = a.id AND b.status = 'open' AND NOT b.free)
          + (SELECT count(*) FROM job_steps q
             WHERE q.capacity_wait_account = a.id AND q.state IN ('queued', 'running', 'cancel_requested')
               AND NOT EXISTS (
                   SELECT 1 FROM provider_requests pr JOIN budget_reservations b ON b.id = pr.budget_reservation_ref
                   WHERE pr.step_id = q.id AND pr.fencing_token = q.fencing_token
                     AND b.account_id = a.id AND b.status = 'open' AND NOT b.free))
    )))`

// DeferCapacity ends a physical claim without charging the retry budget. It
// is valid only for a native, pre-reservation admission refusal, and rejects
// an attempt with recorded provider activity. No ledger reservation or money
// is changed. The caller may ACK the delivery only after this commits.
func (s *StepStore) DeferCapacity(ctx context.Context, l jobs.Lease, account string) (jobs.State, error) {
	if !budget.ValidAccountID(account) {
		return "", fmt.Errorf("%w: invalid capacity account", jobs.ErrInvalidArgument)
	}
	var result jobs.State
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := getJob(ctx, tx, l.JobID, true)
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
		if st.State == jobs.StateCancelRequested {
			result = jobs.StateCanceled
			return finishCanceled(ctx, tx, job, st)
		}
		active, err := inputActive(ctx, tx, job)
		if err != nil {
			return err
		}
		if !active {
			result = jobs.StateSuperseded
			return supersedeLocked(ctx, tx, job, st, "bound input revision is no longer active")
		}
		if st.State != jobs.StateRunning || st.RetryUsed() < 1 {
			return jobs.ErrInvalidTransition
		}
		var unsafe bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM provider_requests
            WHERE job_id=$1 AND step_id=$2 AND fencing_token=$3)`, job.ID, st.ID, st.FencingToken).Scan(&unsafe); err != nil {
			return err
		}
		if unsafe {
			return fmt.Errorf("%w: attempt already has provider activity", jobs.ErrInvalidTransition)
		}
		// A short floor prevents local-slot contention from hot-looping. The
		// actual wait is capacity-driven on subsequent coordinator scans.
		if _, err := tx.Exec(ctx, `UPDATE job_steps SET state='retry_wait',
            capacity_deferrals=capacity_deferrals+1, capacity_wait_account=$2,
            capacity_wait_since=CASE WHEN capacity_wait_account=$2 THEN coalesce(capacity_wait_since,clock_timestamp()) ELSE clock_timestamp() END,
            lease_owner=NULL, lease_expires_at=NULL, due_at=clock_timestamp()+interval '1 second',
            error_category=NULL,error_code=NULL,error_message=NULL,failure_class=NULL,updated_at=now()
            WHERE id=$1`, st.ID, account); err != nil {
			return err
		}
		if _, err := appendEvent(ctx, tx, job.ID, "step.capacity_deferred", map[string]any{
			"step_id": st.ID, "step": st.Name, "attempt": st.Attempt, "dispatch_generation": st.DispatchGeneration,
			"retry_budget_used": st.RetryUsed() - 1, "capacity_deferrals": st.CapacityDeferrals + 1,
			"reason": "waiting_for_provider_capacity",
		}); err != nil {
			return err
		}
		result = jobs.StateRetryWait
		_, err = refreshJobState(ctx, tx, job.ID, job.State)
		return err
	})
	if err != nil {
		return "", mapErr(err)
	}
	return result, nil
}
