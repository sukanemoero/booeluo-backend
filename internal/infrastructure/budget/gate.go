package budget

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// settleTimeout bounds a settlement, which runs even when the caller's
// context is already canceled.
const settleTimeout = 30 * time.Second

// Gate admits live provider attempts through the ledger. One Gate per
// process; paid attempts are serialized in-process (the ledger enforces
// the global limit across processes).
type Gate struct {
	ledger Ledger
	phase  Phase
	paid   chan struct{}
	log    *slog.Logger
}

// NewGate returns a Gate for phase.
func NewGate(l Ledger, phase Phase, log *slog.Logger) (*Gate, error) {
	if l == nil {
		return nil, errors.New("budget: ledger is required")
	}
	if phase != PhaseSmoke && phase != PhaseCampaign {
		return nil, errors.New("budget: unknown phase")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Gate{ledger: l, phase: phase, paid: make(chan struct{}, 1), log: log}, nil
}

// WithPaidSlots sets how many paid attempts this process runs at once
// (default 1). The ledger still enforces the account's limit across
// processes; this only keeps one process from racing itself into
// refusals. Call before the gate is used.
func (g *Gate) WithPaidSlots(n int) *Gate {
	if n < 1 {
		n = 1
	}
	g.paid = make(chan struct{}, n)
	return g
}

// Ledger returns the gate's ledger (status views).
func (g *Gate) Ledger() Ledger { return g.ledger }

// Ticket is an admitted attempt; Settle must be called exactly once.
type Ticket struct {
	Reservation Reservation
	Free        bool
	g           *Gate
	once        sync.Once
}

// Admit reserves an attempt. Paid attempts wait for the in-process paid
// slot (bounded by ctx) before reserving.
func (g *Gate) Admit(ctx context.Context, r ReserveRequest) (*Ticket, error) {
	return g.admit(ctx, r, false)
}

func (g *Gate) admit(ctx context.Context, r ReserveRequest, tryLocal bool) (*Ticket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.Phase = g.phase
	free := r.Free || IsFree(r.Model)
	r.Free = free
	if !free {
		if tryLocal {
			select {
			case g.paid <- struct{}{}:
			default:
				return nil, &RefusedError{Reason: "local paid capacity is busy", Concurrency: true}
			}
		} else {
			select {
			case g.paid <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	// The reservation itself is never interrupted by the caller's
	// cancellation: a killed ledger process could leave an appended
	// reservation whose ID this process never learns.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	res, err := g.ledger.Reserve(rctx, r)
	if err != nil {
		if !free {
			<-g.paid
		}
		return nil, err
	}
	return &Ticket{Reservation: res, Free: free, g: g}, nil
}

// Settle settles the ticket's reservation (once) and releases the paid
// slot. A failed settlement leaves the reservation open in the ledger,
// which blocks further paid calls until reconciled: the safe direction.
func (t *Ticket) Settle(ctx context.Context, s SettleRequest) error {
	err := errors.New("budget: ticket already settled")
	t.once.Do(func() {
		defer func() {
			if !t.Free {
				<-t.g.paid
			}
		}()
		s.ReservationID = t.Reservation.ID
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		defer cancel()
		err = t.g.ledger.Settle(sctx, s)
		if err != nil {
			t.g.log.Error("budget settlement failed; reservation stays open in the ledger",
				"reservation_id", t.Reservation.ID, "status", s.Status, "error", err)
		}
	})
	return err
}

// ---- Guarded execution --------------------------------------------------

// RequestRecord is the safe metadata of one provider attempt (no bodies,
// images, prompts or keys). It is written before dispatch.
type RequestRecord struct {
	Capability   jobs.Capability
	RequestClass string
	Connection   string
	Dialect      string
	ProfileID    string
	Model        string
	// Routing is the provider routing object as JSON (safe).
	Routing        json.RawMessage
	LogicalID      string
	LedgerAttempt  int
	ReservationRef string
	EstimatedUSD   string
	ReservedUSD    string
	Free           bool
	// InputDigest hashes the identities of the inputs (artifact digests,
	// candidate IDs), never content.
	InputDigest [32]byte
	// InputSummary holds counts and bounds only.
	InputSummary json.RawMessage
	JobID        string
	StepID       string
	Attempt      int
	FencingToken int64
}

// Request states.
const (
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
	StateUnknown   = "unknown"
	StateNotSent   = "not_sent"
)

// Cost statuses.
const (
	CostReported = "reported"
	// CostEstimated: the provider reports no per-request cost and the
	// connection is billed as estimated; the reserved estimate is settled.
	CostEstimated = "estimated"
	CostUnknown   = "unknown"
	CostNone      = "none"
)

// Billing is how a connection's spending becomes known.
type Billing string

// Billing modes.
const (
	// BillingReported: the provider reports the cost of each request
	// (OpenRouter usage.cost). A completed paid call without a reported
	// cost stays reserved as unknown.
	BillingReported Billing = "reported"
	// BillingEstimated: a metered provider that reports no cost; a
	// completed call is settled with the reserved price estimate.
	BillingEstimated Billing = "estimated"
	// BillingFree: nothing is charged (self-hosted); nothing is reserved.
	BillingFree Billing = "free"
)

// RequestResult is the outcome of an attempt.
type RequestResult struct {
	State             string
	HTTPStatus        int
	FailureClass      jobs.FailureClass
	ErrorCode         string
	ProviderRequestID string
	ReportedModel     string
	ReportedUpstream  string
	Usage             provider.Usage
	CostUSD           string
	CostStatus        string
	Settlement        string
	ResultSummary     json.RawMessage
	Duration          time.Duration
}

// Recorder persists provider request records (postgres.ProviderRequestStore).
type Recorder interface {
	Begin(ctx context.Context, r RequestRecord) (id string, err error)
	Finish(ctx context.Context, id string, r RequestResult) error
}

// Spec describes one guarded attempt.
type Spec struct {
	Record RequestRecord
	// Upstream, Purpose, FixtureRef, PriceSnapshot and Bounds go to the
	// ledger reservation.
	Upstream      string
	Purpose       string
	FixtureRef    string
	PriceSnapshot string
	Bounds        string
	// Billing is the connection's billing mode ("" = BillingReported).
	Billing Billing
}

// Settlement summarizes how the attempt was settled.
type Settlement struct {
	ReservationID string
	Attempt       int
	ReservedUSD   string
	Status        SettleStatus
	ActualUSD     string
	RecordID      string
	SettleErr     error
}

// Call is the provider call of a guarded attempt: it returns the call
// metadata (also on success) and an optional result summary.
type Call func(ctx context.Context) (provider.CallInfo, json.RawMessage, error)

// Execute admits, records, dispatches and settles one attempt:
//
//  1. reserve in the ledger (refusal: no dispatch);
//  2. record the attempt as dispatched (failure: settle failed $0, no
//     dispatch);
//  3. run call;
//  4. settle with the provider-reported cost; an unknown outcome or a
//     paid call without reported cost keeps the reservation (unknown);
//  5. finish the record.
//
// It returns call's error (or a classified admission error).
func (g *Gate) Execute(ctx context.Context, rec Recorder, spec Spec, call Call) (Settlement, error) {
	jobs.ReportPhase(ctx, jobs.PhaseBudgetReservation)
	r := spec.Record
	account := ""
	// Only audited durable job work can be safely deferred. Synchronous
	// search/rerank and legacy ledgers retain their existing behavior.
	if r.JobID != "" && r.StepID != "" && r.FencingToken > 0 && rec != nil && spec.Billing != BillingFree && !IsFree(r.Model) {
		if native, ok := g.ledger.(interface{ CapacityAccount() string }); ok {
			account = native.CapacityAccount()
		}
	}
	t, err := g.admit(ctx, ReserveRequest{Capability: string(r.Capability), Model: r.Model, LogicalID: r.LogicalID,
		EstUSD: r.EstimatedUSD, Upstream: spec.Upstream, Purpose: spec.Purpose, FixtureRef: spec.FixtureRef,
		PriceSnapshot: spec.PriceSnapshot, Bounds: spec.Bounds, Free: spec.Billing == BillingFree}, account != "")
	if err != nil {
		var refused *RefusedError
		if account != "" && errors.As(err, &refused) && refused.Concurrency {
			return Settlement{}, &jobs.CapacityWait{Account: account}
		}
		return Settlement{}, AdmissionError(err)
	}
	st := Settlement{ReservationID: t.Reservation.ID, Attempt: t.Reservation.Attempt, ReservedUSD: t.Reservation.ReservedUSD}
	r.LedgerAttempt, r.ReservationRef, r.ReservedUSD, r.Free = t.Reservation.Attempt, t.Reservation.ID, t.Reservation.ReservedUSD, t.Free
	if rec != nil {
		jobs.ReportPhase(ctx, jobs.PhaseProviderRecord)
		id, err := rec.Begin(ctx, r)
		if err != nil {
			st.Status, st.ActualUSD = SettleFailed, "0"
			st.SettleErr = t.Settle(ctx, SettleRequest{ActualUSD: "0", Status: SettleFailed, Note: "not sent: request record failed"})
			return st, provider.NewError(jobs.ClassTransient, "request_record_failed", "provider request could not be recorded", provider.OutcomeNotSent, err)
		}
		st.RecordID = id
	}

	jobs.ReportPhase(ctx, jobs.PhaseProviderCall)
	dispatchCtx, revokePermit := withDispatchPermit(ctx, g, r, st)
	defer revokePermit()
	info, summary, callErr := call(dispatchCtx)
	revokePermit()
	if callErr == nil {
		jobs.ReportPhase(ctx, jobs.PhaseProviderSettlement)
	}
	res := decide(info, callErr, t.Free)
	if spec.Billing == BillingEstimated && !t.Free && res.CostStatus == CostUnknown && res.Settlement == string(SettleUnknown) &&
		res.State != StateUnknown {
		// The call completed (its outcome is known) but this provider
		// reports no cost: charge the reserved estimate instead of holding
		// the reservation as unknown.
		res.CostUSD, res.CostStatus = t.Reservation.ReservedUSD, CostEstimated
		res.Settlement = string(SettleOK)
		if callErr != nil {
			res.Settlement = string(SettleFailed)
		}
	}
	res.ResultSummary = summary
	st.Status, st.ActualUSD = SettleStatus(res.Settlement), settleAmount(res)
	st.SettleErr = t.Settle(ctx, SettleRequest{ActualUSD: st.ActualUSD, Status: st.Status,
		ProviderRequestID: info.RequestID, UsageJSON: usageJSON(info.Usage), Note: res.ErrorCode})
	if st.SettleErr != nil {
		res.Settlement = "settle_error"
	}
	if rec != nil && st.RecordID != "" {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		if err := rec.Finish(fctx, st.RecordID, res); err != nil {
			g.log.Error("provider request record could not be finished", "record_id", st.RecordID, "error", err)
		}
		cancel()
	}
	if callErr == nil && st.SettleErr == nil {
		jobs.ReportPhase(ctx, jobs.PhaseHandlerFinalize)
	}
	return st, callErr
}

// decide maps a call outcome to a request result and ledger settlement.
func decide(info provider.CallInfo, err error, free bool) RequestResult {
	res := RequestResult{HTTPStatus: info.HTTPStatus, ProviderRequestID: info.RequestID, ReportedModel: info.Model,
		ReportedUpstream: info.Upstream, Usage: info.Usage, Duration: info.Duration}
	outcome := provider.OutcomeCompleted
	if err != nil {
		res.State = StateFailed
		res.ErrorCode, res.FailureClass, outcome = "provider_error", jobs.ClassTransient, provider.OutcomeUnknown
		if pe, ok := provider.AsError(err); ok {
			res.ErrorCode, res.FailureClass, outcome = pe.Code, pe.Class, pe.Outcome
			if pe.HTTPStatus != 0 {
				res.HTTPStatus = pe.HTTPStatus
			}
			if res.ProviderRequestID == "" {
				res.ProviderRequestID, res.ReportedModel, res.ReportedUpstream = pe.Info.RequestID, pe.Info.Model, pe.Info.Upstream
				res.Usage = pe.Info.Usage
			}
			if res.Duration == 0 {
				res.Duration = pe.Info.Duration
			}
		}
	} else {
		res.State = StateSucceeded
	}
	switch outcome {
	case provider.OutcomeNotSent:
		res.State, res.Settlement, res.CostStatus = StateNotSent, string(SettleFailed), CostNone
	case provider.OutcomeRejected:
		res.Settlement, res.CostStatus = string(SettleFailed), CostNone
	case provider.OutcomeCompleted:
		switch {
		case res.Usage.CostReported():
			res.CostUSD, res.CostStatus = res.Usage.Cost, CostReported
			res.Settlement = string(SettleOK)
			if err != nil {
				res.Settlement = string(SettleFailed)
			}
		case free:
			// Free model without a reported cost: nothing was reserved.
			res.CostStatus, res.Settlement = CostNone, string(SettleOK)
			if err != nil {
				res.Settlement = string(SettleFailed)
			}
		default:
			res.CostStatus, res.Settlement = CostUnknown, string(SettleUnknown)
			if err == nil {
				res.State = StateSucceeded
			}
		}
	default:
		res.State, res.CostStatus, res.Settlement = StateUnknown, CostUnknown, string(SettleUnknown)
	}
	return res
}

func settleAmount(r RequestResult) string {
	if r.CostStatus == CostReported || r.CostStatus == CostEstimated {
		return r.CostUSD
	}
	return "0"
}

// usageJSON renders numeric usage for the ledger (no text).
func usageJSON(u provider.Usage) string {
	m := map[string]any{}
	add := func(k string, v int64) {
		if v != 0 {
			m[k] = v
		}
	}
	add("prompt_tokens", u.PromptTokens)
	add("completion_tokens", u.CompletionTokens)
	add("total_tokens", u.TotalTokens)
	add("reasoning_tokens", u.ReasoningTokens)
	add("image_tokens", u.ImageTokens)
	add("text_tokens", u.TextTokens)
	add("cached_tokens", u.CachedTokens)
	add("search_units", u.SearchUnits)
	if u.Cost != "" {
		m["cost"] = u.Cost
	}
	if len(m) == 0 {
		return ""
	}
	b, _ := json.Marshal(m)
	return string(b)
}

// AdmissionError classifies a ledger admission failure: a concurrency
// refusal is resource pressure (retry later); a limit refusal or a
// broken ledger blocks live calls (operator action), never retried.
func AdmissionError(err error) error {
	var re *RefusedError
	switch {
	case errors.As(err, &re) && re.Concurrency:
		e := provider.NewError(jobs.ClassResourcePressure, "budget_concurrency", "another paid provider call is in flight", provider.OutcomeNotSent, err)
		e.RetryAfter = 30 * time.Second
		return e
	case errors.As(err, &re):
		return provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "budget_refused", "campaign budget policy refused the call", provider.OutcomeNotSent, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return provider.NewError(jobs.ClassTransient, "canceled", "admission canceled", provider.OutcomeNotSent, err)
	}
	return provider.NewError(jobs.ClassBlockedAuthPaymentConfig, "budget_unavailable", "campaign budget ledger is unavailable", provider.OutcomeNotSent, err)
}

// LogicalID derives a stable logical request ID for a job step, so that
// retries of the same step share the ledger's per-logical-id cap.
func LogicalID(kind, jobID, stepID string) string {
	sum := sha256.Sum256([]byte(kind + "\x00" + jobID + "\x00" + stepID))
	return fmt.Sprintf("%s-%x", kind, sum[:8])
}

// FormatBounds renders key=value bounds for the ledger.
func FormatBounds(kv ...any) string {
	s := ""
	for i := 0; i+1 < len(kv); i += 2 {
		if s != "" {
			s += ","
		}
		s += fmt.Sprint(kv[i]) + "=" + fmt.Sprint(kv[i+1])
	}
	return s
}
