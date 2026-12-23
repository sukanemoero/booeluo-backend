package api

// Writeback review/export/status and lifecycle (integrity watchdog)
// handlers (S5). All routes are admin-only and answer 503 not_enabled while
// the corresponding service is not wired (Stores.Writeback /
// Stores.Lifecycle nil).

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/modules/lifecycle"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

// WritebackService is the writeback domain service (writeback.Service).
type WritebackService interface {
	Status(ctx context.Context) (writeback.Status, error)
	Proposals(ctx context.Context, f writeback.ProposalFilter) ([]writeback.Proposal, error)
	Proposal(ctx context.Context, id string) (writeback.Proposal, error)
	PlanAsset(ctx context.Context, assetID string) (writeback.PlanOutcome, error)
	Decide(ctx context.Context, id string, approve bool, by, note string) (writeback.Proposal, error)
	Export(ctx context.Context, w io.Writer, format string, f writeback.ProposalFilter) (int, error)
	Run(ctx context.Context, limit int) (writeback.RunReport, error)
	Reconcile(ctx context.Context, after writeback.PostKey, limit int) (writeback.ReconcileReport, writeback.PostKey, error)
	Incidents(ctx context.Context, openOnly bool, limit int) ([]writeback.Incident, error)
	ResolveIncident(ctx context.Context, id, by, note string) (writeback.Incident, error)
}

// LifecycleService is the integrity watchdog / lifecycle controller
// (lifecycle.Service).
type LifecycleService interface {
	Overview(ctx context.Context) (lifecycle.Overview, error)
	Asset(ctx context.Context, assetID string) (lifecycle.AssetView, error)
	Scan(ctx context.Context) (lifecycle.ScanReport, error)
	RecordIntent(ctx context.Context, assetID, by, reason string) (lifecycle.Intent, *lifecycle.DeletionResult, error)
	CancelIntent(ctx context.Context, assetID, by string) error
	ConfirmDeletion(ctx context.Context, assetID, by string) (lifecycle.DeletionResult, error)
}

var (
	_ WritebackService = (*writeback.Service)(nil)
	_ LifecycleService = (*lifecycle.Service)(nil)
)

var writebackRouteTable = []routeSpec{
	{http.MethodPatch, "/v1/writeback/settings", authAdmin, false, (*Server).updateWritebackSettings},
	{http.MethodGet, "/v1/writeback/status", authAdmin, false, (*Server).writebackStatus},
	{http.MethodGet, "/v1/writeback/proposals", authAdmin, false, (*Server).listProposals},
	{http.MethodGet, "/v1/writeback/proposals/{id}", authAdmin, false, (*Server).getProposal},
	{http.MethodPost, "/v1/writeback/proposals/{id}/approve", authAdmin, false, (*Server).approveProposal},
	{http.MethodPost, "/v1/writeback/proposals/{id}/reject", authAdmin, false, (*Server).rejectProposal},
	{http.MethodPost, "/v1/assets/{id}/writeback/plan", authAdmin, false, (*Server).planWriteback},
	{http.MethodGet, "/v1/writeback/export", authAdmin, false, (*Server).exportProposals},
	{http.MethodPost, "/v1/writeback/run", authAdmin, false, (*Server).runWriteback},
	{http.MethodPost, "/v1/writeback/reconcile", authAdmin, false, (*Server).reconcileWriteback},
	{http.MethodGet, "/v1/writeback/incidents", authAdmin, false, (*Server).listIncidents},
	{http.MethodPost, "/v1/writeback/incidents/{id}/resolve", authAdmin, false, (*Server).resolveIncident},
	{http.MethodGet, "/v1/lifecycle/status", authAdmin, false, (*Server).lifecycleStatus},
	{http.MethodPost, "/v1/lifecycle/scan", authAdmin, false, (*Server).lifecycleScan},
	{http.MethodGet, "/v1/assets/{id}/lifecycle", authAdmin, false, (*Server).assetLifecycle},
	{http.MethodPost, "/v1/assets/{id}/deletion-intent", authAdmin, false, (*Server).recordDeletionIntent},
	{http.MethodDelete, "/v1/assets/{id}/deletion-intent", authAdmin, false, (*Server).cancelDeletionIntent},
	{http.MethodPost, "/v1/assets/{id}/lifecycle/confirm-deletion", authAdmin, false, (*Server).confirmDeletion},
}

var (
	errWritebackNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "writeback is not enabled on this server"}
	errLifecycleNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "the lifecycle watchdog is not enabled on this server"}
	errWritebackDisabled  = newError(http.StatusConflict, "writeback_disabled", "the writeback mode does not allow this operation")
	errNotEligible        = newError(http.StatusConflict, "not_eligible", "the asset is not eligible for writeback (lifecycle, storage, integrity or booru post state)")
	errCapabilityUnverify = newError(http.StatusConflict, "capability_unverified", "the booru's conditional-update capability is not verified")
	errBooruUnavailable   = &apiError{status: http.StatusBadGateway, code: "booru_unavailable", message: "the booru could not be read"}
	errUnsafeTag          = newError(http.StatusBadRequest, "unsafe_tag", "not a plain tag name")
)

func (s *Server) writebackOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.Writeback == nil {
		s.writeError(w, r, errWritebackNotEnabled)
		return false
	}
	return true
}

func (s *Server) lifecycleOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.Lifecycle == nil {
		s.writeError(w, r, errLifecycleNotEnabled)
		return false
	}
	return true
}

func (s *Server) writebackError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var e *apiError
	switch {
	case errors.Is(err, writeback.ErrNotFound):
		e = errNotFound
	case errors.Is(err, writeback.ErrDisabled):
		e = errWritebackDisabled
	case errors.Is(err, writeback.ErrNotEligible), errors.Is(err, writeback.ErrFenced):
		e = errNotEligible
	case errors.Is(err, writeback.ErrCapabilityUnverified):
		e = errCapabilityUnverify
	case errors.Is(err, writeback.ErrConflict):
		e = errConflict
	case errors.Is(err, writeback.ErrUnsafeTag):
		e = errUnsafeTag
	case errors.Is(err, writeback.ErrInvalidArgument):
		e = errInvalidArgument
	case errors.Is(err, writeback.ErrPostNotFound):
		e = errNotEligible
	case errors.Is(err, writeback.ErrUnavailable), errors.Is(err, writeback.ErrUnauthorized),
		errors.Is(err, writeback.ErrRejected), errors.Is(err, writeback.ErrAmbiguous):
		e = errBooruUnavailable
	default:
		s.storeError(w, r, op, err)
		return
	}
	s.log.Warn("writeback operation refused", "request_id", requestID(r.Context()), "op", op, "code", e.code)
	s.writeError(w, r, e)
}

func (s *Server) lifecycleError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var e *apiError
	switch {
	case errors.Is(err, lifecycle.ErrNotFound):
		e = errNotFound
	case errors.Is(err, lifecycle.ErrConflict):
		e = errConflict
	case errors.Is(err, lifecycle.ErrInvalidArgument):
		e = errInvalidArgument
	case errors.Is(err, lifecycle.ErrDisabled):
		e = errLifecycleNotEnabled
	default:
		s.storeError(w, r, op, err)
		return
	}
	s.writeError(w, r, e)
}

// ---- views --------------------------------------------------------------------

type proposalView struct {
	ID              string   `json:"id"`
	BooruInstance   string   `json:"booru_instance"`
	PostID          int64    `json:"post_id"`
	AssetID         string   `json:"asset_id"`
	AssetRevision   int      `json:"asset_revision"`
	AssetGeneration int64    `json:"asset_generation"`
	SnapshotID      string   `json:"snapshot_id,omitempty"`
	Domain          string   `json:"domain"`
	Op              string   `json:"op"`
	Tag             string   `json:"tag"`
	PolicyVersion   string   `json:"policy_version"`
	State           string   `json:"state"`
	ExpectedTags    []string `json:"expected_tags"`
	ExpectedChange  *int64   `json:"expected_change,omitempty"`
	Attempt         int      `json:"attempt"`
	ErrorCode       string   `json:"error_code,omitempty"`
	DecidedBy       string   `json:"decided_by,omitempty"`
	DecidedAt       *string  `json:"decided_at,omitempty"`
	AppliedAt       *string  `json:"applied_at,omitempty"`
	CreatedAt       string   `json:"created_at"`
	UpdatedAt       string   `json:"updated_at"`
}

func viewProposal(p writeback.Proposal) proposalView {
	v := proposalView{ID: p.ID, BooruInstance: p.Post.Instance, PostID: p.Post.PostID, AssetID: p.AssetID,
		AssetRevision: p.AssetRevision, AssetGeneration: p.AssetGeneration, SnapshotID: p.SnapshotID,
		Domain: string(p.Domain), Op: string(p.Op), Tag: p.Tag, PolicyVersion: p.PolicyVersion, State: string(p.State),
		ExpectedTags: p.ExpectedTags, Attempt: p.Attempt, ErrorCode: p.ErrorCode, DecidedBy: p.DecidedBy,
		DecidedAt: optTimestamp(p.DecidedAt), AppliedAt: optTimestamp(p.AppliedAt),
		CreatedAt: timestamp(p.CreatedAt), UpdatedAt: timestamp(p.UpdatedAt)}
	if v.ExpectedTags == nil {
		v.ExpectedTags = []string{}
	}
	if p.HasChange {
		c := p.ExpectedChange
		v.ExpectedChange = &c
	}
	return v
}

func viewProposals(ps []writeback.Proposal) []proposalView {
	out := make([]proposalView, len(ps))
	for i, p := range ps {
		out[i] = viewProposal(p)
	}
	return out
}

type incidentView struct {
	ID            string   `json:"id"`
	BooruInstance string   `json:"booru_instance"`
	PostID        int64    `json:"post_id"`
	Kind          string   `json:"kind"`
	AttemptToken  string   `json:"attempt_token,omitempty"`
	Tags          []string `json:"tags"`
	State         string   `json:"state"`
	ResolvedBy    string   `json:"resolved_by,omitempty"`
	Note          string   `json:"note,omitempty"`
	CreatedAt     string   `json:"created_at"`
	ResolvedAt    *string  `json:"resolved_at,omitempty"`
}

func viewIncident(in writeback.Incident) incidentView {
	return incidentView{ID: in.ID, BooruInstance: in.Post.Instance, PostID: in.Post.PostID, Kind: in.Kind,
		AttemptToken: in.AttemptToken, Tags: in.Tags, State: in.State, ResolvedBy: in.ResolvedBy, Note: in.Note,
		CreatedAt: timestamp(in.CreatedAt), ResolvedAt: optTimestamp(in.ResolvedAt)}
}

type domainPolicyView struct {
	Enabled     bool `json:"enabled"`
	Auto        bool `json:"auto"`
	AllowRemove bool `json:"allow_remove"`
}

func viewDomain(d writeback.DomainPolicy) domainPolicyView {
	return domainPolicyView{Enabled: d.Enabled, Auto: d.Auto, AllowRemove: d.AllowRemove}
}

// ---- writeback handlers -------------------------------------------------------

func (s *Server) writebackStatus(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	st, err := s.st.Writeback.Status(r.Context())
	if err != nil {
		s.writebackError(w, r, "writeback status", err)
		return
	}
	byState := map[string]int{}
	for k, v := range st.Stats.ByState {
		byState[string(k)] = v
	}
	var capView any
	if c := st.Capability; c != nil {
		capView = map[string]any{"guard_version": c.GuardVersion, "verified": c.Verified, "detail": c.Detail,
			"checked_at": timestamp(c.CheckedAt)}
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"mode": st.Mode, "production": st.Production, "sending_allowed": st.SendingAllowed,
		"enabled": st.Settings.Enabled, "revision": st.Settings.Revision, "effective_state": st.EffectiveState, "blocked_reason": st.BlockedReason,
		"updated_at": timestamp(st.Settings.UpdatedAt), "updated_by": st.Settings.UpdatedBy, "requests_by_state": st.Requests,
		"requires_verified_cas": st.RequiresVerifiedCAS, "allow_unguarded_review_send": st.AllowUnguardedReviewSend,
		"booru_instance": st.Instance, "capability": capView,
		"policy": map[string]any{"version": st.Policy.Version, "technical": viewDomain(st.Policy.Technical),
			"semantic": viewDomain(st.Policy.Semantic), "identity": viewDomain(st.Policy.Identity)},
		"proposals_by_state": byState, "open_incidents": st.Stats.OpenIncidents,
		"suppressions": st.Stats.Suppressions, "applied_origins": st.Stats.Origins,
	})
}

const maxWritebackPage = 500

func (s *Server) proposalFilter(r *http.Request, extra ...string) (writeback.ProposalFilter, *apiError) {
	var f writeback.ProposalFilter
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, append([]string{"state", "asset_id", "after", "limit"}, extra...)...)
	}
	if e != nil {
		return f, e
	}
	if v := q.Get("state"); v != "" {
		for _, st := range strings.Split(v, ",") {
			if !writeback.State(st).Valid() {
				return f, badRequest("invalid_parameter", "unknown state")
			}
			f.States = append(f.States, writeback.State(st))
		}
	}
	for _, k := range []string{"asset_id", "after"} {
		if v := q.Get(k); v != "" && !uuidRe.MatchString(strings.ToLower(v)) {
			return f, badRequest("invalid_parameter", k+" must be a UUID")
		}
	}
	f.AssetID, f.After = strings.ToLower(q.Get("asset_id")), strings.ToLower(q.Get("after"))
	f.Limit = 100
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxWritebackPage {
			return f, badRequest("invalid_parameter", "limit is out of range")
		}
		f.Limit = n
	}
	return f, nil
}

func (s *Server) listProposals(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	f, e := s.proposalFilter(r)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	ps, err := s.st.Writeback.Proposals(r.Context(), f)
	if err != nil {
		s.writebackError(w, r, "list proposals", err)
		return
	}
	body := map[string]any{"items": viewProposals(ps)}
	if len(ps) == f.Limit {
		body["next_after"] = ps[len(ps)-1].ID
	}
	s.writeJSON(w, r, http.StatusOK, body)
}

func (s *Server) validID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := pathID(r)
	if !uuidRe.MatchString(id) {
		s.writeError(w, r, errNotFound)
		return "", false
	}
	return id, true
}

func (s *Server) getProposal(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	p, err := s.st.Writeback.Proposal(r.Context(), id)
	if err != nil {
		s.writebackError(w, r, "get proposal", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewProposal(p))
}

func (s *Server) decideProposal(w http.ResponseWriter, r *http.Request, p *principal, approve bool) {
	if !s.writebackOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	var b noteBody
	if e := s.decodeOptionalJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	out, err := s.st.Writeback.Decide(r.Context(), id, approve, p.name, b.Note)
	if err != nil {
		s.writebackError(w, r, "decide proposal", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewProposal(out))
}

func (s *Server) approveProposal(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideProposal(w, r, p, true)
}

func (s *Server) rejectProposal(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideProposal(w, r, p, false)
}

// decodeOptionalJSON decodes a JSON body when one is present (empty body:
// zero value).
func (s *Server) decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) *apiError {
	if r.ContentLength == 0 && r.Header.Get("Content-Type") == "" {
		return nil
	}
	return s.decodeJSON(w, r, dst)
}

type skipView struct {
	Domain string `json:"domain"`
	Tag    string `json:"tag"`
	Reason string `json:"reason"`
}

func (s *Server) planWriteback(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	out, err := s.st.Writeback.PlanAsset(r.Context(), id)
	if err != nil {
		s.writebackError(w, r, "plan writeback", err)
		return
	}
	planned := make([]map[string]any, len(out.Planned))
	for i, p := range out.Planned {
		planned[i] = map[string]any{"domain": p.Domain, "op": p.Op, "tag": p.Tag, "auto_approve": p.AutoApprove}
	}
	skipped := make([]skipView, len(out.Skipped))
	for i, sk := range out.Skipped {
		skipped[i] = skipView{Domain: string(sk.Domain), Tag: sk.Tag, Reason: sk.Reason}
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"mode": out.Mode, "persisted": out.Persisted,
		"proposals": viewProposals(out.Proposals), "planned": planned, "skipped": skipped})
}

func (s *Server) exportProposals(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	f, e := s.proposalFilter(r, "format")
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	q, _ := parseQuery(r)
	format := q.Get("format")
	if format == "" {
		format = writeback.FormatJSON
	}
	if format != writeback.FormatJSON && format != writeback.FormatCSV {
		s.writeError(w, r, badRequest("invalid_parameter", "format must be json or csv"))
		return
	}
	if q.Get("limit") == "" {
		f.Limit = maxWritebackPage
	}
	var buf bytes.Buffer
	if _, err := s.st.Writeback.Export(r.Context(), &buf, format, f); err != nil {
		s.writebackError(w, r, "export proposals", err)
		return
	}
	ctype := "application/json"
	if format == writeback.FormatCSV {
		ctype = "text/csv; charset=utf-8"
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Content-Disposition", `attachment; filename="booeluo-writeback-`+time.Now().UTC().Format("20060102T150405Z")+`.`+format+`"`)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

type limitBody struct {
	Limit int `json:"limit,omitempty"`
}

func (s *Server) limitFromBody(w http.ResponseWriter, r *http.Request) (int, *apiError) {
	var b limitBody
	if e := s.decodeOptionalJSON(w, r, &b); e != nil {
		return 0, e
	}
	if b.Limit < 0 || b.Limit > maxWritebackPage {
		return 0, badRequest("invalid_argument", "limit is out of range")
	}
	return b.Limit, nil
}

func (s *Server) runWriteback(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	limit, e := s.limitFromBody(w, r)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	rep, err := s.st.Writeback.Run(r.Context(), limit)
	if err != nil {
		s.writebackError(w, r, "run writeback", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, rep)
}

func (s *Server) reconcileWriteback(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	limit, e := s.limitFromBody(w, r)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	rep, _, err := s.st.Writeback.Reconcile(r.Context(), writeback.PostKey{}, limit)
	if err != nil {
		s.writebackError(w, r, "reconcile writeback", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, rep)
}

func (s *Server) listIncidents(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "open", "limit")
	}
	open := true
	if e == nil {
		switch q.Get("open") {
		case "", "true":
		case "false":
			open = false
		default:
			e = badRequest("invalid_parameter", "open must be true or false")
		}
	}
	limit := 100
	if e == nil && q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > maxWritebackPage {
			e = badRequest("invalid_parameter", "limit is out of range")
		}
		limit = n
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	list, err := s.st.Writeback.Incidents(r.Context(), open, limit)
	if err != nil {
		s.writebackError(w, r, "list incidents", err)
		return
	}
	out := make([]incidentView, len(list))
	for i, in := range list {
		out[i] = viewIncident(in)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) resolveIncident(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	var b noteBody
	if e := s.decodeOptionalJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	in, err := s.st.Writeback.ResolveIncident(r.Context(), id, p.name, b.Note)
	if err != nil {
		s.writebackError(w, r, "resolve incident", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewIncident(in))
}

// ---- lifecycle handlers -------------------------------------------------------

func (s *Server) lifecycleStatus(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	ov, err := s.st.Lifecycle.Overview(r.Context())
	if err != nil {
		s.lifecycleError(w, r, "lifecycle status", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, ov)
}

func (s *Server) lifecycleScan(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	rep, err := s.st.Lifecycle.Scan(r.Context())
	if err != nil && rep.ScanID == "" {
		s.lifecycleError(w, r, "lifecycle scan", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, rep)
}

func (s *Server) assetLifecycle(w http.ResponseWriter, r *http.Request, _ *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	v, err := s.st.Lifecycle.Asset(r.Context(), id)
	if err != nil {
		s.lifecycleError(w, r, "asset lifecycle", err)
		return
	}
	body := map[string]any{"asset": v}
	if v.OpenIntent != nil {
		body["deletion_intent"] = map[string]any{"id": v.OpenIntent.ID, "requested_by": v.OpenIntent.RequestedBy,
			"reason": v.OpenIntent.Reason, "created_at": timestamp(v.OpenIntent.CreatedAt)}
	}
	s.writeJSON(w, r, http.StatusOK, body)
}

type reasonBody struct {
	Reason string `json:"reason,omitempty"`
}

func (s *Server) recordDeletionIntent(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	var b reasonBody
	if e := s.decodeOptionalJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	in, res, err := s.st.Lifecycle.RecordIntent(r.Context(), id, p.name, b.Reason)
	if err != nil {
		s.lifecycleError(w, r, "record deletion intent", err)
		return
	}
	body := map[string]any{"intent": map[string]any{"id": in.ID, "asset_id": in.AssetID, "requested_by": in.RequestedBy,
		"reason": in.Reason, "state": in.State, "created_at": timestamp(in.CreatedAt)}}
	if res != nil {
		body["deletion"] = res
	}
	s.writeJSON(w, r, http.StatusCreated, body)
}

func (s *Server) cancelDeletionIntent(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	if err := s.st.Lifecycle.CancelIntent(r.Context(), id, p.name); err != nil {
		s.lifecycleError(w, r, "cancel deletion intent", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) confirmDeletion(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.lifecycleOn(w, r) {
		return
	}
	id, ok := s.validID(w, r)
	if !ok {
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	res, err := s.st.Lifecycle.ConfirmDeletion(r.Context(), id, p.name)
	if err != nil {
		s.lifecycleError(w, r, "confirm deletion", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, res)
}
