package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

// PeerReadinessProbes supplies optional non-blocking per-dependency readiness
// checks reported by GET /v1/capabilities. None of these checks gate
// /health/live, so peer outages degrade only dependent capabilities.
type PeerReadinessProbes struct {
	SecurityOIDC    func(ctx context.Context) error
	SecurityOpenBao func(ctx context.Context) error
	Core            func(ctx context.Context) error
}

var federationRouteTable = []routeSpec{
	{http.MethodGet, "/v1/build-info", authClient, false, (*Server).buildInfo},
	{http.MethodGet, "/v1/capabilities", authNone, false, (*Server).capabilities},
	{http.MethodGet, "/v1/jobs/{id}/execution-snapshot", authClient, false, (*Server).jobExecutionSnapshot},
	{http.MethodPost, "/v1/jobs/{id}/execution-snapshot", authClient, false, (*Server).redeemJobExecutionSnapshot},
	{http.MethodPost, "/v1/core/ingestions", authClient, false, (*Server).forwardCoreIngestion},
	{http.MethodGet, "/v1/core/resources/{resource_id}/revisions/{revision_id}/runtime-status", authClient, false, (*Server).coreRuntimeStatus},
	{http.MethodPost, "/v1/core/resources/{resource_id}/revisions/{revision_id}/runtime-probe", authClient, false, (*Server).coreRuntimeStatus},
	{http.MethodPost, "/v1/core/posts/{post_id}/similar", authClient, false, (*Server).nativeSimilar},
	{http.MethodPost, "/v1/core/search", authClient, false, (*Server).coreSearch},
	{http.MethodPost, "/v1/core/graph", authClient, false, (*Server).nativeGraph},
	{http.MethodGet, "/v1/core/posts/{post_id}/asset-link", authClient, false, (*Server).nativeMediaLink},
	{http.MethodPost, "/v1/core/posts/{post_id}/asset-link", authClient, false, (*Server).nativeMediaLink},
	{http.MethodPost, "/v1/credentials/{name}", authClient, false, (*Server).uploadCredential},
	{http.MethodGet, "/v1/credentials/{name}/metadata", authClient, false, (*Server).credentialMetadata},
	{http.MethodPost, "/v1/credentials/{name}/revoke", authClient, false, (*Server).revokeCredential},
}

type capabilitiesResponse struct {
	Version          string            `json:"version"`
	Service          string            `json:"service"`
	AuthMode         string            `json:"auth_mode"`
	UXFeatures       map[string]bool   `json:"ux_features"`
	Capabilities     map[string]bool   `json:"capabilities"`
	Dependencies     map[string]string `json:"dependencies"`
	PendingContracts []string          `json:"pending_contracts"`
}

// The release build supplies only its exact revision. Local builds stay unknown.
var buildCommit string

func publicBuildCommit(value string) *string {
	if len(value) != 64 || strings.Trim(value, "0123456789abcdef") != "" {
		return nil
	}
	return &value
}

func (s *Server) buildInfo(w http.ResponseWriter, r *http.Request, _ *principal) {
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"component": "backend", "version": nil, "commit": publicBuildCommit(buildCommit), "channel": nil, "built_at": nil,
	})
}

func probeStatus(ctx context.Context, fn func(context.Context) error) string {
	if fn == nil {
		return "not_configured"
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := fn(pctx); err != nil {
		return "degraded"
	}
	return "ready"
}

func (s *Server) capabilities(w http.ResponseWriter, r *http.Request, _ *principal) {
	authMode := string(federation.AuthModeStandalone)
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		authMode = string(federation.AuthModeIntegrated)
	}

	dbStatus := "degraded"
	if s.st.Readiness != nil {
		pctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		rep := s.st.Readiness.Report(pctx)
		cancel()
		if rep.Status == health.StatusOK {
			dbStatus = "ready"
		}
	}

	_, duplicates := s.duplicateGroupsStore()
	coreStatus := probeStatus(r.Context(), s.opts.PeerReadiness.Core)
	dataReady := dbStatus == "ready"
	mediaReady := dataReady && (s.opts.AuthMode != federation.AuthModeIntegrated || coreStatus == "ready")
	resp := capabilitiesResponse{
		Version:  "1",
		Service:  "booeluo-backend",
		AuthMode: authMode,
		UXFeatures: map[string]bool{
			"build_info_v1":       true,
			"review_lookup_v1":    dataReady && s.st.Knowledge != nil,
			"duplicate_groups_v1": mediaReady && duplicates,
			"job_attention_v1":    mediaReady && s.jobAttentionEnabled(),
			"characters_v1":       mediaReady && s.charactersEnabled(),
		},
		Capabilities: map[string]bool{
			"jobs":                       true,
			"uploads":                    s.opts.Uploads.Enabled,
			"ai_runtime":                 s.opts.ProvidersEnabled,
			"vector_search":              s.st.Knowledge != nil && s.st.Booru != nil,
			"knowledge_graph":            s.st.Knowledge != nil && s.st.Booru != nil,
			"native_search":              s.st.CoreSearch != nil || s.st.NativeSimilarity != nil,
			"native_graph":               s.st.NativeGraph != nil || s.st.NativeSimilarity != nil,
			"operator_budgets":           s.st.BudgetAdmin != nil,
			"core_execution_snapshots":   s.st.CoreSnapshots != nil,
			"core_execution_coordinator": s.st.ExecutionCoordinator != nil,
			"security_oidc":              s.opts.TokenVerifier != nil,
			"security_openbao":           s.opts.PeerReadiness.SecurityOpenBao != nil,
			"legacy_booru_bff":           s.st.Booru != nil,
			"legacy_local_registry":      s.st.AIDrafts != nil,
			"separated_media_ingestion":  s.st.CoreMedia != nil,
			"separated_tag_writeback":    s.st.CoreMedia != nil,
		},
		Dependencies: map[string]string{
			"database":         dbStatus,
			"security_oidc":    probeStatus(r.Context(), s.opts.PeerReadiness.SecurityOIDC),
			"security_openbao": probeStatus(r.Context(), s.opts.PeerReadiness.SecurityOpenBao),
			"core":             coreStatus,
		},
		PendingContracts: []string{},
	}
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, http.StatusOK, resp)
}

type executionAttemptView struct {
	ID             int64  `json:"id"`
	GrantJTI       string `json:"grant_jti"`
	CoreResourceID int64  `json:"core_resource_id"`
	CoreRevisionID int64  `json:"core_revision_id"`
	State          string `json:"state"`
	SnapshotID     string `json:"snapshot_id,omitempty"`
	HTTPStatus     int    `json:"http_status,omitempty"`
	ErrorCode      string `json:"error_code,omitempty"`
	CreatedAt      string `json:"created_at"`
	UpdatedAt      string `json:"updated_at"`
}

type executionSnapshotResponse struct {
	JobID            string                 `json:"job_id"`
	Persisted        bool                   `json:"persisted"`
	CoreResourceID   int64                  `json:"core_resource_id,omitempty"`
	CoreRevisionID   int64                  `json:"core_revision_id,omitempty"`
	SnapshotID       string                 `json:"snapshot_id,omitempty"`
	GrantJTI         string                 `json:"grant_jti,omitempty"`
	WorkloadIdentity string                 `json:"workload_identity,omitempty"`
	CredentialRefs   []string               `json:"credential_refs,omitempty"`
	PersistedAt      string                 `json:"persisted_at,omitempty"`
	Attempts         []executionAttemptView `json:"attempts"`
}

// jobExecutionSnapshot returns the persisted non-secret Core execution snapshot
// metadata and audited redemption attempts for an authorized job owner/admin.
// Provider secret bytes are never stored or returned.
func (s *Server) jobExecutionSnapshot(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.CoreSnapshots == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id := r.PathValue("id")
	if !uuidRe.MatchString(id) {
		s.writeError(w, r, errNotFound)
		return
	}
	job, err := s.st.Jobs.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.storeError(w, r, "get job for execution snapshot", err)
		return
	}
	if !p.canSee(job.Principal) {
		s.writeError(w, r, errNotFound)
		return
	}

	out := executionSnapshotResponse{
		JobID:    job.ID,
		Attempts: []executionAttemptView{},
	}
	snap, err := s.st.CoreSnapshots.GetSnapshotByJob(r.Context(), job.ID)
	if err == nil {
		out.Persisted = true
		out.CoreResourceID = snap.CoreResourceID
		out.CoreRevisionID = snap.CoreRevisionID
		out.SnapshotID = snap.SnapshotID
		out.GrantJTI = snap.GrantJTI
		out.WorkloadIdentity = snap.WorkloadIdentity
		out.PersistedAt = timestamp(snap.CreatedAt)
		if refs, rerr := snap.Snapshot.CredentialRefs(); rerr == nil {
			out.CredentialRefs = refs
		}
	} else if !errors.Is(err, federation.ErrSnapshotNotFound) {
		s.storeError(w, r, "get core execution snapshot", err)
		return
	}

	attempts, err := s.st.CoreSnapshots.ListAttemptsByJob(r.Context(), job.ID)
	if err != nil {
		s.storeError(w, r, "list core redemption attempts", err)
		return
	}
	for _, a := range attempts {
		out.Attempts = append(out.Attempts, executionAttemptView{
			ID:             a.ID,
			GrantJTI:       a.GrantJTI,
			CoreResourceID: a.CoreResourceID,
			CoreRevisionID: a.CoreRevisionID,
			State:          string(a.State),
			SnapshotID:     a.SnapshotID,
			HTTPStatus:     a.HTTPStatus,
			ErrorCode:      a.ErrorCode,
			CreatedAt:      timestamp(a.CreatedAt),
			UpdatedAt:      timestamp(a.UpdatedAt),
		})
	}
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, http.StatusOK, out)
}

type redeemExecutionSnapshotRequest struct {
	CoreResourceID int64  `json:"core_resource_id"`
	CoreRevisionID int64  `json:"core_revision_id"`
	SubjectToken   string `json:"subject_token,omitempty"`
}

// redeemJobExecutionSnapshot coordinates Security execution-delegation, Core
// single-use execution-snapshot redemption, and 409 non-receipt reconciliation
// for an authorized job owner/admin when federation is enabled.
func (s *Server) redeemJobExecutionSnapshot(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.ExecutionCoordinator == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id := r.PathValue("id")
	if !uuidRe.MatchString(id) {
		s.writeError(w, r, errNotFound)
		return
	}
	job, err := s.st.Jobs.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.storeError(w, r, "get job for execution snapshot redemption", err)
		return
	}
	if !p.canSee(job.Principal) {
		s.writeError(w, r, errNotFound)
		return
	}
	var req redeemExecutionSnapshotRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, r, badRequest("invalid_json", "invalid execution snapshot redemption request"))
		return
	}
	if req.CoreResourceID < 1 || req.CoreRevisionID < 1 {
		s.writeError(w, r, badRequest("invalid_argument", "core_resource_id and core_revision_id must be positive"))
		return
	}
	rawSubject := strings.TrimSpace(req.SubjectToken)
	if rawSubject == "" {
		rawSubject = strings.TrimSpace(r.Header.Get("X-Core-Delegation-Token"))
	}
	// Enforce strict subject/issuer equivalence in integrated mode so a caller
	// cannot redeem an execution grant on behalf of a different Backend principal.
	if s.opts.AuthMode == federation.AuthModeIntegrated && s.opts.CoreTokenVerifier != nil && p != nil && p.name != "" {
		coreClaims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), rawSubject)
		if err != nil {
			s.writeError(w, r, errUnauthorized)
			return
		}
		coreKey, err := coreClaims.PrincipalKey()
		if err != nil || coreKey != p.name {
			s.writeError(w, r, errForbidden)
			return
		}
	}
	stored, err := s.st.ExecutionCoordinator.AcquireSnapshot(r.Context(), execution.AcquireRequest{
		JobID:          job.ID,
		CoreResourceID: req.CoreResourceID,
		CoreRevisionID: req.CoreRevisionID,
		SubjectToken:   secrets.New(rawSubject),
	})
	if err != nil {
		switch {
		case errors.Is(err, federation.ErrDelegationRequired), errors.Is(err, federation.ErrUnauthorized):
			s.writeError(w, r, errUnauthorized)
		case errors.Is(err, federation.ErrInsufficientAssurance), errors.Is(err, federation.ErrForbidden):
			s.writeError(w, r, errForbidden)
		case errors.Is(err, federation.ErrGrantConsumed), errors.Is(err, federation.ErrRevisionChanged):
			s.writeError(w, r, &apiError{status: http.StatusConflict, code: "execution_snapshot_conflict", message: err.Error()})
		case errors.Is(err, federation.ErrCoreUnavailable), errors.Is(err, federation.ErrSecurityUnavailable):
			s.writeError(w, r, &apiError{status: http.StatusServiceUnavailable, code: "peer_unavailable", message: "federation peer temporarily unavailable", retryAfter: 5})
		default:
			s.storeError(w, r, "acquire execution snapshot", err)
		}
		return
	}
	out := executionSnapshotResponse{
		JobID:            stored.JobID,
		Persisted:        true,
		CoreResourceID:   stored.CoreResourceID,
		CoreRevisionID:   stored.CoreRevisionID,
		SnapshotID:       stored.SnapshotID,
		GrantJTI:         stored.GrantJTI,
		WorkloadIdentity: stored.WorkloadIdentity,
		PersistedAt:      timestamp(stored.CreatedAt),
		Attempts:         []executionAttemptView{},
	}
	if refs, rerr := stored.Snapshot.CredentialRefs(); rerr == nil {
		out.CredentialRefs = refs
	}
	if s.st.CoreSnapshots != nil {
		if attempts, aerr := s.st.CoreSnapshots.ListAttemptsByJob(r.Context(), job.ID); aerr == nil {
			for _, a := range attempts {
				out.Attempts = append(out.Attempts, executionAttemptView{
					ID:             a.ID,
					GrantJTI:       a.GrantJTI,
					CoreResourceID: a.CoreResourceID,
					CoreRevisionID: a.CoreRevisionID,
					State:          string(a.State),
					SnapshotID:     a.SnapshotID,
					HTTPStatus:     a.HTTPStatus,
					ErrorCode:      a.ErrorCode,
					CreatedAt:      timestamp(a.CreatedAt),
					UpdatedAt:      timestamp(a.UpdatedAt),
				})
			}
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, http.StatusOK, out)
}

// forwardCoreIngestion delegates media ingestion to Core v1.2's mandatory
// ClamAV/decode gate (POST /core/v1/ingestions) when Core v1.2 mode is enabled.
func (s *Server) forwardCoreIngestion(w http.ResponseWriter, r *http.Request, _ *principal) {
	if s.st.CoreMedia == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	coreToken := strings.TrimSpace(r.Header.Get("X-Core-Bearer-Token"))
	if coreToken == "" {
		s.writeError(w, r, errUnauthorized)
		return
	}
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		s.writeError(w, r, badRequest("missing_idempotency_key", "Idempotency-Key header is required"))
		return
	}
	maxBytes := s.opts.Uploads.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes+(1<<20))
	if err := r.ParseMultipartForm(4 << 20); err != nil {
		s.writeError(w, r, badRequest("invalid_multipart", "invalid multipart upload body"))
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		s.writeError(w, r, badRequest("missing_file", "multipart field 'file' is required"))
		return
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		s.writeError(w, r, badRequest("read_failed", "unable to read upload file"))
		return
	}
	if int64(len(data)) > maxBytes {
		s.writeError(w, r, &apiError{status: http.StatusRequestEntityTooLarge, code: "payload_too_large", message: "upload exceeds max bytes"})
		return
	}
	filename := "upload.bin"
	if header != nil && header.Filename != "" {
		filename = header.Filename
	}
	res, err := s.st.CoreMedia.SubmitIngestion(r.Context(), secrets.New(coreToken), idemKey, filename, data, r.FormValue("tags"), r.FormValue("rating"))
	if err != nil {
		switch {
		case errors.Is(err, federation.ErrUnauthorized):
			s.writeError(w, r, errUnauthorized)
		case errors.Is(err, federation.ErrGrantConsumed):
			s.writeError(w, r, &apiError{status: http.StatusConflict, code: "ingestion_conflict", message: err.Error()})
		default:
			s.writeError(w, r, &apiError{status: http.StatusServiceUnavailable, code: "core_unavailable", message: "core ingestion unavailable", retryAfter: 5})
		}
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, http.StatusCreated, res)
}

func (s *Server) authorizeIntegrated(r *http.Request, level authLevel) (*principal, *apiError) {
	// Integrated mode forbids static bearer fallback and legacy static sessions.
	if s.opts.TokenVerifier == nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, code: "auth_unavailable", message: "identity verifier is not configured"}
	}
	token, ok := bearerToken(r)
	if !ok {
		return nil, errUnauthorized
	}
	vt, err := s.opts.TokenVerifier.VerifyAccessToken(r.Context(), token)
	if err != nil {
		if errors.Is(err, federation.ErrSecurityUnavailable) {
			return nil, &apiError{status: http.StatusServiceUnavailable, code: "security_unavailable", message: "identity verification service is temporarily unavailable", retryAfter: 5}
		}
		return nil, errUnauthorized
	}
	key, err := vt.PrincipalKey()
	if err != nil {
		return nil, errUnauthorized
	}
	isAdmin := false
	for _, adminScope := range s.opts.AdminScopes {
		if slices.Contains(vt.Scopes, adminScope) {
			isAdmin = true
			break
		}
	}
	p := &principal{
		name:    key,
		admin:   isAdmin,
		dynamic: true,
		scopes:  slices.Clone(vt.Scopes),
	}
	if level == authAdmin && !p.admin {
		return p, errForbidden
	}
	return p, nil
}
