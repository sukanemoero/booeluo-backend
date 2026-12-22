package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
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
	{http.MethodGet, "/v1/capabilities", authNone, false, (*Server).capabilities},
	{http.MethodGet, "/v1/jobs/{id}/execution-snapshot", authClient, false, (*Server).jobExecutionSnapshot},
}

type capabilitiesResponse struct {
	Version          string            `json:"version"`
	Service          string            `json:"service"`
	AuthMode         string            `json:"auth_mode"`
	Capabilities     map[string]bool   `json:"capabilities"`
	Dependencies     map[string]string `json:"dependencies"`
	PendingContracts []string          `json:"pending_contracts"`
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

	resp := capabilitiesResponse{
		Version:  "1",
		Service:  "booeluo-backend",
		AuthMode: authMode,
		Capabilities: map[string]bool{
			"jobs":                      true,
			"uploads":                   s.opts.Uploads.Enabled,
			"ai_runtime":                s.opts.ProvidersEnabled,
			"vector_search":             s.st.Knowledge != nil,
			"knowledge_graph":           s.st.Knowledge != nil,
			"core_execution_snapshots":  s.st.CoreSnapshots != nil,
			"security_oidc":             s.opts.TokenVerifier != nil,
			"security_openbao":          s.opts.PeerReadiness.SecurityOpenBao != nil,
			"legacy_booru_bff":          s.st.Booru != nil,
			"legacy_local_registry":     s.st.AIDrafts != nil,
			"separated_media_ingestion": false,
			"separated_tag_writeback":   false,
		},
		Dependencies: map[string]string{
			"database":         dbStatus,
			"security_oidc":    probeStatus(r.Context(), s.opts.PeerReadiness.SecurityOIDC),
			"security_openbao": probeStatus(r.Context(), s.opts.PeerReadiness.SecurityOpenBao),
			"core":             probeStatus(r.Context(), s.opts.PeerReadiness.Core),
		},
		PendingContracts: []string{
			"backend_api_audience_scopes",
			"bff_to_backend_token_acquisition",
			"async_authorization_revocation_policy",
			"credential_ref_version_mapping",
			"separated_media_ingestion_and_tag_writeback",
			"platform_mesh_topology",
		},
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
	}
	if level == authAdmin && !p.admin {
		return p, errForbidden
	}
	return p, nil
}
