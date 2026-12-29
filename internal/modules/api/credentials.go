package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

func (s *Server) authorizeCredentialResource(w http.ResponseWriter, r *http.Request, p *principal, credName string) bool {
	resHeader := strings.TrimSpace(r.Header.Get("X-Core-Resource-Id"))
	coreTokHeader := strings.TrimSpace(r.Header.Get("X-Core-Bearer-Token"))
	integrated := s.opts.AuthMode == federation.AuthModeIntegrated
	if s.st.CoreMedia != nil || integrated {
		// In integrated mode (or whenever Core is attached), EVERY credential
		// operation must bind to an exact authorized Connection resource AND its
		// authoritative Core-owned credential_ref. Fail closed if Core is missing.
		if s.st.CoreMedia == nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return false
		}
		if resHeader == "" || coreTokHeader == "" {
			s.credentialProblem(w, r, http.StatusForbidden, "resource_binding_required")
			return false
		}
		if integrated && (p == nil || p.name == "" || s.opts.CoreTokenVerifier == nil) {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return false
		}
		// Enforce dual-audience subject/issuer equivalence when both tokens are present.
		if p != nil && p.name != "" && s.opts.CoreTokenVerifier != nil {
			coreClaims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), coreTokHeader)
			if err != nil {
				s.credentialProblem(w, r, http.StatusForbidden, "core_token_invalid")
				return false
			}
			coreKey, err := coreClaims.PrincipalKey()
			if err != nil || coreKey != p.name {
				s.credentialProblem(w, r, http.StatusForbidden, "identity_mismatch")
				return false
			}
		}
		resID, err := strconv.ParseInt(resHeader, 10, 64)
		if err != nil || resID < 1 {
			s.credentialProblem(w, r, http.StatusBadRequest, "invalid_core_resource_id")
			return false
		}
		ok, err := s.st.CoreMedia.VerifyConnectionCredentialBinding(r.Context(), resID, credName, secrets.New(coreTokHeader))
		if err != nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return false
		}
		if !ok {
			s.credentialProblem(w, r, http.StatusForbidden, "resource_permission_denied")
			return false
		}
		return true
	}
	if p != nil && p.admin {
		return true
	}
	s.credentialProblem(w, r, http.StatusForbidden, "resource_permission_denied")
	return false
}

// OpenBaoCredentialBroker exposes strictly write-only, metadata, and version
// destroy operations against OpenBao KV v2. Raw secret values are never
// returned over HTTP.
type OpenBaoCredentialBroker interface {
	WriteSecret(ctx context.Context, name string, data map[string]any) (int, error)
	ReadMetadata(ctx context.Context, name string) (securityclient.SecretMetadata, error)
	DestroyVersion(ctx context.Context, name string, version int) error
}

var validCredNameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

const maxCredentialBodyBytes = 128 << 10

type credentialWriteRequest struct {
	APIKey        string `json:"api_key,omitempty"`
	CustomCAPEM   string `json:"custom_ca_pem,omitempty"`
	ClientCertPEM string `json:"client_cert_pem,omitempty"`
	ClientKeyPEM  string `json:"client_key_pem,omitempty"`
}

func (s *Server) uploadCredential(w http.ResponseWriter, r *http.Request, p *principal) {
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_broker_unavailable")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxCredentialBodyBytes+1))
	if err != nil || len(raw) > maxCredentialBodyBytes {
		s.credentialProblem(w, r, http.StatusRequestEntityTooLarge, "payload_too_large")
		return
	}
	var req credentialWriteRequest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || dec.Decode(new(any)) != io.EOF {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_request")
		return
	}

	hasCert := strings.TrimSpace(req.ClientCertPEM) != ""
	hasKey := strings.TrimSpace(req.ClientKeyPEM) != ""
	if hasCert != hasKey {
		s.credentialProblem(w, r, http.StatusUnprocessableEntity, "partial_mtls_pair")
		return
	}
	data := make(map[string]any, 4)
	if key := strings.TrimSpace(req.APIKey); key != "" {
		data["api_key"] = key
	}
	if ca := strings.TrimSpace(req.CustomCAPEM); ca != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(ca)) {
			s.credentialProblem(w, r, http.StatusUnprocessableEntity, "invalid_ca_pem")
			return
		}
		data["custom_ca_pem"] = ca
	}
	if hasCert && hasKey {
		if _, err := tls.X509KeyPair([]byte(req.ClientCertPEM), []byte(req.ClientKeyPEM)); err != nil {
			s.credentialProblem(w, r, http.StatusUnprocessableEntity, "invalid_client_keypair")
			return
		}
		data["client_cert_pem"] = strings.TrimSpace(req.ClientCertPEM)
		data["client_key_pem"] = strings.TrimSpace(req.ClientKeyPEM)
	}
	if len(data) == 0 {
		s.credentialProblem(w, r, http.StatusUnprocessableEntity, "empty_credential")
		return
	}

	version, err := s.st.OpenBaoCredentials.WriteSecret(r.Context(), name, data)
	if err != nil {
		s.credentialBrokerProblem(w, r, err, "credential_write_failed", false)
		return
	}
	s.writeJSON(w, r, http.StatusCreated, map[string]any{
		"credential_ref":     "security:" + name,
		"credential_version": version,
		"has_api_key":        data["api_key"] != nil,
		"has_custom_ca":      data["custom_ca_pem"] != nil,
		"has_client_mtls":    hasCert && hasKey,
	})
}

func (s *Server) credentialMetadata(w http.ResponseWriter, r *http.Request, p *principal) {
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_broker_unavailable")
		return
	}
	meta, err := s.st.OpenBaoCredentials.ReadMetadata(r.Context(), name)
	if err != nil {
		s.credentialBrokerProblem(w, r, err, "credential_metadata_unavailable", true)
		return
	}
	s.writeJSON(w, r, http.StatusOK, meta)
}

func (s *Server) revokeCredential(w http.ResponseWriter, r *http.Request, p *principal) {
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_broker_unavailable")
		return
	}
	var req struct {
		Version int `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || req.Version < 1 {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_version")
		return
	}
	if err := s.st.OpenBaoCredentials.DestroyVersion(r.Context(), name, req.Version); err != nil {
		s.credentialBrokerProblem(w, r, err, "credential_revoke_failed", false)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"credential_ref":  "security:" + name,
		"revoked_version": req.Version,
	})
}

// Return bounded machine codes, never OpenBao response bodies or credential data.
func (s *Server) credentialProblem(w http.ResponseWriter, r *http.Request, status int, code string) {
	w.Header().Set("Cache-Control", "no-store")
	s.writeJSON(w, r, status, map[string]any{"error": map[string]string{"code": code}})
}

func (s *Server) credentialBrokerProblem(w http.ResponseWriter, r *http.Request, err error, fallback string, metadata bool) {
	switch {
	case errors.Is(err, federation.ErrSecretDenied):
		s.credentialProblem(w, r, http.StatusForbidden, "credential_policy_denied")
	case metadata && errors.Is(err, federation.ErrSecretVersionMissing):
		s.credentialProblem(w, r, http.StatusNotFound, "credential_not_found")
	default:
		s.credentialProblem(w, r, http.StatusBadGateway, fallback)
	}
}
