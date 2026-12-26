package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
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
			s.writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "core_authz_unavailable"})
			return false
		}
		if resHeader == "" || coreTokHeader == "" {
			s.writeJSON(w, r, http.StatusForbidden, map[string]string{"error": "resource_binding_required"})
			return false
		}
		// Enforce dual-audience subject/issuer equivalence when both tokens are present.
		if p != nil && p.name != "" && s.opts.CoreTokenVerifier != nil {
			coreClaims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), coreTokHeader)
			if err != nil {
				s.writeJSON(w, r, http.StatusForbidden, map[string]string{"error": "core_token_invalid"})
				return false
			}
			coreKey, err := coreClaims.PrincipalKey()
			if err != nil || coreKey != p.name {
				s.writeJSON(w, r, http.StatusForbidden, map[string]string{"error": "identity_mismatch"})
				return false
			}
		}
		resID, err := strconv.ParseInt(resHeader, 10, 64)
		if err != nil || resID < 1 {
			s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_core_resource_id"})
			return false
		}
		ok, err := s.st.CoreMedia.VerifyConnectionCredentialBinding(r.Context(), resID, credName, secrets.New(coreTokHeader))
		if err != nil {
			s.writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "core_authz_unavailable"})
			return false
		}
		if !ok {
			s.writeJSON(w, r, http.StatusForbidden, map[string]string{"error": "resource_permission_denied"})
			return false
		}
		return true
	}
	if p != nil && p.admin {
		return true
	}
	s.writeJSON(w, r, http.StatusForbidden, map[string]string{"error": "resource_permission_denied"})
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
		s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_credential_name"})
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "credential_broker_unavailable"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxCredentialBodyBytes+1))
	if err != nil || len(raw) > maxCredentialBodyBytes {
		s.writeJSON(w, r, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload_too_large"})
		return
	}
	var req credentialWriteRequest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}

	hasCert := strings.TrimSpace(req.ClientCertPEM) != ""
	hasKey := strings.TrimSpace(req.ClientKeyPEM) != ""
	if hasCert != hasKey {
		s.writeJSON(w, r, http.StatusUnprocessableEntity, map[string]string{"error": "partial_mtls_pair"})
		return
	}
	data := make(map[string]any, 4)
	if key := strings.TrimSpace(req.APIKey); key != "" {
		data["api_key"] = key
	}
	if ca := strings.TrimSpace(req.CustomCAPEM); ca != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(ca)) {
			s.writeJSON(w, r, http.StatusUnprocessableEntity, map[string]string{"error": "invalid_ca_pem"})
			return
		}
		data["custom_ca_pem"] = ca
	}
	if hasCert && hasKey {
		if _, err := tls.X509KeyPair([]byte(req.ClientCertPEM), []byte(req.ClientKeyPEM)); err != nil {
			s.writeJSON(w, r, http.StatusUnprocessableEntity, map[string]string{"error": "invalid_client_keypair"})
			return
		}
		data["client_cert_pem"] = strings.TrimSpace(req.ClientCertPEM)
		data["client_key_pem"] = strings.TrimSpace(req.ClientKeyPEM)
	}
	if len(data) == 0 {
		s.writeJSON(w, r, http.StatusUnprocessableEntity, map[string]string{"error": "empty_credential"})
		return
	}

	version, err := s.st.OpenBaoCredentials.WriteSecret(r.Context(), name, data)
	if err != nil {
		s.writeJSON(w, r, http.StatusBadGateway, map[string]string{"error": "credential_write_failed"})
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
		s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_credential_name"})
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "credential_broker_unavailable"})
		return
	}
	meta, err := s.st.OpenBaoCredentials.ReadMetadata(r.Context(), name)
	if err != nil {
		s.writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "credential_not_found"})
		return
	}
	s.writeJSON(w, r, http.StatusOK, meta)
}

func (s *Server) revokeCredential(w http.ResponseWriter, r *http.Request, p *principal) {
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_credential_name"})
		return
	}
	if !s.authorizeCredentialResource(w, r, p, name) {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "credential_broker_unavailable"})
		return
	}
	var req struct {
		Version int `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || req.Version < 1 {
		s.writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid_version"})
		return
	}
	if err := s.st.OpenBaoCredentials.DestroyVersion(r.Context(), name, req.Version); err != nil {
		s.writeJSON(w, r, http.StatusBadGateway, map[string]string{"error": "credential_revoke_failed"})
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"credential_ref":  "security:" + name,
		"revoked_version": req.Version,
	})
}
