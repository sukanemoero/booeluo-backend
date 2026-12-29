package api

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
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

func (s *Server) authorizeCredentialResource(w http.ResponseWriter, r *http.Request, p *principal, credName string) (int64, bool) {
	resVals := r.Header.Values("X-Core-Resource-Id")
	tokVals := r.Header.Values("X-Core-Bearer-Token")
	if len(resVals) > 1 || len(tokVals) > 1 {
		s.credentialProblem(w, r, http.StatusBadRequest, "duplicate_auth_headers")
		return 0, false
	}
	resHeader := strings.TrimSpace(r.Header.Get("X-Core-Resource-Id"))
	coreTokHeader := strings.TrimSpace(r.Header.Get("X-Core-Bearer-Token"))
	integrated := s.opts.AuthMode == federation.AuthModeIntegrated
	if s.st.CoreMedia != nil || integrated {
		// In integrated mode (or whenever Core is attached), EVERY credential
		// operation must bind to an exact authorized Connection resource AND its
		// authoritative Core-owned credential_ref. Fail closed if Core is missing.
		if s.st.CoreMedia == nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return 0, false
		}
		if resHeader == "" || coreTokHeader == "" {
			s.credentialProblem(w, r, http.StatusForbidden, "resource_binding_required")
			return 0, false
		}
		if integrated && (p == nil || p.name == "" || s.opts.CoreTokenVerifier == nil) {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return 0, false
		}
		// Enforce dual-audience subject/issuer equivalence when both tokens are present.
		if p != nil && p.name != "" && s.opts.CoreTokenVerifier != nil {
			coreClaims, err := s.opts.CoreTokenVerifier.VerifyAccessToken(r.Context(), coreTokHeader)
			if err != nil {
				switch {
				case errors.Is(err, federation.ErrSecurityUnavailable):
					s.credentialProblem(w, r, http.StatusServiceUnavailable, "security_unavailable")
				case errors.Is(err, federation.ErrTokenExpired):
					s.credentialProblem(w, r, http.StatusUnauthorized, "core_token_expired")
				default:
					s.credentialProblem(w, r, http.StatusUnauthorized, "core_token_invalid")
				}
				return 0, false
			}
			coreKey, err := coreClaims.PrincipalKey()
			if err != nil || coreKey != p.name {
				s.credentialProblem(w, r, http.StatusForbidden, "identity_mismatch")
				return 0, false
			}
		}
		resID, err := strconv.ParseInt(resHeader, 10, 64)
		if err != nil || resID < 1 {
			s.credentialProblem(w, r, http.StatusBadRequest, "invalid_core_resource_id")
			return 0, false
		}
		ok, err := s.st.CoreMedia.VerifyConnectionCredentialBinding(r.Context(), resID, credName, secrets.New(coreTokHeader))
		if err != nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "core_authz_unavailable")
			return 0, false
		}
		if !ok {
			s.credentialProblem(w, r, http.StatusForbidden, "resource_permission_denied")
			return 0, false
		}
		return resID, true
	}
	if p != nil && p.admin {
		return 0, true
	}
	s.credentialProblem(w, r, http.StatusForbidden, "resource_permission_denied")
	return 0, false
}

// OpenBaoCredentialBroker exposes strictly write-only, metadata, and version
// destroy operations against OpenBao KV v2. Raw secret values are never
// returned over HTTP.
type OpenBaoCredentialBroker interface {
	WriteSecret(ctx context.Context, name string, data map[string]any) (int, error)
	ReadMetadata(ctx context.Context, name string) (securityclient.SecretMetadata, error)
	DestroyVersion(ctx context.Context, name string, version int) error
}

type openBaoCASWriter interface {
	WriteSecretCAS(ctx context.Context, name string, data map[string]any, cas *int) (int, error)
}

var (
	validCredNameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,96}$`)
	validOpIDRe     = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,96}$`)
)

const maxCredentialBodyBytes = 128 << 10

type credentialWriteRequest struct {
	APIKey          string `json:"api_key,omitempty"`
	CustomCAPEM     string `json:"custom_ca_pem,omitempty"`
	ClientCertPEM   string `json:"client_cert_pem,omitempty"`
	ClientKeyPEM    string `json:"client_key_pem,omitempty"`
	ReplaceBundle   bool   `json:"replace_bundle,omitempty"`
	ExpectedVersion *int   `json:"expected_version,omitempty"`
	OperationID     string `json:"operation_id,omitempty"`
}

func newCredentialOperationID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "credop-" + hex.EncodeToString(b[:])
}

func (s *Server) uploadCredential(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	_, authorized := s.authorizeCredentialResource(w, r, p, name)
	if !authorized {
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

	opID := strings.TrimSpace(req.OperationID)
	if opID == "" {
		opID = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	if opID != "" && !validOpIDRe.MatchString(opID) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_operation_id")
		return
	}
	if opID == "" {
		opID = newCredentialOperationID()
	}

	if req.ExpectedVersion != nil {
		if *req.ExpectedVersion < 0 {
			s.credentialProblem(w, r, http.StatusUnprocessableEntity, "invalid_expected_version")
			return
		}
		if *req.ExpectedVersion > 0 && !req.ReplaceBundle {
			s.credentialProblem(w, r, http.StatusUnprocessableEntity, "bundle_replacement_confirmation_required")
			return
		}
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

	var version int
	if casWriter, ok := s.st.OpenBaoCredentials.(openBaoCASWriter); ok && req.ExpectedVersion != nil {
		version, err = casWriter.WriteSecretCAS(r.Context(), name, data, req.ExpectedVersion)
	} else {
		version, err = s.st.OpenBaoCredentials.WriteSecret(r.Context(), name, data)
	}
	if err != nil {
		s.credentialBrokerProblem(w, r, err, "credential_write_failed", false)
		return
	}
	s.writeJSON(w, r, http.StatusCreated, map[string]any{
		"operation_id":       opID,
		"credential_ref":     "security:" + name,
		"credential_version": version,
		"has_api_key":        data["api_key"] != nil,
		"has_custom_ca":      data["custom_ca_pem"] != nil,
		"has_client_mtls":    hasCert && hasKey,
		"replaced_bundle":    req.ReplaceBundle,
	})
}

func (s *Server) credentialMetadata(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	_, authorized := s.authorizeCredentialResource(w, r, p, name)
	if !authorized {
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
	w.Header().Set("Cache-Control", "no-store")
	name := strings.TrimSpace(r.PathValue("name"))
	if !validCredNameRe.MatchString(name) {
		s.credentialProblem(w, r, http.StatusBadRequest, "invalid_credential_name")
		return
	}
	_, authorized := s.authorizeCredentialResource(w, r, p, name)
	if !authorized {
		return
	}
	if s.st.OpenBaoCredentials == nil {
		s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_broker_unavailable")
		return
	}
	var req struct {
		Version int `json:"version"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || dec.Decode(new(any)) != io.EOF || req.Version < 1 {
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
	case errors.Is(err, federation.ErrCredentialVersionConflict):
		s.credentialProblem(w, r, http.StatusConflict, "credential_version_conflict")
	case metadata && errors.Is(err, federation.ErrSecretVersionMissing):
		s.credentialProblem(w, r, http.StatusNotFound, "credential_not_found")
	default:
		s.credentialProblem(w, r, http.StatusBadGateway, fallback)
	}
}
