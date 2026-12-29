package api

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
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
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
)

// CredentialOperationStore persists non-secret credential mutation intents for
// durable idempotency and ambiguous-write reconciliation.
type CredentialOperationStore interface {
	BeginOperation(ctx context.Context, op federation.CredentialOperation) (existing *federation.CredentialOperation, inserted bool, err error)
	CompleteOperation(ctx context.Context, principal, credName, opID string, version int) error
	FailOperation(ctx context.Context, principal, credName, opID string) error
	MarkAmbiguous(ctx context.Context, principal, credName, opID string) error
}

// CredentialFingerprintKeyStore optionally supplies a durable per-database
// 32-byte HMAC key so credential idempotency survives Backend restarts and
// works consistently across API replicas.
type CredentialFingerprintKeyStore interface {
	FingerprintKey(ctx context.Context) ([]byte, error)
}

type memoryCredentialOpStore struct {
	mu  sync.Mutex
	ops map[string]federation.CredentialOperation
}

func newMemoryCredentialOpStore() *memoryCredentialOpStore {
	return &memoryCredentialOpStore{ops: make(map[string]federation.CredentialOperation)}
}

func credOpKey(principal, credName, opID string) string {
	return principal + "\x00" + credName + "\x00" + opID
}

func (m *memoryCredentialOpStore) BeginOperation(_ context.Context, op federation.CredentialOperation) (*federation.CredentialOperation, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := credOpKey(op.Principal, op.CredentialName, op.OperationID)
	if existing, ok := m.ops[k]; ok {
		cp := existing
		return &cp, false, nil
	}
	op.State = "pending"
	m.ops[k] = op
	return nil, true, nil
}

func (m *memoryCredentialOpStore) CompleteOperation(_ context.Context, principal, credName, opID string, version int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := credOpKey(principal, credName, opID)
	if op, ok := m.ops[k]; ok {
		op.State = "committed"
		op.CredentialVersion = version
		m.ops[k] = op
	}
	return nil
}

func (m *memoryCredentialOpStore) FailOperation(_ context.Context, principal, credName, opID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := credOpKey(principal, credName, opID)
	if op, ok := m.ops[k]; ok {
		op.State = "failed"
		m.ops[k] = op
	}
	return nil
}

func (m *memoryCredentialOpStore) MarkAmbiguous(_ context.Context, principal, credName, opID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := credOpKey(principal, credName, opID)
	if op, ok := m.ops[k]; ok {
		op.State = "ambiguous"
		m.ops[k] = op
	}
	return nil
}

var (
	credHMACOnce sync.Once
	credHMACKey  [32]byte
)

func credentialIntentFingerprintWithKey(key []byte, name string, resID int64, expectedVersion int, replaceBundle bool, data map[string]any) string {
	if len(key) == 0 {
		credHMACOnce.Do(func() {
			_, _ = rand.Read(credHMACKey[:])
		})
		key = credHMACKey[:]
	}
	mac := hmac.New(sha256.New, key)
	canonical, _ := json.Marshal(struct {
		Name            string         `json:"n"`
		ResourceID      int64          `json:"r"`
		ExpectedVersion int            `json:"v"`
		ReplaceBundle   bool           `json:"b"`
		Data            map[string]any `json:"d"`
	}{
		Name:            name,
		ResourceID:      resID,
		ExpectedVersion: expectedVersion,
		ReplaceBundle:   replaceBundle,
		Data:            data,
	})
	_, _ = mac.Write(canonical)
	return hex.EncodeToString(mac.Sum(nil))
}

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
	resID, authorized := s.authorizeCredentialResource(w, r, p, name)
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

	integrated := s.opts.AuthMode == federation.AuthModeIntegrated || s.st.CoreMedia != nil
	if integrated && req.ExpectedVersion == nil {
		s.credentialProblem(w, r, http.StatusUnprocessableEntity, "expected_version_required")
		return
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

	// Fail closed BEFORE writing if CAS is requested or required and the broker
	// does not implement check-and-set.
	casWriter, hasCAS := s.st.OpenBaoCredentials.(openBaoCASWriter)
	if (integrated || req.ExpectedVersion != nil) && !hasCAS {
		s.credentialProblem(w, r, http.StatusNotImplemented, "cas_not_supported")
		return
	}

	expectedVer := -1
	if req.ExpectedVersion != nil {
		expectedVer = *req.ExpectedVersion
	}
	principalName := ""
	if p != nil {
		principalName = p.name
	}
	opStore := s.st.CredentialOps
	var fpKey []byte
	if keyStore, ok := opStore.(CredentialFingerprintKeyStore); ok {
		var kerr error
		fpKey, kerr = keyStore.FingerprintKey(r.Context())
		if kerr != nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_op_store_unavailable")
			return
		}
	}
	fingerprint := credentialIntentFingerprintWithKey(fpKey, name, resID, expectedVer, req.ReplaceBundle, data)

	if opStore != nil {
		existing, inserted, err := opStore.BeginOperation(r.Context(), federation.CredentialOperation{
			Principal:         principalName,
			CredentialName:    name,
			OperationID:       opID,
			ResourceID:        resID,
			ExpectedVersion:   expectedVer,
			ReplaceBundle:     req.ReplaceBundle,
			IntentFingerprint: fingerprint,
			HasAPIKey:         data["api_key"] != nil,
			HasCustomCA:       data["custom_ca_pem"] != nil,
			HasClientMTLS:     hasCert && hasKey,
		})
		if err != nil {
			s.credentialProblem(w, r, http.StatusServiceUnavailable, "credential_op_store_unavailable")
			return
		}
		if !inserted && existing != nil {
			if existing.IntentFingerprint != fingerprint ||
				existing.ResourceID != resID ||
				existing.ExpectedVersion != expectedVer ||
				existing.ReplaceBundle != req.ReplaceBundle {
				s.credentialProblem(w, r, http.StatusConflict, "credential_operation_conflict")
				return
			}
			switch existing.State {
			case "committed":
				s.writeJSON(w, r, http.StatusOK, map[string]any{
					"operation_id":       opID,
					"credential_ref":     "security:" + name,
					"credential_version": existing.CredentialVersion,
					"has_api_key":        existing.HasAPIKey,
					"has_custom_ca":      existing.HasCustomCA,
					"has_client_mtls":    existing.HasClientMTLS,
					"replaced_bundle":    existing.ReplaceBundle,
				})
				return
			case "pending", "ambiguous":
				// Never blindly retry an ambiguous or in-flight credential write;
				// operator must inspect metadata and issue a new operation with exact CAS.
				s.credentialProblem(w, r, http.StatusConflict, "credential_operation_ambiguous")
				return
			default:
				s.credentialProblem(w, r, http.StatusConflict, "credential_operation_conflict")
				return
			}
		}
	}

	var version int
	if req.ExpectedVersion != nil {
		version, err = casWriter.WriteSecretCAS(r.Context(), name, data, req.ExpectedVersion)
	} else {
		version, err = s.st.OpenBaoCredentials.WriteSecret(r.Context(), name, data)
	}
	if err != nil {
		if opStore != nil {
			persistCtx, persistCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 2*time.Second)
			defer persistCancel()
			if errors.Is(err, federation.ErrSecretDenied) || errors.Is(err, federation.ErrCredentialVersionConflict) {
				if ferr := opStore.FailOperation(persistCtx, principalName, name, opID); ferr != nil {
					// If we cannot persist the definitive failure state, keep the
					// operation blocked as ambiguous rather than risking blind replay.
					_ = opStore.MarkAmbiguous(persistCtx, principalName, name, opID)
					s.credentialProblem(w, r, http.StatusBadGateway, "credential_write_ambiguous")
					return
				}
			} else {
				_ = opStore.MarkAmbiguous(persistCtx, principalName, name, opID)
				s.credentialProblem(w, r, http.StatusBadGateway, "credential_write_ambiguous")
				return
			}
		}
		s.credentialBrokerProblem(w, r, err, "credential_write_failed", false)
		return
	}
	receiptPersisted := true
	if opStore != nil {
		persistCtx, persistCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 2*time.Second)
		defer persistCancel()
		if cerr := opStore.CompleteOperation(persistCtx, principalName, name, opID, version); cerr != nil {
			// Retry once on transient DB hiccup; if still failing, mark ambiguous
			// so replays cannot duplicate writes and still return the confirmed
			// OpenBao version with an explicit persistence_warning.
			if cerr2 := opStore.CompleteOperation(persistCtx, principalName, name, opID, version); cerr2 != nil {
				receiptPersisted = false
				_ = opStore.MarkAmbiguous(persistCtx, principalName, name, opID)
			}
		}
	}
	resp := map[string]any{
		"operation_id":       opID,
		"credential_ref":     "security:" + name,
		"credential_version": version,
		"has_api_key":        data["api_key"] != nil,
		"has_custom_ca":      data["custom_ca_pem"] != nil,
		"has_client_mtls":    hasCert && hasKey,
		"replaced_bundle":    req.ReplaceBundle,
	}
	if !receiptPersisted {
		resp["receipt_persisted"] = false
	}
	s.writeJSON(w, r, http.StatusCreated, resp)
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
