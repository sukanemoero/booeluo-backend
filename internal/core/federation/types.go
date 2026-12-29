// Package federation defines the narrow domain contracts, validated types, and
// error semantics shared between Backend and its peer services (Security and
// Core) under the R3 integrated four-service architecture.
//
// Pinned peer contract baselines verified by this package:
//   - booeluo-core:     f73a7716c9021d024eee17ece14d021d39dcf2ab (docs/core/openapi.yml v1.1.0)
//   - booeluo-security: b5a4b44693b4409b721bcfd007b7790fc054bb62 (Keycloak 26.8.4 + OpenBao 2.7.4)
package federation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// Verified peer contract constants (booeluo-security b5a4b446, booeluo-core f73a7716).
const (
	GrantTypeExecutionDelegation = "urn:booeluo:params:oauth:grant-type:execution-delegation"
	SubjectTokenTypeAccessToken  = "urn:ietf:params:oauth:token-type:access_token"

	DefaultExecutionClientID = "core-backend-execution"
	DefaultExecutionAudience = "core-execution"
	DefaultExecutionScope    = "core.registry.execute"

	DefaultSubjectAudience = "core-api"
	DefaultSubjectClientID = "core-api-client"
	DefaultSubjectScope    = "core.execution.delegate"
	DefaultRequiredACR     = "aal2"

	MaxExecutionGrantLifetime = 60 * time.Second
	MaxAPITokenLifetime       = 10 * time.Minute
	MaxJWKSCacheTTL           = 60 * time.Second
	DefaultJWKSRefreshBackoff = 5 * time.Second

	ExecutionSnapshotPath = "/core/v1/execution-snapshot"
	CoreCapabilitiesPath  = "/core/v1/capabilities"
	CoreReadinessPath     = "/core/v1/readiness"

	MaxSnapshotBindings  = 16
	MaxSnapshotRevisions = 34
)

// AuthMode selects Backend API authentication mode.
type AuthMode string

const (
	// AuthModeStandalone uses configured static bearer tokens (legacy/local mode).
	AuthModeStandalone AuthMode = "standalone"
	// AuthModeIntegrated requires verified Security OIDC tokens with Backend
	// audience. Static admin bearer fallback is forbidden in integrated mode.
	AuthModeIntegrated AuthMode = "integrated"
)

// TransportMode selects outbound HTTPS transport to peer services.
type TransportMode string

const (
	// TransportModeNativeTLS connects directly over HTTPS/mTLS using the
	// configured CA trust bundle and workload client certificate.
	TransportModeNativeTLS TransportMode = "native_tls"
	// TransportModeExplicitProxy routes HTTPS traffic strictly through a
	// configured explicit proxy (e.g. Envoy/Kuma egress) with no automatic
	// direct bypass if the proxy is unreachable.
	TransportModeExplicitProxy TransportMode = "explicit_proxy"
)

// Typed domain errors shared across Security, Core, and Execution modules.
var (
	ErrInvalidToken               = errors.New("federation: invalid access token")
	ErrWrongAudience              = errors.New("federation: token audience does not match")
	ErrInsufficientScope          = errors.New("federation: required scope missing")
	ErrInsufficientAssurance      = errors.New("federation: insufficient authentication assurance")
	ErrUnknownKey                 = errors.New("federation: signing key unknown")
	ErrTokenExpired               = errors.New("federation: token expired or not yet valid")
	ErrSecurityUnavailable        = errors.New("federation: security service unavailable")
	ErrCoreUnavailable            = errors.New("federation: core service unavailable")
	ErrUnauthorized               = errors.New("federation: peer rejected credentials")
	ErrForbidden                  = errors.New("federation: peer denied authorization")
	ErrGrantConsumed              = errors.New("federation: execution grant already consumed (409)")
	ErrRevisionOrResourceNotFound = errors.New("federation: active revision or resource not found (404)")
	ErrRevisionChanged            = errors.New("federation: selected strategy revision changed; explicit re-resolution required")
	ErrRedemptionUncertain        = errors.New("federation: execution snapshot redemption outcome uncertain")
	ErrDelegationRequired         = errors.New("federation: valid human delegation token required")
	ErrInvalidSnapshot            = errors.New("federation: invalid execution snapshot payload")
	ErrInvalidCredentialRef       = errors.New("federation: invalid credential reference")
	ErrSecretDenied               = errors.New("federation: secret access denied")
	ErrSecretVersionMissing       = errors.New("federation: pinned secret version missing or destroyed")
	ErrSnapshotAlreadyExists      = errors.New("federation: execution snapshot already persisted for job")
	ErrSnapshotNotFound           = errors.New("federation: execution snapshot not found")
)

var (
	// Core OpenAPI regexes (f73a7716 docs/core/openapi.yml).
	credentialRefRe = regexp.MustCompile(`^security:[a-zA-Z0-9_-]{1,96}$`)
	snapshotIDRe    = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	jobIDRe         = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)
	roleNameRe      = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

// ParseCredentialRef validates Core's opaque credential_ref format
// ("security:<name>") and returns the safe key name without the prefix.
// Any path traversal, whitespace, slash, or unexpected character is rejected.
func ParseCredentialRef(ref string) (string, error) {
	if !credentialRefRe.MatchString(ref) {
		return "", fmt.Errorf("%w: must match ^security:[a-zA-Z0-9_-]{1,96}$", ErrInvalidCredentialRef)
	}
	return strings.TrimPrefix(ref, "security:"), nil
}

// ValidateJobID checks that jobID satisfies Keycloak SPI's strict core_job_id pattern.
func ValidateJobID(jobID string) error {
	if !jobIDRe.MatchString(jobID) {
		return fmt.Errorf("federation: invalid core_job_id %q", jobID)
	}
	return nil
}

// SubjectKey derives a stable, issuer-qualified, printable ASCII principal
// identifier (69 chars, matching ^[!-~]{1,128}$) from an immutable OIDC
// (issuer, subject) tuple. It never conflates subjects across issuers and
// avoids leaking raw usernames or emails into job tables or metrics.
func SubjectKey(issuer, subject string) (string, error) {
	issuer = strings.TrimSpace(issuer)
	subject = strings.TrimSpace(subject)
	if issuer == "" || subject == "" {
		return "", fmt.Errorf("%w: empty issuer or subject", ErrInvalidToken)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(issuer))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(subject))
	return "oidc:" + hex.EncodeToString(h.Sum(nil)), nil
}

// VerifiedToken holds validated claims of an RFC 9068 OIDC access token.
type VerifiedToken struct {
	Issuer         string
	Subject        string
	Audience       string
	ClientID       string
	JTI            string
	Scopes         []string
	ACR            string
	ActorSub       string
	IssuedAt       time.Time
	ExpiresAt      time.Time
	CoreResourceID int64
	CoreRevisionID int64
	CoreJobID      string
}

// HasScope reports whether the token carries the exact OAuth2 scope.
func (t VerifiedToken) HasScope(scope string) bool {
	return slices.Contains(t.Scopes, scope)
}

// PrincipalKey returns the stable Backend job-owner principal key for this token.
func (t VerifiedToken) PrincipalKey() (string, error) {
	return SubjectKey(t.Issuer, t.Subject)
}

// TokenVerifier validates inbound OIDC access tokens against Security JWKS.
type TokenVerifier interface {
	VerifyAccessToken(ctx context.Context, rawToken string) (VerifiedToken, error)
}

// DelegationRequest requests a single-use execution grant from Security's
// Keycloak execution-delegation SPI on behalf of an authenticated human user.
type DelegationRequest struct {
	SubjectToken   secrets.Secret
	CoreResourceID int64
	CoreRevisionID int64
	CoreJobID      string
}

// Validate checks request bounds before calling Security.
func (r DelegationRequest) Validate() error {
	if r.SubjectToken.Empty() {
		return ErrDelegationRequired
	}
	if r.CoreResourceID < 1 {
		return errors.New("federation: core_resource_id must be positive")
	}
	if r.CoreRevisionID < 1 {
		return errors.New("federation: core_revision_id must be positive")
	}
	return ValidateJobID(r.CoreJobID)
}

// ExecutionGrant is a verified short-lived (<=60s) single-use execution grant
// returned by Keycloak's execution-delegation SPI.
type ExecutionGrant struct {
	AccessToken    secrets.Secret
	JTI            string
	Issuer         string
	Subject        string
	Audience       string
	ClientID       string
	Scope          string
	ACR            string
	ActorSub       string
	CoreResourceID int64
	CoreRevisionID int64
	CoreJobID      string
	IssuedAt       time.Time
	ExpiresAt      time.Time
}

// ExecutionDelegator obtains single-use execution grants from Security.
type ExecutionDelegator interface {
	RequestExecutionGrant(ctx context.Context, req DelegationRequest) (ExecutionGrant, error)
}

// SecretMaterial is a resolved provider credential and optional typed TLS
// material bundle from one exact pinned OpenBao KV v2 version. All secret
// values are wrapped in secrets.Secret so they cannot be formatted or logged.
type SecretMaterial struct {
	Ref           string
	Version       int
	Value         secrets.Secret
	CustomCAPEM   secrets.Secret
	ClientCertPEM secrets.Secret
	ClientKeyPEM  secrets.Secret
}

// CredentialResolver resolves ONLY authorized, pinned provider credentials
// from Security (OpenBao native cert auth + scoped KV v2).
type CredentialResolver interface {
	ResolvePinned(ctx context.Context, ref string, pinnedVersion int) (SecretMaterial, error)
}

// CoreCapabilities matches GET /core/v1/capabilities in Core OpenAPI v1.1.0.
type CoreCapabilities struct {
	Version                 string `json:"version"`
	AuthenticationConfigured bool  `json:"authentication_configured"`
	ResourceRegistry        bool   `json:"resource_registry"`
	RegistrySnapshots       bool   `json:"registry_snapshots"`
	ServiceDelegation       bool   `json:"service_delegation"`
	Ingestion               bool   `json:"ingestion"`
	NativeExecutionMedia bool `json:"native_execution_media"`
}

// Parameters matches Core OpenAPI components.schemas.Parameters.
type Parameters struct {
	Temperature     *float64 `json:"temperature,omitempty"`
	TopP            *float64 `json:"top_p,omitempty"`
	MaxOutputTokens *int     `json:"max_output_tokens,omitempty"`
}

// Binding matches Core OpenAPI components.schemas.Binding.
type Binding struct {
	ModelRevisionID int64       `json:"model_revision_id"`
	Role            string      `json:"role"`
	Priority        int         `json:"priority"`
	Required        *bool       `json:"required,omitempty"`
	Overrides       *Parameters `json:"overrides,omitempty"`
}

// EffectiveBinding matches Core OpenAPI ExecutionSnapshot.effective_bindings[].
type EffectiveBinding struct {
	ModelRevisionID     int64       `json:"model_revision_id"`
	Role                string      `json:"role"`
	Priority            int         `json:"priority"`
	Required            *bool       `json:"required,omitempty"`
	Overrides           *Parameters `json:"overrides,omitempty"`
	EffectiveParameters Parameters  `json:"effective_parameters"`
}

// RegistryRevision matches Core OpenAPI ExecutionSnapshot.revisions[].
type RegistryRevision struct {
	ID                int64           `json:"id"`
	ResourceID        int64           `json:"resource_id"`
	Kind              string          `json:"kind"`
	Settings          json.RawMessage `json:"settings"`
	DependencyID      *int64          `json:"dependency_id"`
	Bindings          []Binding       `json:"bindings"`
	CredentialVersion int             `json:"credential_version,omitempty"`
}

// ConnectionSettings holds the verified non-secret settings of a Core connection revision.
type ConnectionSettings struct {
	Protocol          string `json:"protocol"`
	Endpoint          string `json:"endpoint"`
	CredentialRef     string `json:"credential_ref"`
	CredentialVersion int    `json:"credential_version,omitempty"`
}

// StrategySettings holds the verified execution settings of a Core strategy revision.
type StrategySettings struct {
	SemanticsVersion int    `json:"semantics_version"`
	TimeoutSeconds   int    `json:"timeout_seconds"`
	MaxAttempts      int    `json:"max_attempts,omitempty"`
	RetryBackoffMS   int    `json:"retry_backoff_ms,omitempty"`
	MaxConcurrency   int    `json:"max_concurrency,omitempty"`
	BudgetTokens     int    `json:"budget_tokens,omitempty"`
	Selection        string `json:"selection,omitempty"`
}

// ExecutionSnapshot matches Core OpenAPI components.schemas.ExecutionSnapshot
// returned by POST /core/v1/execution-snapshot.
type ExecutionSnapshot struct {
	SchemaVersion      int                `json:"schema_version"`
	StrategyResourceID int64              `json:"strategy_resource_id,omitempty"`
	StrategyRevisionID int64              `json:"strategy_revision_id,omitempty"`
	// Schema 2 introduces a direct Profile root without pretending it is a Strategy.
	RootKind           string             `json:"root_kind,omitempty"`
	RootResourceID     int64              `json:"root_resource_id,omitempty"`
	RootRevisionID     int64              `json:"root_revision_id,omitempty"`
	JobID              string             `json:"job_id"`
	SnapshotID         string             `json:"snapshot_id"`
	Precedence         []string           `json:"precedence"`
	EffectiveBindings  []EffectiveBinding `json:"effective_bindings"`
	Revisions          []RegistryRevision `json:"revisions"`
}

var snapshotRouteSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}(/[a-z0-9][a-z0-9._-]{0,63}){0,3}$`)

// Validate the newly supported routing object at the snapshot trust boundary.
// Never allow arbitrary nested request fields or secret material.
func validSnapshotRouting(value any) bool {
	fields, ok := value.(map[string]any)
	if !ok {
		return false
	}
	for key, raw := range fields {
		switch key {
		case "only":
			slugs, ok := raw.([]any)
			if !ok || len(slugs) < 1 || len(slugs) > 4 {
				return false
			}
			seen := map[string]bool{}
			for _, entry := range slugs {
				slug, ok := entry.(string)
				if !ok || !snapshotRouteSlug.MatchString(slug) || seen[slug] {
					return false
				}
				seen[slug] = true
			}
		case "zdr", "require_parameters":
			if _, ok := raw.(bool); !ok {
				return false
			}
		case "data_collection":
			if raw != "deny" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// RootIdentity normalizes only the supported wire formats. Historical
// strategy snapshots retain schema 1 and their original field names.
func (s ExecutionSnapshot) RootIdentity() (kind string, resourceID, revisionID int64, err error) {
	switch s.SchemaVersion {
	case 1:
		if s.StrategyResourceID > 0 && s.StrategyRevisionID > 0 && s.RootKind == "" && s.RootResourceID == 0 && s.RootRevisionID == 0 {
			return "strategy", s.StrategyResourceID, s.StrategyRevisionID, nil
		}
	case 2:
		if s.RootKind == "profile" && s.RootResourceID > 0 && s.RootRevisionID > 0 && s.StrategyResourceID == 0 && s.StrategyRevisionID == 0 {
			return s.RootKind, s.RootResourceID, s.RootRevisionID, nil
		}
	}
	return "", 0, 0, fmt.Errorf("%w: invalid execution root for schema_version %d", ErrInvalidSnapshot, s.SchemaVersion)
}

// Validate enforces the pinned Core ExecutionSnapshot schema and security
// invariants (HTTPS-only endpoints, valid opaque security: credential_refs,
// no raw secret material embedded in connection settings).
func (s ExecutionSnapshot) Validate() error {
	kind, resourceID, revisionID, rootErr := s.RootIdentity()
	if rootErr != nil {
		return rootErr
	}
	if err := ValidateJobID(s.JobID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSnapshot, err)
	}
	if !snapshotIDRe.MatchString(s.SnapshotID) {
		return fmt.Errorf("%w: invalid snapshot_id %q", ErrInvalidSnapshot, s.SnapshotID)
	}
	if len(s.EffectiveBindings) > MaxSnapshotBindings {
		return fmt.Errorf("%w: too many effective_bindings (%d)", ErrInvalidSnapshot, len(s.EffectiveBindings))
	}
	if len(s.Revisions) == 0 || len(s.Revisions) > MaxSnapshotRevisions {
		return fmt.Errorf("%w: revisions count %d out of bounds [1..%d]", ErrInvalidSnapshot, len(s.Revisions), MaxSnapshotRevisions)
	}
	for _, b := range s.EffectiveBindings {
		if b.ModelRevisionID < 1 || !roleNameRe.MatchString(b.Role) || b.Priority < 0 {
			return fmt.Errorf("%w: invalid effective binding for role %q", ErrInvalidSnapshot, b.Role)
		}
	}
	seenRoot := false
	byID := make(map[int64]RegistryRevision, len(s.Revisions))
	for _, rev := range s.Revisions {
		if _, duplicate := byID[rev.ID]; duplicate {
			return fmt.Errorf("%w: duplicate revision ID", ErrInvalidSnapshot)
		}
		byID[rev.ID] = rev
		if rev.Kind == kind && rev.ResourceID == resourceID && rev.ID == revisionID {
			seenRoot = true
		}
		if rev.ID < 1 || rev.ResourceID < 1 {
			return fmt.Errorf("%w: revision/resource IDs must be positive", ErrInvalidSnapshot)
		}
		switch rev.Kind {
		case "connection":
			if err := ValidateRegistryConnection(rev); err != nil { return err }
		case "model":
			var raw map[string]any
			if err := json.Unmarshal(rev.Settings, &raw); err != nil || raw == nil {
				return fmt.Errorf("%w: invalid model settings JSON", ErrInvalidSnapshot)
			}
			if routing, exists := raw["routing"]; exists && !validSnapshotRouting(routing) {
				return fmt.Errorf("%w: invalid model routing policy", ErrInvalidSnapshot)
			}
		case "profile":
		case "strategy":
			if s.SchemaVersion == 2 {
				return fmt.Errorf("%w: direct profile snapshot must not contain a strategy", ErrInvalidSnapshot)
			}
		default:
			return fmt.Errorf("%w: unknown revision kind %q", ErrInvalidSnapshot, rev.Kind)
		}
	}
	if !seenRoot {
		return fmt.Errorf("%w: snapshot does not contain target %s revision %d/%d", ErrInvalidSnapshot, kind, resourceID, revisionID)
	}
	if s.SchemaVersion == 2 {
		root := byID[revisionID]
		if root.DependencyID != nil || len(root.Bindings) == 0 || len(root.Bindings) != len(s.EffectiveBindings) {
			return fmt.Errorf("%w: invalid direct profile binding graph", ErrInvalidSnapshot)
		}
		// Every effective binding must correspond to a distinct declared
		// binding, and its exact model/connection revisions must be present.
		used := make([]bool, len(root.Bindings))
		reachable := map[int64]bool{revisionID: true}
		for _, effective := range s.EffectiveBindings {
			matched := false
			for i, declared := range root.Bindings {
				if !used[i] && declared.Role == effective.Role && declared.Priority == effective.Priority &&
					declared.ModelRevisionID == effective.ModelRevisionID &&
					bindingRequired(declared.Required) == bindingRequired(effective.Required) {
					used[i], matched = true, true
					break
				}
			}
			model, ok := byID[effective.ModelRevisionID]
			if !matched || !ok || model.Kind != "model" || model.DependencyID == nil {
				return fmt.Errorf("%w: unpinned profile model binding", ErrInvalidSnapshot)
			}
			connection, ok := byID[*model.DependencyID]
			if !ok || connection.Kind != "connection" || connection.DependencyID != nil {
				return fmt.Errorf("%w: unpinned profile connection", ErrInvalidSnapshot)
			}
			reachable[model.ID], reachable[connection.ID] = true, true
		}
		if len(reachable) != len(byID) {
			return fmt.Errorf("%w: unrelated revision in direct profile snapshot", ErrInvalidSnapshot)
		}
	}
	return nil
}

func bindingRequired(value *bool) bool { return value == nil || *value }

// CredentialRefs extracts all unique validated opaque credential references
// present in connection revisions of the snapshot.
func (s ExecutionSnapshot) CredentialRefs() ([]string, error) {
	seen := make(map[string]struct{})
	var refs []string
	for _, rev := range s.Revisions {
		if rev.Kind != "connection" {
			continue
		}
		var cs ConnectionSettings
		if err := json.Unmarshal(rev.Settings, &cs); err != nil {
			return nil, fmt.Errorf("%w: connection settings: %v", ErrInvalidSnapshot, err)
		}
		if cs.Protocol=="http-json" {
			if err:=ValidateRegistryConnection(rev);err!=nil{return nil,err}
			continue
		}
		if _, err := ParseCredentialRef(cs.CredentialRef); err != nil {
			return nil, err
		}
		if _, ok := seen[cs.CredentialRef]; !ok {
			seen[cs.CredentialRef] = struct{}{}
			refs = append(refs, cs.CredentialRef)
		}
	}
	slices.Sort(refs)
	return refs, nil
}

// CredentialVersionPins extracts dynamic credential_version pins emitted by
// Core API v1.2 connection revisions (mapping credential_ref -> version >= 1).
func (s ExecutionSnapshot) CredentialVersionPins() (map[string]int, error) {
	pins := make(map[string]int)
	for _, rev := range s.Revisions {
		if rev.Kind != "connection" {
			continue
		}
		var cs ConnectionSettings
		if err := json.Unmarshal(rev.Settings, &cs); err != nil {
			return nil, fmt.Errorf("%w: connection settings: %v", ErrInvalidSnapshot, err)
		}
		if cs.Protocol=="http-json" {
			if err:=ValidateRegistryConnection(rev);err!=nil{return nil,err}
			continue
		}
		if _, err := ParseCredentialRef(cs.CredentialRef); err != nil {
			return nil, err
		}
		ver := cs.CredentialVersion
		if ver <= 0 {
			ver = rev.CredentialVersion
		}
		if ver > 0 {
			pins[cs.CredentialRef] = ver
		}
	}
	return pins, nil
}

// CoreClient talks to booeluo-core using verified versioned contracts only.
type CoreClient interface {
	RedeemExecutionSnapshot(ctx context.Context, grantToken secrets.Secret) (ExecutionSnapshot, error)
	Capabilities(ctx context.Context) (CoreCapabilities, error)
	Readiness(ctx context.Context) error
}

// RedemptionAttemptState tracks durable audit states for execution-grant
// redemption attempts. HTTP 409 is NEVER treated as a persisted receipt.
type RedemptionAttemptState string

const (
	AttemptPending            RedemptionAttemptState = "pending"
	AttemptSucceeded          RedemptionAttemptState = "succeeded"
	AttemptAmbiguous          RedemptionAttemptState = "ambiguous"
	AttemptReplay409Unverified RedemptionAttemptState = "replay_409_unverified"
	AttemptReconciledExisting RedemptionAttemptState = "reconciled_existing"
	AttemptRevisionChanged    RedemptionAttemptState = "revision_changed"
	AttemptFailed             RedemptionAttemptState = "failed"
)

// StoredSnapshot is the immutable execution snapshot persisted in Backend
// PostgreSQL before execution begins. It contains NO provider secret bytes.
type StoredSnapshot struct {
	JobID            string
	CoreResourceID   int64
	CoreRevisionID   int64
	SnapshotID       string
	SubjectIssuer    string
	SubjectID        string
	GrantJTI         string
	WorkloadIdentity string
	Snapshot         ExecutionSnapshot
	RawJSON          []byte
	CreatedAt        time.Time
}

// RedemptionAttempt is one durable audit entry for a Core redemption attempt.
type RedemptionAttempt struct {
	ID             int64
	JobID          string
	CoreResourceID int64
	CoreRevisionID int64
	GrantJTI       string
	SubjectIssuer  string
	SubjectID      string
	State          RedemptionAttemptState
	SnapshotID     string
	HTTPStatus     int
	ErrorCode      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// SnapshotStore persists immutable Core execution snapshots and redemption
// audit records in Backend PostgreSQL.
type SnapshotStore interface {
	GetSnapshotByJob(ctx context.Context, jobID string) (StoredSnapshot, error)
	RecordAttemptStart(ctx context.Context, attempt RedemptionAttempt) (int64, error)
	CommitSnapshot(ctx context.Context, attemptID int64, snap StoredSnapshot) error
	RecordAttemptOutcome(ctx context.Context, attemptID int64, state RedemptionAttemptState, httpStatus int, errorCode, snapshotID string) error
	ListAttemptsByJob(ctx context.Context, jobID string) ([]RedemptionAttempt, error)
}

// MediaPublicationPort is the narrow internal boundary for future separated
// Backend-to-Core media ingestion and authorized tag writeback.
//
// Core f73a7716 currently enforces its own guarded browser/CSRF direct upload
// (`POST /post/create.json`) and does NOT accept Backend scan attestations.
// Production adapters must not bypass Core publication controls or invent
// unverified endpoints; see docs/peer-contract-proposals.md for proposed
// versioned contracts pending peer coordination.
type MediaPublicationPort interface {
	ContractSupported() bool
	ReadOriginalDigest(ctx context.Context, postID int64) (sha256Hex string, err error)
}

// ValidateRegistryConnection is shared by execution snapshots and read-only
// runtime diagnostics; an editor-valid setting may still lack an adapter.
func ValidateRegistryConnection(rev RegistryRevision) error {
	var raw map[string]any
	if err := json.Unmarshal(rev.Settings, &raw); err != nil {
		return fmt.Errorf("%w: invalid connection settings JSON", ErrInvalidSnapshot)
	}
	for k := range raw {
		switch k {
		case "protocol", "endpoint", "credential_ref", "credential_version",
			"provider", "dialect", "auth", "tls_policy_ref", "endpoint_policy",
			"connect_timeout_seconds", "read_timeout_seconds", "max_request_bytes",
			"capabilities", "enabled", "schema_version", "routing", "zero_data_retention":
		default:
			// Reject unexpected fields such as api_key, secret, password, token.
			return fmt.Errorf("%w: unexpected connection setting key %q", ErrInvalidSnapshot, k)
		}
	}
	if version, exists := raw["schema_version"]; exists && version != float64(1) {
		return fmt.Errorf("%w: unsupported connection schema_version", ErrInvalidSnapshot)
	}
	if zdr, exists := raw["zero_data_retention"]; exists {
		if _, ok := zdr.(bool); !ok {
			return fmt.Errorf("%w: zero_data_retention must be boolean", ErrInvalidSnapshot)
		}
	}
	if policy, exists := raw["endpoint_policy"]; exists && policy != "public" && policy != "private_approved" {
		return fmt.Errorf("%w: invalid endpoint_policy", ErrInvalidSnapshot)
	}
	if routing, exists := raw["routing"]; exists && !validSnapshotRouting(routing) {
		return fmt.Errorf("%w: invalid connection routing policy", ErrInvalidSnapshot)
	}
	var cs ConnectionSettings
	if err := json.Unmarshal(rev.Settings, &cs); err != nil {
		return fmt.Errorf("%w: connection settings: %v", ErrInvalidSnapshot, err)
	}
	if cs.CredentialVersion < 0 || rev.CredentialVersion < 0 {
		return fmt.Errorf("%w: credential_version must be >= 1 when present", ErrInvalidSnapshot)
	}
	if cs.Protocol=="http-json" {
		if raw["endpoint_policy"] == "public" { return fmt.Errorf("%w: loopback HTTP cannot have public endpoint_policy", ErrInvalidSnapshot) }
		u,err:=url.Parse(cs.Endpoint)
		if err!=nil||u.Scheme!="http"||u.Host==""||u.User!=nil||u.RawQuery!=""||u.Fragment!=""||u.ForceQuery||
			(u.Hostname()!="localhost"&&u.Hostname()!="127.0.0.1"&&u.Hostname()!="::1")||cs.CredentialRef!=""||cs.CredentialVersion!=0||rev.CredentialVersion!=0 {
			return fmt.Errorf("%w: HTTP requires an unauthenticated loopback endpoint",ErrInvalidSnapshot)
		}
		for _,k:=range []string{"credential_ref","credential_version","tls_policy_ref"}{if _,exists:=raw[k];exists{return fmt.Errorf("%w: HTTP cannot carry credential or TLS references",ErrInvalidSnapshot)}}
		if a,exists:=raw["auth"];exists&&a!="bearer"{return fmt.Errorf("%w: HTTP cannot use API-key header auth",ErrInvalidSnapshot)}
		return nil
	}
	if cs.Protocol != "https-json" {
		return fmt.Errorf("%w: unsupported connection protocol %q", ErrInvalidSnapshot, cs.Protocol)
	}
	u, err := url.Parse(cs.Endpoint)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" {
		return fmt.Errorf("%w: connection endpoint must be an HTTPS URL", ErrInvalidSnapshot)
	}
	if _, err := ParseCredentialRef(cs.CredentialRef); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSnapshot, err)
	}
	return nil
}
