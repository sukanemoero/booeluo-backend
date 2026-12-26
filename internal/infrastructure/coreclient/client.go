// Package coreclient implements Backend's verified HTTP client for
// booeluo-core (pinned baseline f73a7716c9021d024eee17ece14d021d39dcf2ab,
// docs/core/openapi.yml v1.1.0).
//
// Only verified versioned endpoints are called:
//   - POST /core/v1/execution-snapshot
//   - GET  /core/v1/capabilities
//   - GET  /core/v1/readiness
//
// No unverified or invented endpoints (such as scan-attestation bypasses) are
// implemented.
package coreclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
)

const (
	maxSnapshotBytes     = 256 << 10
	maxCapabilitiesBytes = 32 << 10
	maxErrorBytes        = 16 << 10
)

// Config configures the HTTPS/mTLS client talking to booeluo-core.
type Config struct {
	BaseURL   string
	Transport peertls.Config
}

// Validate enforces strict HTTPS and transport invariants.
func (c Config) Validate() error {
	if _, err := peertls.ValidateHTTPSURL(c.BaseURL); err != nil {
		return fmt.Errorf("coreclient: base_url: %w", err)
	}
	return c.Transport.Validate()
}

// Client implements federation.CoreClient against booeluo-core.
type Client struct {
	baseURL  string
	client   *http.Client
	reloader *peertls.Reloader
}

// New constructs a verified HTTPS/mTLS Core client.
func New(cfg Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	httpClient, reloader, err := peertls.NewHTTPClient(cfg.BaseURL, cfg.Transport)
	if err != nil {
		return nil, err
	}
	return &Client{
		baseURL:  strings.TrimRight(cfg.BaseURL, "/"),
		client:   httpClient,
		reloader: reloader,
	}, nil
}

type coreErrorEnvelope struct {
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
}

func parseCoreErrorCode(body []byte) string {
	var e coreErrorEnvelope
	if err := json.Unmarshal(body, &e); err != nil {
		return ""
	}
	return strings.TrimSpace(e.Error.Code)
}

// RedeemExecutionSnapshot redeems a single-use Security execution grant at
// POST /core/v1/execution-snapshot.
//
// Important contract semantics:
//   - HTTP 409 returns federation.ErrGrantConsumed; it does NOT prove Backend
//     received or stored the snapshot.
//   - Transport timeouts / dropped responses return federation.ErrRedemptionUncertain
//     so callers reconcile durable local state before requesting a fresh grant.
//   - HTTP 404 returns federation.ErrRevisionOrResourceNotFound (e.g. active
//     revision changed, ACL revoked, or resource archived).
func (c *Client) RedeemExecutionSnapshot(ctx context.Context, grantToken secrets.Secret) (federation.ExecutionSnapshot, error) {
	if grantToken.Empty() {
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: empty execution grant", federation.ErrUnauthorized)
	}
	endpoint := c.baseURL + federation.ExecutionSnapshotPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, http.NoBody)
	if err != nil {
		return federation.ExecutionSnapshot{}, err
	}
	req.Header.Set("Authorization", "Bearer "+grantToken.Reveal())
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		// Once the POST may have reached Core, any network/timeout failure
		// leaves the redemption outcome uncertain.
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core redemption transport error: %v", federation.ErrRedemptionUncertain, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
		if err != nil {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: read snapshot body failed", federation.ErrRedemptionUncertain)
		}
		if len(body) > maxSnapshotBytes {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: snapshot response exceeds %d bytes", federation.ErrInvalidSnapshot, maxSnapshotBytes)
		}
		var snap federation.ExecutionSnapshot
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&snap); err != nil {
			return federation.ExecutionSnapshot{}, fmt.Errorf("%w: decode snapshot: %v", federation.ErrInvalidSnapshot, err)
		}
		if err := snap.Validate(); err != nil {
			return federation.ExecutionSnapshot{}, err
		}
		return snap, nil

	case http.StatusConflict:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		if code == "" {
			code = "execution_grant_consumed"
		}
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 409 (%s)", federation.ErrGrantConsumed, code)

	case http.StatusNotFound:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 404 (%s)", federation.ErrRevisionOrResourceNotFound, code)

	case http.StatusUnauthorized:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 401 (%s)", federation.ErrUnauthorized, code)

	case http.StatusUnprocessableEntity:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 422 (%s)", federation.ErrInvalidSnapshot, code)

	case http.StatusServiceUnavailable:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		code := parseCoreErrorCode(body)
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: core 503 (%s)", federation.ErrCoreUnavailable, code)

	default:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
		return federation.ExecutionSnapshot{}, fmt.Errorf("%w: unexpected core HTTP %d", federation.ErrRedemptionUncertain, resp.StatusCode)
	}
}

// Capabilities queries GET /core/v1/capabilities (configured feature flags,
// distinct from dependency readiness).
func (c *Client) Capabilities(ctx context.Context) (federation.CoreCapabilities, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+federation.CoreCapabilitiesPath, nil)
	if err != nil {
		return federation.CoreCapabilities{}, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: core capabilities request failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
		return federation.CoreCapabilities{}, fmt.Errorf("%w: core capabilities HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCapabilitiesBytes+1))
	if err != nil || len(body) > maxCapabilitiesBytes {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: invalid capabilities body", federation.ErrCoreUnavailable)
	}
	var caps federation.CoreCapabilities
	if err := json.Unmarshal(body, &caps); err != nil {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: decode capabilities: %v", federation.ErrCoreUnavailable, err)
	}
	if caps.Version != "1" {
		return federation.CoreCapabilities{}, fmt.Errorf("%w: unsupported core capabilities version %q", federation.ErrCoreUnavailable, caps.Version)
	}
	return caps, nil
}

// Readiness checks GET /core/v1/readiness (Core registry DB reachability).
func (c *Client) Readiness(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+federation.CoreReadinessPath, nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: core readiness unreachable", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBytes))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: core readiness HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	return nil
}

// UnsupportedMediaPublicationAdapter explicitly enforces the legacy pinned Core
// boundary when Core v1.2 media endpoints are not enabled.
type UnsupportedMediaPublicationAdapter struct{}

func (UnsupportedMediaPublicationAdapter) ContractSupported() bool { return false }

func (UnsupportedMediaPublicationAdapter) ReadOriginalDigest(context.Context, int64) (string, error) {
	return "", errors.New("coreclient: separated media ingestion/publication peer contract is pending")
}

// OriginalMedia holds a SHA-256 verified original media response from Core v1.2.
type OriginalMedia struct {
	Bytes       []byte
	SHA256      string
	MD5         string
	ContentType string
	PostID      int64
	PostStatus  string
}

// AdditiveTagRequest is the request payload for POST /core/v1/posts/:post_id/tags/additive.
type AdditiveTagRequest struct {
	IdempotencyKey    string         `json:"idempotency_key"`
	ExpectedTagDigest string         `json:"expected_tag_digest,omitempty"`
	AddTags           []string       `json:"add_tags"`
	Provenance        map[string]any `json:"provenance,omitempty"`
}

// AdditiveTagResponse is the response payload from POST /core/v1/posts/:post_id/tags/additive.
type AdditiveTagResponse struct {
	PostID    int64    `json:"post_id"`
	Tags      []string `json:"tags"`
	Added     []string `json:"added"`
	Skipped   []string `json:"skipped"`
	TagDigest string   `json:"tag_digest"`
	Revision  int      `json:"revision"`
}

// IngestionResponse is the response payload from POST /core/v1/ingestions.
type IngestionResponse struct {
	IngestionID string `json:"ingestion_id"`
	PostID      int64  `json:"post_id"`
	MD5         string `json:"md5"`
	SHA256      string `json:"sha256"`
	FileSize    int64  `json:"file_size"`
	ContentType string `json:"content_type"`
	Status      string `json:"status"`
	PostStatus  string `json:"post_status"`
	Revision    int    `json:"revision"`
}

// ErrTagConflict is returned when Core rejects an additive tag writeback due to
// expected_tag_digest mismatch or idempotency conflict (HTTP 409).
var ErrTagConflict = errors.New("coreclient: tag writeback conflict")

// OpenOriginal fetches GET /core/v1/posts/:post_id/original with a Bearer core-api
// token (scope core.library.read) and verifies the returned SHA-256 digest.
func (c *Client) OpenOriginal(ctx context.Context, postID int64, bearerToken secrets.Secret, maxBytes int64) (OriginalMedia, error) {
	if postID < 1 {
		return OriginalMedia{}, errors.New("coreclient: post_id must be positive")
	}
	if bearerToken.Empty() {
		return OriginalMedia{}, fmt.Errorf("%w: empty bearer token", federation.ErrUnauthorized)
	}
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	endpoint := fmt.Sprintf("%s/core/v1/posts/%d/original", c.baseURL, postID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return OriginalMedia{}, err
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken.Reveal())

	resp, err := c.client.Do(req)
	if err != nil {
		return OriginalMedia{}, fmt.Errorf("%w: core original read failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		if err != nil {
			return OriginalMedia{}, fmt.Errorf("%w: read original media failed", federation.ErrCoreUnavailable)
		}
		if int64(len(data)) > maxBytes {
			return OriginalMedia{}, fmt.Errorf("coreclient: original media exceeds %d bytes", maxBytes)
		}
		sum := sha256.Sum256(data)
		actualSHA := hex.EncodeToString(sum[:])
		headerSHA := strings.TrimSpace(resp.Header.Get("X-Booeluo-SHA256"))
		if headerSHA == "" || !strings.EqualFold(headerSHA, actualSHA) {
			return OriginalMedia{}, fmt.Errorf("coreclient: original media sha256 mismatch (header=%q actual=%q)", headerSHA, actualSHA)
		}
		return OriginalMedia{
			Bytes:       data,
			SHA256:      actualSHA,
			MD5:         strings.TrimSpace(resp.Header.Get("X-Booeluo-MD5")),
			ContentType: strings.TrimSpace(resp.Header.Get("Content-Type")),
			PostID:      postID,
			PostStatus:  strings.TrimSpace(resp.Header.Get("X-Booeluo-Post-Status")),
		}, nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return OriginalMedia{}, fmt.Errorf("%w: core original HTTP %d", federation.ErrUnauthorized, resp.StatusCode)
	case http.StatusNotFound:
		return OriginalMedia{}, fmt.Errorf("%w: post %d original not found", federation.ErrRevisionOrResourceNotFound, postID)
	default:
		return OriginalMedia{}, fmt.Errorf("%w: core original HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
}

// WriteTagsAdditive calls POST /core/v1/posts/:post_id/tags/additive with a
// Bearer core-api token (scope core.library.write). Returns ErrTagConflict on 409.
func (c *Client) WriteTagsAdditive(ctx context.Context, postID int64, bearerToken secrets.Secret, body AdditiveTagRequest) (AdditiveTagResponse, error) {
	if postID < 1 {
		return AdditiveTagResponse{}, errors.New("coreclient: post_id must be positive")
	}
	if bearerToken.Empty() {
		return AdditiveTagResponse{}, fmt.Errorf("%w: empty bearer token", federation.ErrUnauthorized)
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return AdditiveTagResponse{}, err
	}
	endpoint := fmt.Sprintf("%s/core/v1/posts/%d/tags/additive", c.baseURL, postID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return AdditiveTagResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken.Reveal())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return AdditiveTagResponse{}, fmt.Errorf("%w: core additive tag write failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
	if err != nil {
		return AdditiveTagResponse{}, fmt.Errorf("%w: read tag writeback response", federation.ErrCoreUnavailable)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		var out AdditiveTagResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			return AdditiveTagResponse{}, fmt.Errorf("%w: decode tag writeback response: %v", federation.ErrCoreUnavailable, err)
		}
		return out, nil
	case http.StatusConflict:
		return AdditiveTagResponse{}, fmt.Errorf("%w: %s", ErrTagConflict, parseCoreErrorCode(raw))
	case http.StatusUnauthorized, http.StatusForbidden:
		return AdditiveTagResponse{}, fmt.Errorf("%w: core tag writeback HTTP %d", federation.ErrUnauthorized, resp.StatusCode)
	case http.StatusNotFound:
		return AdditiveTagResponse{}, fmt.Errorf("%w: post %d not found", federation.ErrRevisionOrResourceNotFound, postID)
	default:
		return AdditiveTagResponse{}, fmt.Errorf("%w: core tag writeback HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
}

// SubmitIngestion delegates an image upload to Core's mandatory ClamAV/decode
// gate at POST /core/v1/ingestions (never sending scan attestations).
func (c *Client) SubmitIngestion(ctx context.Context, bearerToken secrets.Secret, idempotencyKey, filename string, fileBytes []byte, tags, rating string) (IngestionResponse, error) {
	if bearerToken.Empty() {
		return IngestionResponse{}, fmt.Errorf("%w: empty bearer token", federation.ErrUnauthorized)
	}
	if strings.TrimSpace(idempotencyKey) == "" {
		return IngestionResponse{}, errors.New("coreclient: idempotency_key is required")
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if tags != "" {
		_ = mw.WriteField("tags", tags)
	}
	if rating != "" {
		_ = mw.WriteField("rating", rating)
	}
	part, err := mw.CreateFormFile("file", filename)
	if err != nil {
		return IngestionResponse{}, err
	}
	if _, err := part.Write(fileBytes); err != nil {
		return IngestionResponse{}, err
	}
	if err := mw.Close(); err != nil {
		return IngestionResponse{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/core/v1/ingestions", &buf)
	if err != nil {
		return IngestionResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken.Reveal())
	req.Header.Set("Idempotency-Key", idempotencyKey)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return IngestionResponse{}, fmt.Errorf("%w: core ingestion request failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
	if err != nil {
		return IngestionResponse{}, fmt.Errorf("%w: read ingestion response", federation.ErrCoreUnavailable)
	}
	switch resp.StatusCode {
	case http.StatusCreated, http.StatusOK:
		var out IngestionResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			return IngestionResponse{}, fmt.Errorf("%w: decode ingestion response: %v", federation.ErrCoreUnavailable, err)
		}
		return out, nil
	case http.StatusConflict:
		return IngestionResponse{}, fmt.Errorf("%w: core ingestion 409 (%s)", federation.ErrGrantConsumed, parseCoreErrorCode(raw))
	case http.StatusUnauthorized, http.StatusForbidden:
		return IngestionResponse{}, fmt.Errorf("%w: core ingestion HTTP %d", federation.ErrUnauthorized, resp.StatusCode)
	default:
		return IngestionResponse{}, fmt.Errorf("%w: core ingestion HTTP %d (%s)", federation.ErrCoreUnavailable, resp.StatusCode, parseCoreErrorCode(raw))
	}
}

// AuthzCheckRequest checks authoritative live 'use' permission on Core for a
// persisted job's pinned revisions (without requiring active_revision == pin).
type AuthzCheckRequest struct {
	SubjectIssuer string  `json:"subject_issuer"`
	SubjectID     string  `json:"subject_id"`
	RevisionIDs   []int64 `json:"revision_ids"`
	JobID         string  `json:"job_id"`
}

// AuthzCheckResponse is Core's authoritative revocation check response.
type AuthzCheckResponse struct {
	Authorized bool   `json:"authorized"`
	Reason     string `json:"reason"`
	CheckedAt  string `json:"checked_at"`
	AuthzEpoch int64  `json:"authz_epoch"`
}

// AuthzEvent represents one row from Core's transactional core_authz_outbox.
type AuthzEvent struct {
	ID         int64  `json:"id"`
	EventType  string `json:"event_type"`
	ResourceID *int64 `json:"resource_id,omitempty"`
	UserID     *int64 `json:"user_id,omitempty"`
	GroupID    *int64 `json:"group_id,omitempty"`
	Generation *int64 `json:"generation,omitempty"`
	OccurredAt string `json:"occurred_at"`
}

// CheckExecutionAuthorization calls POST /core/v1/execution-authorization/check.
// Fail closed: any transport error or non-200 status returns an error.
func (c *Client) CheckExecutionAuthorization(ctx context.Context, reqBody AuthzCheckRequest) (AuthzCheckResponse, error) {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return AuthzCheckResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/core/v1/execution-authorization/check", bytes.NewReader(payload))
	if err != nil {
		return AuthzCheckResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return AuthzCheckResponse{}, fmt.Errorf("%w: execution authorization check failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxCapabilitiesBytes+1))
	if err != nil || len(raw) > maxCapabilitiesBytes {
		return AuthzCheckResponse{}, fmt.Errorf("%w: invalid execution authorization body", federation.ErrCoreUnavailable)
	}
	if resp.StatusCode != http.StatusOK {
		return AuthzCheckResponse{}, fmt.Errorf("%w: execution authorization HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	var out AuthzCheckResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return AuthzCheckResponse{}, fmt.Errorf("%w: decode execution authorization: %v", federation.ErrCoreUnavailable, err)
	}
	return out, nil
}

// ListAuthzEvents polls GET /core/v1/authz-events for authorization-change outbox events.
func (c *Client) ListAuthzEvents(ctx context.Context, afterID int64, limit int) ([]AuthzEvent, string, error) {
	if afterID < 0 {
		afterID = 0
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	endpoint := fmt.Sprintf("%s/core/v1/authz-events?after=%d&limit=%d", c.baseURL, afterID, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("%w: authz events request failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
	if err != nil || len(raw) > maxSnapshotBytes {
		return nil, "", fmt.Errorf("%w: invalid authz events body", federation.ErrCoreUnavailable)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("%w: authz events HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	var out struct {
		Items []AuthzEvent `json:"items"`
		Next  string       `json:"next"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, "", fmt.Errorf("%w: decode authz events: %v", federation.ErrCoreUnavailable, err)
	}
	return out.Items, out.Next, nil
}

// VerifyResourceEdit checks GET /core/v1/resources/{id}/effective-permissions
// using the caller's Core bearer token and returns true only if the caller
// currently holds 'edit' on that exact resource. 'manage' does NOT imply
// credential mutation rights.
func (c *Client) VerifyResourceEdit(ctx context.Context, resourceID int64, coreBearer secrets.Secret) (bool, error) {
	if resourceID < 1 || coreBearer.Empty() {
		return false, federation.ErrUnauthorized
	}
	endpoint := fmt.Sprintf("%s/core/v1/resources/%d/effective-permissions", c.baseURL, resourceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+coreBearer.Reveal())
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("%w: core effective permissions check failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("%w: core effective permissions HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	var out struct {
		EffectivePermissions []string `json:"effective_permissions"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxCapabilitiesBytes)).Decode(&out); err != nil {
		return false, fmt.Errorf("%w: decode effective permissions", federation.ErrCoreUnavailable)
	}
	for _, p := range out.EffectivePermissions {
		if p == "edit" {
			return true, nil
		}
	}
	return false, nil
}

// VerifyConnectionCredentialBinding verifies that:
//  1. resourceID is a Core resource of kind "connection",
//  2. the caller holds "edit" on that resource ('manage' alone does not grant
//     credential mutation rights), and
//  3. the authoritative Core-owned credential_ref bound to that connection
//     (including drafts with no active revision) matches "security:<credName>".
func (c *Client) VerifyConnectionCredentialBinding(ctx context.Context, resourceID int64, credName string, coreBearer secrets.Secret) (bool, error) {
	if resourceID < 1 || credName == "" || coreBearer.Empty() {
		return false, federation.ErrUnauthorized
	}
	hasEdit, err := c.VerifyResourceEdit(ctx, resourceID, coreBearer)
	if err != nil || !hasEdit {
		return false, err
	}

	resURL := fmt.Sprintf("%s/core/v1/resources/%d", c.baseURL, resourceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, resURL, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+coreBearer.Reveal())
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("%w: core resource lookup failed", federation.ErrCoreUnavailable)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("%w: core resource HTTP %d", federation.ErrCoreUnavailable, resp.StatusCode)
	}
	var res struct {
		Kind             string `json:"kind"`
		CredentialRef    string `json:"credential_ref"`
		ActiveRevisionID *int64 `json:"active_revision_id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxCapabilitiesBytes)).Decode(&res); err != nil {
		return false, fmt.Errorf("%w: decode resource summary", federation.ErrCoreUnavailable)
	}
	if res.Kind != "connection" {
		return false, nil
	}
	wantRef := "security:" + credName
	if res.CredentialRef != "" {
		return res.CredentialRef == wantRef, nil
	}
	// Fail closed for drafts or connections without an authoritative Core-owned
	// credential_ref binding. Never return true just because active_revision_id is nil.
	if res.ActiveRevisionID == nil || *res.ActiveRevisionID < 1 {
		return false, nil
	}

	revURL := fmt.Sprintf("%s/core/v1/resources/%d/revisions/%d?view=editor", c.baseURL, resourceID, *res.ActiveRevisionID)
	revReq, err := http.NewRequestWithContext(ctx, http.MethodGet, revURL, nil)
	if err != nil {
		return false, err
	}
	revReq.Header.Set("Authorization", "Bearer "+coreBearer.Reveal())
	revReq.Header.Set("Accept", "application/json")
	revResp, err := c.client.Do(revReq)
	if err != nil {
		return false, fmt.Errorf("%w: core revision lookup failed", federation.ErrCoreUnavailable)
	}
	defer revResp.Body.Close()
	if revResp.StatusCode == http.StatusUnauthorized || revResp.StatusCode == http.StatusForbidden || revResp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if revResp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("%w: core revision HTTP %d", federation.ErrCoreUnavailable, revResp.StatusCode)
	}
	var rev struct {
		Settings map[string]any `json:"settings"`
	}
	if err := json.NewDecoder(io.LimitReader(revResp.Body, maxSnapshotBytes)).Decode(&rev); err != nil {
		return false, fmt.Errorf("%w: decode revision editor projection", federation.ErrCoreUnavailable)
	}
	boundRef, _ := rev.Settings["credential_ref"].(string)
	return boundRef == wantRef, nil
}
