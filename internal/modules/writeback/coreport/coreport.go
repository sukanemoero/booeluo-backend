// Package coreport adapts Core API v1.2 additive tag writeback
// (POST /core/v1/posts/:id/tags/additive) to the writeback.Booru port.
//
// Core v1.2 writeback is strictly additive and enforces expected_tag_digest
// CAS + idempotency_key. HTTP 409 conflicts map to writeback.ErrPreconditionFailed
// so human tag edits are never overwritten.
package coreport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

// AdditiveWriter is the narrow Core v1.2 client surface used by Core.
type AdditiveWriter interface {
	WriteTagsAdditive(ctx context.Context, postID int64, bearerToken secrets.Secret, body coreclient.AdditiveTagRequest) (coreclient.AdditiveTagResponse, error)
}

// TokenProvider returns a short-lived core-api Bearer token scoped for core.library.write.
type TokenProvider func(ctx context.Context) (secrets.Secret, error)

// Core implements writeback.Booru against Core API v1.2 additive tag writeback.
type Core struct {
	InstanceName string
	Client       AdditiveWriter
	Token        TokenProvider
	ReadPostFn   func(ctx context.Context, postID int64) (writeback.PostState, error)
}

var _ writeback.Booru = (*Core)(nil)

// Instance implements writeback.Booru.
func (c *Core) Instance() string {
	if c.InstanceName != "" {
		return c.InstanceName
	}
	return "core-v1.2"
}

// CanonicalTagDigest computes the deterministic sha256:<hex> tag digest over
// sorted unique tags matching Core v1.2's expected_tag_digest contract.
func CanonicalTagDigest(tags []string) string {
	cleaned := make([]string, 0, len(tags))
	seen := make(map[string]struct{}, len(tags))
	for _, t := range tags {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			cleaned = append(cleaned, t)
		}
	}
	sort.Strings(cleaned)
	sum := sha256.Sum256([]byte(strings.Join(cleaned, " ")))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ReadPost implements writeback.Booru.
func (c *Core) ReadPost(ctx context.Context, postID int64) (writeback.PostState, error) {
	if c.ReadPostFn != nil {
		return c.ReadPostFn(ctx, postID)
	}
	return writeback.PostState{}, fmt.Errorf("%w: core post reader not configured", writeback.ErrUnavailable)
}

// AddTags implements writeback.Booru via POST /core/v1/posts/:id/tags/additive.
func (c *Core) AddTags(ctx context.Context, postID int64, tags, expected []string) error {
	if c.Client == nil || c.Token == nil {
		return fmt.Errorf("%w: core writeback client not configured", writeback.ErrUnavailable)
	}
	tok, err := c.Token(ctx)
	if err != nil || tok.Empty() {
		return fmt.Errorf("%w: missing core writeback bearer token", writeback.ErrUnauthorized)
	}
	digest := ""
	if expected != nil {
		digest = CanonicalTagDigest(expected)
	}
	sortedTags := append([]string(nil), tags...)
	sort.Strings(sortedTags)
	idemSum := sha256.Sum256([]byte(fmt.Sprintf("post:%d|exp:%s|add:%s", postID, digest, strings.Join(sortedTags, " "))))
	idemKey := "wb-" + hex.EncodeToString(idemSum[:16])

	_, err = c.Client.WriteTagsAdditive(ctx, postID, tok, coreclient.AdditiveTagRequest{
		IdempotencyKey:    idemKey,
		ExpectedTagDigest: digest,
		AddTags:           sortedTags,
		Provenance: map[string]any{
			"source": "booeluo-backend-writeback",
		},
	})
	return mapError(err)
}

// RemoveTags implements writeback.Booru. Core v1.2 writeback is strictly additive
// so human tags are never removed by automated writeback.
func (c *Core) RemoveTags(_ context.Context, _ int64, _, _ []string) error {
	return fmt.Errorf("%w: core v1.2 tag writeback is strictly additive", writeback.ErrRejected)
}

// GuardCapability implements writeback.Booru. Core v1.2 always enforces
// expected_tag_digest CAS + idempotency_key.
func (c *Core) GuardCapability(_ context.Context) (int, error) {
	if c.Client == nil {
		return 0, fmt.Errorf("%w: core client not configured", writeback.ErrUnavailable)
	}
	return 2, nil
}

// VerifyPrecondition actively verifies that Core rejects a deliberately
// mismatching expected_tag_digest with HTTP 409 (ErrTagConflict).
func (c *Core) VerifyPrecondition(ctx context.Context, postID int64) error {
	if c.Client == nil || c.Token == nil {
		return fmt.Errorf("%w: core client not configured", writeback.ErrUnavailable)
	}
	tok, err := c.Token(ctx)
	if err != nil || tok.Empty() {
		return fmt.Errorf("%w: missing core writeback bearer token", writeback.ErrUnauthorized)
	}
	_, err = c.Client.WriteTagsAdditive(ctx, postID, tok, coreclient.AdditiveTagRequest{
		IdempotencyKey:    fmt.Sprintf("wb-probe-%d", postID),
		ExpectedTagDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000",
		AddTags:           []string{"__booeluo_probe__"},
	})
	if errors.Is(err, coreclient.ErrTagConflict) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("%w: core accepted mismatching expected_tag_digest", writeback.ErrUnavailable)
	}
	return mapError(err)
}

func mapError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, coreclient.ErrTagConflict):
		return fmt.Errorf("%w: %w", writeback.ErrPreconditionFailed, err)
	case errors.Is(err, federation.ErrUnauthorized):
		return fmt.Errorf("%w: %w", writeback.ErrUnauthorized, err)
	case errors.Is(err, federation.ErrRevisionOrResourceNotFound):
		return fmt.Errorf("%w: %w", writeback.ErrPostNotFound, err)
	default:
		return fmt.Errorf("%w: %w", writeback.ErrAmbiguous, err)
	}
}
