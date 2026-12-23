package execution

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
)

// SnapshotCredentialResolver resolves provider credentials for a job strictly
// from its persisted 0048/0049 Core execution snapshot and OpenBao KVv2
// ?version=<N> using the snapshot's dynamic credential_version (no static
// pinned_versions fallback in integrated mode).
type SnapshotCredentialResolver struct {
	store federation.SnapshotStore
	creds federation.CredentialResolver
}

// NewSnapshotCredentialResolver builds a worker-side credential resolver.
func NewSnapshotCredentialResolver(store federation.SnapshotStore, creds federation.CredentialResolver) (*SnapshotCredentialResolver, error) {
	if store == nil {
		return nil, errors.New("execution: snapshot store is required")
	}
	if creds == nil {
		return nil, errors.New("execution: credential resolver is required")
	}
	return &SnapshotCredentialResolver{store: store, creds: creds}, nil
}

// ResolveForJob loads the persisted execution snapshot for jobID, reads
// credential_version from each connection revision, and fetches exact KVv2
// versions from OpenBao without relying on static pinned_versions.
func (r *SnapshotCredentialResolver) ResolveForJob(ctx context.Context, jobID string) (map[string]federation.SecretMaterial, error) {
	snap, err := r.store.GetSnapshotByJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	refs, err := snap.Snapshot.CredentialRefs()
	if err != nil {
		return nil, err
	}
	pins, err := snap.Snapshot.CredentialVersionPins()
	if err != nil {
		return nil, err
	}
	out := make(map[string]federation.SecretMaterial, len(refs))
	for _, ref := range refs {
		ver := pins[ref]
		if ver <= 0 {
			return nil, fmt.Errorf("%w: persisted snapshot for job %q lacks credential_version for %q",
				federation.ErrSecretVersionMissing, jobID, ref)
		}
		mat, err := r.creds.ResolvePinned(ctx, ref, ver)
		if err != nil {
			return nil, err
		}
		out[ref] = mat
	}
	return out, nil
}

// OriginalReader is the narrow Core v1.2 original-media read surface.
type OriginalReader interface {
	OpenOriginal(ctx context.Context, postID int64, bearerToken secrets.Secret, maxBytes int64) (coreclient.OriginalMedia, error)
}

// AssetInput matches embedding.Input for reading verified asset bytes.
type AssetInput interface {
	Read(ctx context.Context, c jobs.AssetContent) ([]byte, error)
}

// CoreOriginalInput wraps a local fixture/staging AssetInput so Core-backed
// assets (SourceKey "core:post:<id>") are fetched from Core v1.2
// GET /core/v1/posts/:id/original with strict X-Booeluo-SHA256 verification.
type CoreOriginalInput struct {
	Fallback AssetInput
	Core     OriginalReader
	Token    func(ctx context.Context) (secrets.Secret, error)
	MaxBytes int64
}

// CorePostSourceKeyPrefix identifies assets whose authoritative original bytes
// live in Core v1.2.
const CorePostSourceKeyPrefix = "core:post:"

// Read implements embedding.Input.
func (i *CoreOriginalInput) Read(ctx context.Context, c jobs.AssetContent) ([]byte, error) {
	if strings.HasPrefix(c.StorageRef, CorePostSourceKeyPrefix) {
		if i.Core == nil || i.Token == nil {
			return nil, fmt.Errorf("%w: core original reader not configured", jobs.ErrInputUnavailable)
		}
		rawID := strings.TrimPrefix(c.StorageRef, CorePostSourceKeyPrefix)
		postID, err := strconv.ParseInt(rawID, 10, 64)
		if err != nil || postID < 1 {
			return nil, fmt.Errorf("%w: invalid core post storage ref %q", jobs.ErrInvalidArgument, c.StorageRef)
		}
		tok, err := i.Token(ctx)
		if err != nil || tok.Empty() {
			return nil, fmt.Errorf("%w: missing core bearer token", jobs.ErrInputUnavailable)
		}
		orig, err := i.Core.OpenOriginal(ctx, postID, tok, i.MaxBytes)
		if err != nil {
			switch {
			case errors.Is(err, federation.ErrRevisionOrResourceNotFound):
				return nil, fmt.Errorf("%w: %v", jobs.ErrNotFound, err)
			case strings.Contains(err.Error(), "sha256 mismatch"):
				return nil, fmt.Errorf("%w: %v", jobs.ErrInputMismatch, err)
			case strings.Contains(err.Error(), "exceeds"):
				return nil, fmt.Errorf("%w: %v", jobs.ErrInputTooLarge, err)
			default:
				return nil, fmt.Errorf("%w: %v", jobs.ErrInputUnavailable, err)
			}
		}
		var zeroSHA [32]byte
		if c.SHA256 != zeroSHA {
			wantHex := hex.EncodeToString(c.SHA256[:])
			if !strings.EqualFold(wantHex, orig.SHA256) {
				return nil, fmt.Errorf("%w: core original sha256 %s != asset revision %s",
					jobs.ErrInputMismatch, orig.SHA256, wantHex)
			}
		}
		return orig.Bytes, nil
	}
	if i.Fallback == nil {
		return nil, fmt.Errorf("%w: no fallback input reader", jobs.ErrInputUnavailable)
	}
	return i.Fallback.Read(ctx, c)
}
