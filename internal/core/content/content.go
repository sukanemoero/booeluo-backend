// Package content defines the identities collection processing binds to
// (S1): the verified stored content revision of a Booru image, versioned
// preprocessing profiles and the derived artifacts (whole-image inputs,
// detector inputs, region crops, tiles, OCR inputs) made from it.
//
// Rules:
//   - Collection AI and attributes only ever read a RevisionRef: an asset
//     revision whose storage record is verified "stored". Its content digest
//     is the stored digest (asset_storage.stored_sha256), which may differ
//     from the uploaded digest when the Booru transformed the file. Every
//     derived row repeats that digest and the database binds it to the
//     storage record (foreign key on asset_id, asset_revision,
//     stored_sha256), so a result can never be attributed to other bytes.
//   - Results are additionally fenced by the asset generation at commit
//     time (jobs.ErrInputInvalidated), exactly like P0/P1 steps.
//   - Preprocess profiles and artifacts are immutable; a changed algorithm
//     or parameter is a new profile ID. An artifact's identity is its
//     source revision, profile, region key and transform digest.
//   - A synthetic crop (fixed rectangle used to exercise transport) is
//     marked Synthetic and is never presented as a detector result.
//
// The package has no infrastructure dependency.
package content

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// RevisionRef identifies the verified stored bytes of one asset revision.
type RevisionRef struct {
	AssetID  string
	Revision int
	// Generation is the asset generation the reader observed; commits are
	// fenced against the current generation.
	Generation int64
	// StoredSHA256 is the digest of the bytes read back from the Booru.
	StoredSHA256 [32]byte
}

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidUUID reports whether s is a canonical lowercase UUID.
func ValidUUID(s string) bool { return uuidRe.MatchString(s) }

// Validate checks the reference.
func (r RevisionRef) Validate() error {
	switch {
	case !ValidUUID(r.AssetID):
		return fmt.Errorf("%w: revision ref: asset id must be a lowercase UUID", jobs.ErrInvalidArgument)
	case r.Revision < 1:
		return fmt.Errorf("%w: revision ref: revision must be positive", jobs.ErrInvalidArgument)
	case r.Generation < 1:
		return fmt.Errorf("%w: revision ref: generation must be positive", jobs.ErrInvalidArgument)
	case r.StoredSHA256 == [32]byte{}:
		return fmt.Errorf("%w: revision ref: stored digest is missing", jobs.ErrInvalidArgument)
	}
	return nil
}

// PreprocessKind is what a preprocessing profile produces.
type PreprocessKind string

// Preprocess kinds.
const (
	KindWhole         PreprocessKind = "whole"
	KindDetectorInput PreprocessKind = "detector_input"
	KindRegionCrop    PreprocessKind = "region_crop"
	KindTile          PreprocessKind = "tile"
	KindOCRInput      PreprocessKind = "ocr_input"
)

// Valid reports whether k is known.
func (k PreprocessKind) Valid() bool {
	switch k {
	case KindWhole, KindDetectorInput, KindRegionCrop, KindTile, KindOCRInput:
		return true
	}
	return false
}

// Bounds.
const (
	MaxParamsBytes    = 8 << 10
	MaxImageDimension = 65535
)

var (
	idRe      = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	versionRe = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)
	keyRe     = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
)

// ValidID reports whether s is a valid profile/space-style identifier.
func ValidID(s string) bool { return idRe.MatchString(s) }

// ValidVersion reports whether s is a valid algorithm/policy version.
func ValidVersion(s string) bool { return versionRe.MatchString(s) }

// PreprocessProfile is an immutable, versioned preprocessing recipe. Params
// holds bounded recipe parameters (target long edge, padding ratio, tile
// size, output encoding); different models may use different profiles.
type PreprocessProfile struct {
	ID               string
	Kind             PreprocessKind
	AlgorithmVersion string
	// Params is a JSON object (canonical: compact, sorted keys).
	Params json.RawMessage
}

// Validate checks the profile.
func (p PreprocessProfile) Validate() error {
	if !idRe.MatchString(p.ID) {
		return fmt.Errorf("%w: preprocess profile id %q is invalid", jobs.ErrInvalidArgument, p.ID)
	}
	if !p.Kind.Valid() {
		return fmt.Errorf("%w: preprocess kind %q is unknown", jobs.ErrInvalidArgument, p.Kind)
	}
	if !versionRe.MatchString(p.AlgorithmVersion) {
		return fmt.Errorf("%w: preprocess algorithm version is invalid", jobs.ErrInvalidArgument)
	}
	return ValidObject(p.Params, MaxParamsBytes, "preprocess params")
}

// Fingerprint hashes the full immutable identity.
func (p PreprocessProfile) Fingerprint() [32]byte {
	return jobs.RequestHash("preprocess_profile.v1", p.ID, string(p.Kind), p.AlgorithmVersion, string(p.Params))
}

// Rect is a rectangle in oriented source pixel coordinates.
type Rect struct {
	X, Y, W, H int
}

// Transform records how a derivative was produced from the oriented source
// so coordinates can be mapped back (regions, detections).
type Transform struct {
	// SourceWidth and SourceHeight are the stored image's dimensions after
	// applying ExifOrientation (1..8; 1 = none).
	SourceWidth, SourceHeight int
	ExifOrientation           int
	// Crop is the source rectangle used (nil: whole image).
	Crop *Rect
	// PaddingPx is the padding added around Crop, in source pixels.
	PaddingPx int
	// OutputWidth and OutputHeight are the derivative's dimensions.
	OutputWidth, OutputHeight int
}

// Validate checks the transform's internal consistency.
func (t Transform) Validate() error {
	bad := func(why string) error { return fmt.Errorf("%w: transform: %s", jobs.ErrInvalidArgument, why) }
	if !inDim(t.SourceWidth) || !inDim(t.SourceHeight) || !inDim(t.OutputWidth) || !inDim(t.OutputHeight) {
		return bad(fmt.Sprintf("dimensions must be 1..%d", MaxImageDimension))
	}
	if t.ExifOrientation < 1 || t.ExifOrientation > 8 {
		return bad("exif orientation must be 1..8")
	}
	if t.PaddingPx < 0 || t.PaddingPx > MaxImageDimension {
		return bad("padding out of range")
	}
	if c := t.Crop; c != nil {
		if c.X < 0 || c.Y < 0 || c.W < 1 || c.H < 1 || c.X+c.W > t.SourceWidth || c.Y+c.H > t.SourceHeight {
			return bad("crop must lie within the oriented source")
		}
	} else if t.PaddingPx != 0 {
		return bad("padding requires a crop")
	}
	return nil
}

// Digest is a canonical hash of the transform.
func (t Transform) Digest() [32]byte {
	h := sha256.New()
	h.Write([]byte("transform.v1"))
	crop := Rect{}
	hasCrop := int64(0)
	if t.Crop != nil {
		crop, hasCrop = *t.Crop, 1
	}
	for _, v := range []int64{int64(t.SourceWidth), int64(t.SourceHeight), int64(t.ExifOrientation), hasCrop,
		int64(crop.X), int64(crop.Y), int64(crop.W), int64(crop.H), int64(t.PaddingPx),
		int64(t.OutputWidth), int64(t.OutputHeight)} {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		h.Write(b[:])
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// Artifact is a derived image made from a verified stored revision.
type Artifact struct {
	ID                string
	Source            RevisionRef
	PreprocessProfile string
	// RegionKey distinguishes regions/tiles of the same profile ("" for a
	// whole-image derivative).
	RegionKey string
	Transform Transform
	// Synthetic marks a fixed, non-detected crop used for transport tests.
	Synthetic  bool
	MediaType  string
	SHA256     [32]byte
	Size       int64
	StorageRef string
}

// Validate checks the artifact (ID may be empty before it is stored).
func (a Artifact) Validate() error {
	if a.ID != "" && !ValidUUID(a.ID) {
		return fmt.Errorf("%w: artifact id must be a lowercase UUID", jobs.ErrInvalidArgument)
	}
	if err := a.Source.Validate(); err != nil {
		return err
	}
	if !idRe.MatchString(a.PreprocessProfile) {
		return fmt.Errorf("%w: artifact preprocess profile is invalid", jobs.ErrInvalidArgument)
	}
	if a.RegionKey != "" && !keyRe.MatchString(a.RegionKey) {
		return fmt.Errorf("%w: artifact region key %q is invalid", jobs.ErrInvalidArgument, a.RegionKey)
	}
	if err := a.Transform.Validate(); err != nil {
		return err
	}
	switch a.MediaType {
	case "image/png", "image/jpeg", "image/webp":
	default:
		return fmt.Errorf("%w: artifact media type %q is not supported", jobs.ErrInvalidArgument, a.MediaType)
	}
	if a.SHA256 == [32]byte{} || a.Size < 1 {
		return fmt.Errorf("%w: artifact digest and size are required", jobs.ErrInvalidArgument)
	}
	return jobs.ValidateStorageRef(a.StorageRef)
}

// InputKey is the artifact's identity within its source revision: equal
// keys mean the same derivative recipe applied to the same bytes.
func (a Artifact) InputKey() [32]byte {
	d := a.Transform.Digest()
	return jobs.RequestHash("artifact_input.v1", a.Source.AssetID, fmt.Sprint(a.Source.Revision),
		string(a.Source.StoredSHA256[:]), a.PreprocessProfile, a.RegionKey, string(d[:]))
}

// RevisionReader resolves the verified stored revision of an asset
// revision. It returns jobs.ErrNotFound when the revision is not stored
// (yet) and jobs.ErrInputInvalidated when it is no longer active.
type RevisionReader interface {
	StoredRevision(ctx context.Context, assetID string, revision int) (RevisionRef, error)
}

// ArtifactStore persists artifacts. Put is fenced by the lease of the
// producing attempt and idempotent on the artifact identity: an equal
// existing artifact is returned with created=false; a different one under
// the same identity is jobs.ErrConflict.
type ArtifactStore interface {
	PutArtifact(ctx context.Context, l jobs.Lease, a Artifact) (stored Artifact, created bool, err error)
	Artifact(ctx context.Context, id string) (Artifact, error)
}

func inDim(v int) bool { return v >= 1 && v <= MaxImageDimension }

// ValidObject accepts an empty value or a JSON object of at most max
// bytes; it is the shared check for bounded JSON object payloads.
func ValidObject(raw json.RawMessage, max int, what string) error {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) > max {
		return fmt.Errorf("%w: %s exceed %d bytes", jobs.ErrInvalidArgument, what, max)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return fmt.Errorf("%w: %s must be a JSON object", jobs.ErrInvalidArgument, what)
	}
	return nil
}
