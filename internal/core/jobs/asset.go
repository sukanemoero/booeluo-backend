package jobs

import (
	"fmt"
	"path"
	"strings"
	"time"
)

// SourceType is where an input asset comes from. P0 never accepts arbitrary
// client-supplied paths or URLs.
type SourceType string

// Source types.
const (
	// SourceFixture is a known test file registered from the configured
	// fixture root.
	SourceFixture SourceType = "fixture"
	// SourceStagedMock is a bounded mock upload in Processing-owned staging
	// storage. It is not permanent or backed-up image storage.
	SourceStagedMock SourceType = "staged_mock"
	// SourceStagedUpload is a P1 upload accepted for permanent storage in
	// the Booru (plan p1-storage-v1). Unlike staged_mock it may be the only
	// copy of the user's image: it is retained until its permanent storage
	// is verified and the retention policy allows release (never released
	// because a job failed, was canceled or is uncertain).
	SourceStagedUpload SourceType = "staged_upload"
	// SourceCoreNative is an immutable reference to Core-owned media. Its
	// storage reference is a logical identifier, never a local file path.
	// No existing plan accepts it until the authorized worker reader exists.
	SourceCoreNative SourceType = "core_native"
)

// Valid reports whether t is known.
func (t SourceType) Valid() bool {
	return t == SourceFixture || t == SourceStagedMock || t == SourceStagedUpload || t == SourceCoreNative
}

// Staged reports whether t is an input held in Processing staging storage.
func (t SourceType) Staged() bool { return t == SourceStagedMock || t == SourceStagedUpload }

// AssetLifecycle is the lifecycle of an asset as a whole.
type AssetLifecycle string

// Asset lifecycles.
const (
	AssetActive  AssetLifecycle = "active"
	AssetDeleted AssetLifecycle = "deleted"
	AssetReceipt AssetLifecycle = "receipt"
)

// RevisionLifecycle is the lifecycle of one immutable asset revision.
type RevisionLifecycle string

// Revision lifecycles.
const (
	RevisionActive      RevisionLifecycle = "active"
	RevisionInvalidated RevisionLifecycle = "invalidated"
)

// MaxStorageRefLen bounds a storage reference.
const MaxStorageRefLen = 512

// AssetContent is the verified content of one asset revision.
type AssetContent struct {
	SourceType SourceType
	// StorageRef is a clean, relative, slash-separated reference inside the
	// source's storage root. It is never an absolute host path.
	StorageRef string
	// Size is the verified byte size.
	Size int64
	// SHA256 is the verified content digest.
	SHA256 [32]byte
}

// Validate checks the content reference.
func (c AssetContent) Validate() error {
	if !c.SourceType.Valid() {
		return fmt.Errorf("%w: source type %q", ErrInvalidArgument, c.SourceType)
	}
	if err := ValidateStorageRef(c.StorageRef); err != nil {
		return err
	}
	if c.Size < 1 {
		return fmt.Errorf("%w: content size must be positive", ErrInvalidArgument)
	}
	if c.SHA256 == ([32]byte{}) {
		return fmt.Errorf("%w: content digest is missing", ErrInvalidArgument)
	}
	return nil
}

// ValidateStorageRef accepts only clean, relative, slash-separated references
// without parent elements, hidden elements, backslashes or control
// characters, e.g. "images/cat-01.png".
func ValidateStorageRef(ref string) error {
	bad := func(why string) error {
		return fmt.Errorf("%w: storage reference %s", ErrInvalidArgument, why)
	}
	if ref == "" || len(ref) > MaxStorageRefLen {
		return bad(fmt.Sprintf("must be 1..%d bytes", MaxStorageRefLen))
	}
	if strings.HasPrefix(ref, "/") || path.Clean(ref) != ref {
		return bad("must be a clean relative path")
	}
	for _, r := range ref {
		if r < 0x20 || r == 0x7f || r == '\\' || r == ':' {
			return bad("contains a forbidden character")
		}
	}
	for _, el := range strings.Split(ref, "/") {
		if el == ".." || el == "." || strings.HasPrefix(el, ".") {
			return bad("must not contain parent, current or hidden elements")
		}
	}
	return nil
}

// Asset is a registered input asset with its current revision.
type Asset struct {
	ID                string
	Lifecycle         AssetLifecycle
	Generation        int64
	Revision          int
	RevisionLifecycle RevisionLifecycle
	Content           AssetContent
	CreatedAt         time.Time
}
