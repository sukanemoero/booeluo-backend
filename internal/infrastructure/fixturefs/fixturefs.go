// Package fixturefs reads registered fixture files from a configured fixture
// root and produces verified asset content (size and SHA-256) with a safe,
// relative storage reference.
//
// Access is confined to the root with os.Root, so neither "../" traversal nor
// symbolic links can escape it. Symbolic links are rejected outright, only
// regular files are accepted, and size is bounded.
package fixturefs

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// DefaultMaxBytes is the default fixture size bound.
const DefaultMaxBytes int64 = 64 << 20

// Root is an open fixture root. It is safe for concurrent use.
type Root struct {
	root     *os.Root
	maxBytes int64
}

// Open opens dir as a fixture root. maxBytes bounds each file (<= 0 selects
// DefaultMaxBytes).
func Open(dir string, maxBytes int64) (*Root, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("fixturefs: open root: %w", err)
	}
	return &Root{root: r, maxBytes: maxBytes}, nil
}

// Close releases the root.
func (r *Root) Close() error { return r.root.Close() }

// Inspect verifies the fixture at ref (a clean relative slash-separated path,
// see jobs.ValidateStorageRef) and returns its content identity.
func (r *Root) Inspect(ref string) (jobs.AssetContent, error) {
	if err := jobs.ValidateStorageRef(ref); err != nil {
		return jobs.AssetContent{}, err
	}
	// Reject a symbolic link at the final element; os.Root already confines
	// intermediate links to the root, but a fixture must be a plain file.
	li, err := r.root.Lstat(ref)
	if err != nil {
		return jobs.AssetContent{}, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	if !li.Mode().IsRegular() {
		return jobs.AssetContent{}, fmt.Errorf("%w: fixture %q is not a regular file", jobs.ErrInvalidArgument, ref)
	}
	f, err := r.root.Open(ref)
	if err != nil {
		return jobs.AssetContent{}, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return jobs.AssetContent{}, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	if !fi.Mode().IsRegular() || !os.SameFile(li, fi) {
		return jobs.AssetContent{}, fmt.Errorf("%w: fixture %q changed while opening", jobs.ErrInvalidArgument, ref)
	}
	if fi.Size() < 1 || fi.Size() > r.maxBytes {
		return jobs.AssetContent{}, fmt.Errorf("%w: fixture %q size must be 1..%d bytes", jobs.ErrInvalidArgument, ref, r.maxBytes)
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, r.maxBytes+1))
	if err != nil {
		return jobs.AssetContent{}, fmt.Errorf("fixturefs: read %q: %w", ref, sanitize(err))
	}
	if n != fi.Size() {
		return jobs.AssetContent{}, fmt.Errorf("%w: fixture %q changed while reading", jobs.ErrInvalidArgument, ref)
	}
	c := jobs.AssetContent{SourceType: jobs.SourceFixture, StorageRef: ref, Size: n}
	h.Sum(c.SHA256[:0])
	return c, nil
}

// sanitize drops the absolute host path from path errors so callers never
// expose it; the relative reference is reported by the caller.
func sanitize(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: fixture %q does not exist", jobs.ErrNotFound, pe.Path)
		}
		return fmt.Errorf("%s %q: %w", pe.Op, pe.Path, pe.Err)
	}
	return err
}
