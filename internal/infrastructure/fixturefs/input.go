package fixturefs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Errors returned by Inputs.Read (aliases of the domain errors, so callers
// classify them without importing this adapter).
var (
	// ErrContentMismatch: the stored file does not match the size or SHA-256
	// registered for the asset revision. Permanent: the bytes must not be
	// used.
	ErrContentMismatch = jobs.ErrInputMismatch
	// ErrSourceUnavailable: no root is configured for the content's source
	// type (e.g. staged_mock without a staging root).
	ErrSourceUnavailable = jobs.ErrInputUnavailable
	// ErrTooLarge: the registered or stored size exceeds the read bound.
	ErrTooLarge = jobs.ErrInputTooLarge
)

// readChunk is the read granularity between cancellation checks.
const readChunk = 1 << 20

// Inputs is the worker's read-only input adapter: it reads the immutable
// content of a registered asset revision from the root of its source type
// (fixture root, optional staging root), confined with os.Root, and returns
// the bytes only after verifying size and SHA-256 against the registered
// revision. It never writes. Safe for concurrent use.
type Inputs struct {
	roots    map[jobs.SourceType]*Root
	maxBytes int64
}

// OpenInputs opens the fixture root (required) and the staging root
// (optional, "" disables staged_mock inputs). maxBytes bounds every read
// (<= 0 selects DefaultMaxBytes).
func OpenInputs(fixtureDir, stagingDir string, maxBytes int64) (*Inputs, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	if fixtureDir == "" {
		return nil, errors.New("fixturefs: fixture root is required")
	}
	in := &Inputs{roots: map[jobs.SourceType]*Root{}, maxBytes: maxBytes}
	fr, err := Open(fixtureDir, maxBytes)
	if err != nil {
		return nil, err
	}
	in.roots[jobs.SourceFixture] = fr
	if stagingDir != "" {
		sr, err := Open(stagingDir, maxBytes)
		if err != nil {
			_ = fr.Close()
			return nil, err
		}
		// Both staged source types live in the one staging root.
		in.roots[jobs.SourceStagedMock] = sr
		in.roots[jobs.SourceStagedUpload] = sr
	}
	return in, nil
}

// Close releases the roots.
func (in *Inputs) Close() error {
	var errs []error
	closed := map[*Root]bool{} // the staging root serves two source types
	for _, r := range in.roots {
		if closed[r] {
			continue
		}
		closed[r] = true
		errs = append(errs, r.Close())
	}
	return errors.Join(errs...)
}

// Read returns the verified bytes of c. Errors: ErrSourceUnavailable,
// ErrTooLarge, ErrContentMismatch (size or digest differ, or the file changed
// while reading), jobs.ErrNotFound (missing file), jobs.ErrInvalidArgument
// (invalid reference, not a regular file), or the context error. Error texts
// contain only the relative storage reference, never host paths.
func (in *Inputs) Read(ctx context.Context, c jobs.AssetContent) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	root, ok := in.roots[c.SourceType]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSourceUnavailable, c.SourceType)
	}
	if c.Size > in.maxBytes {
		return nil, fmt.Errorf("%w: registered size %d > %d bytes", ErrTooLarge, c.Size, in.maxBytes)
	}
	return root.readVerified(ctx, c.StorageRef, c.Size, c.SHA256)
}

// readVerified reads ref (a regular file, no symbolic link at the final
// element) and verifies it against size and sum.
func (r *Root) readVerified(ctx context.Context, ref string, size int64, sum [32]byte) ([]byte, error) {
	if err := jobs.ValidateStorageRef(ref); err != nil {
		return nil, err
	}
	li, err := r.root.Lstat(ref)
	if err != nil {
		return nil, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	if !li.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: input %q is not a regular file", jobs.ErrInvalidArgument, ref)
	}
	f, err := r.root.Open(ref)
	if err != nil {
		return nil, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("fixturefs: %w", sanitize(err))
	}
	if !fi.Mode().IsRegular() || !os.SameFile(li, fi) {
		return nil, fmt.Errorf("%w: input %q changed while opening", ErrContentMismatch, ref)
	}
	if fi.Size() > r.maxBytes {
		return nil, fmt.Errorf("%w: input %q is larger than %d bytes", ErrTooLarge, ref, r.maxBytes)
	}
	if fi.Size() != size {
		return nil, fmt.Errorf("%w: input %q size is %d, registered %d", ErrContentMismatch, ref, fi.Size(), size)
	}
	buf := bytes.NewBuffer(make([]byte, 0, size))
	lr := io.LimitReader(f, size+1)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := io.CopyN(buf, lr, readChunk)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("fixturefs: read %q: %w", ref, sanitize(err))
		}
		if n == 0 {
			break
		}
	}
	data := buf.Bytes()
	if int64(len(data)) != size {
		return nil, fmt.Errorf("%w: input %q changed while reading", ErrContentMismatch, ref)
	}
	// Registered inputs are immutable: a file overwritten in place no
	// longer matches its revision and is rejected permanently, by design.
	if sha256.Sum256(data) != sum {
		return nil, fmt.Errorf("%w: input %q SHA-256 differs", ErrContentMismatch, ref)
	}
	return data, nil
}
