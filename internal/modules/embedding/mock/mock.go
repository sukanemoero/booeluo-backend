// Package mock is the deterministic mock embedding provider of P0. It does
// not model image semantics: the vector is a pure function of the verified
// input bytes and the pinned provider profile, so a rerun of the same input
// and profile reproduces the same vector exactly, and any change of either
// changes it.
//
// Algorithm (version mock-embedding.v1):
//
//	seed  = SHA-256("booeluo/mock-embedding.v1" || 0x00 || profileFingerprint || SHA-256(bytes))
//	u_i   = big-endian uint32 of SHA-256(seed || uint32be(i))[0:4],  i = 0..dim-1
//	x_i   = 2*u_i/2^32 - 1                    (uniform in [-1, 1))
//	x_i   = sign(x_i) * max(|x_i|, 2^-10)     (bounded away from zero)
//	v     = x / ||x||_2                       (unit length, float32)
//
// Every component is finite, non-zero and a normal float32, so the vector
// passes jobs.ValidateVector and round-trips through pgvector.
package mock

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Profile identity of the P0 mock embedder. Changing any of these values
// (including Dimension) requires a new profile ID: profiles are immutable.
const (
	ProfileID     = jobs.P0EmbeddingProfileID
	Provider      = "booeluo-mock"
	Model         = "sha256-mock-embedding"
	ModelRevision = "v1"
	Dimension     = 8
	// Preprocessing names the input transformation: none, the raw stored
	// bytes are hashed.
	Preprocessing = "raw-bytes.v1"
	// algorithm is mixed into every seed.
	algorithm = "booeluo/mock-embedding.v1"
)

// minMagnitude keeps every component away from zero before normalization.
const minMagnitude = 1.0 / 1024

// Profile returns the pinned mock-embedding-v1 profile. It is registered
// explicitly by `migrate -seed-profiles`, never implicitly by a worker.
func Profile() jobs.Profile {
	return jobs.Profile{
		ID: ProfileID, Capability: jobs.CapabilityEmbedding, Provider: Provider, Model: Model,
		ModelRevision: ModelRevision, Dimension: Dimension, PreprocessingFingerprint: Preprocessing,
	}
}

// Embedder computes mock vectors for one profile.
type Embedder struct {
	profile     jobs.Profile
	fingerprint [32]byte
}

// New returns an embedder bound to p (normally Profile()).
func New(p jobs.Profile) (*Embedder, error) {
	if err := p.Validate(); err != nil {
		return nil, fmt.Errorf("mock: %w", err)
	}
	return &Embedder{profile: p, fingerprint: p.Fingerprint()}, nil
}

// Profile returns the bound profile.
func (e *Embedder) Profile() jobs.Profile { return e.profile }

// Embed returns the deterministic vector of data (the verified input
// bytes). It validates its own output before returning it.
func (e *Embedder) Embed(ctx context.Context, data []byte) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty input", jobs.ErrInvalidArgument)
	}
	digest := sha256.Sum256(data)
	h := sha256.New()
	h.Write([]byte(algorithm))
	h.Write([]byte{0})
	h.Write(e.fingerprint[:])
	h.Write(digest[:])
	seed := h.Sum(nil)

	dim := e.profile.Dimension
	x := make([]float64, dim)
	var norm float64
	var idx [4]byte
	for i := range dim {
		binary.BigEndian.PutUint32(idx[:], uint32(i))
		block := sha256.Sum256(append(append([]byte(nil), seed...), idx[:]...))
		u := float64(binary.BigEndian.Uint32(block[:4])) / (1 << 32)
		v := 2*u - 1
		if math.Abs(v) < minMagnitude {
			v = math.Copysign(minMagnitude, v)
		}
		x[i] = v
		norm += v * v
	}
	norm = math.Sqrt(norm)
	out := make([]float32, dim)
	for i, v := range x {
		out[i] = float32(v / norm)
	}
	if err := jobs.ValidateVector(out, dim); err != nil {
		return nil, fmt.Errorf("mock: produced an invalid vector: %w", err)
	}
	return out, nil
}
