// Package vectors defines vector spaces, embedding input identity and the
// exact-search contract (S1).
//
// A Space is an immutable, verified-compatible coordinate system: fixed
// dimension, metric and normalization. Profiles join a space with a role
// (query, document or both) and the input scopes they may embed; distances
// are only meaningful between vectors of the same space, never merely
// between equal model names or equal dimensions.
//
// An embedding is identified by (space, profile, input key). The input key
// is a canonical digest of everything that defines the input, so
// whole-image, region, text and enriched vectors of the same image never
// collide and there are no nullable-UNIQUE holes:
//
//	full      stored revision (+ optional whole-image artifact)
//	region    stored revision + region artifact
//	text      text digest + text kind (+ optional source revision)
//	enriched  stored revision + semantic snapshot (+ optional text digest)
//
// Retrieval starts with exact pgvector search filtered by space; ANN is a
// later, measured optimization.
package vectors

import (
	"context"
	"fmt"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Metric is the distance of a space.
type Metric string

// Metrics (pgvector operators: <=> cosine, <-> l2, <#> negative inner
// product).
const (
	Cosine       Metric = "cosine"
	L2           Metric = "l2"
	InnerProduct Metric = "inner_product"
)

// Normalization is applied to every vector stored in a space.
type Normalization string

// Normalizations.
const (
	NormNone Normalization = "none"
	NormL2   Normalization = "l2"
)

// Space is an immutable vector space.
type Space struct {
	ID            string
	Dimension     int
	Metric        Metric
	Normalization Normalization
	Description   string
}

// MaxDescriptionLen bounds Space.Description.
const MaxDescriptionLen = 512

// Validate checks the space.
func (s Space) Validate() error {
	if !content.ValidID(s.ID) {
		return fmt.Errorf("%w: space id %q is invalid", jobs.ErrInvalidArgument, s.ID)
	}
	if s.Dimension < 1 || s.Dimension > jobs.MaxVectorDimension {
		return fmt.Errorf("%w: space dimension out of range 1..%d", jobs.ErrInvalidArgument, jobs.MaxVectorDimension)
	}
	switch s.Metric {
	case Cosine, L2, InnerProduct:
	default:
		return fmt.Errorf("%w: unknown metric %q", jobs.ErrInvalidArgument, s.Metric)
	}
	if s.Normalization != NormNone && s.Normalization != NormL2 {
		return fmt.Errorf("%w: unknown normalization %q", jobs.ErrInvalidArgument, s.Normalization)
	}
	if len(s.Description) > MaxDescriptionLen {
		return fmt.Errorf("%w: space description too long", jobs.ErrInvalidArgument)
	}
	return nil
}

// Fingerprint hashes the immutable identity (not the description).
func (s Space) Fingerprint() [32]byte {
	return jobs.RequestHash("vector_space.v1", s.ID, strconv.Itoa(s.Dimension), string(s.Metric), string(s.Normalization))
}

// Role is how a profile participates in a space.
type Role string

// Roles.
const (
	RoleQuery    Role = "query"
	RoleDocument Role = "document"
	RoleBoth     Role = "both"
)

// InputScope is what an embedding represents.
type InputScope string

// Input scopes.
const (
	ScopeFull     InputScope = "full"
	ScopeRegion   InputScope = "region"
	ScopeText     InputScope = "text"
	ScopeEnriched InputScope = "enriched"
)

// Valid reports whether s is known.
func (s InputScope) Valid() bool {
	switch s {
	case ScopeFull, ScopeRegion, ScopeText, ScopeEnriched:
		return true
	}
	return false
}

// Member binds an embedding profile into a space.
type Member struct {
	SpaceID   string
	ProfileID string
	Role      Role
	Scopes    []InputScope
}

// Validate checks the membership.
func (m Member) Validate() error {
	if !content.ValidID(m.SpaceID) || !jobs.ValidProfileID(m.ProfileID) {
		return fmt.Errorf("%w: space member ids are invalid", jobs.ErrInvalidArgument)
	}
	if m.Role != RoleQuery && m.Role != RoleDocument && m.Role != RoleBoth {
		return fmt.Errorf("%w: unknown space role %q", jobs.ErrInvalidArgument, m.Role)
	}
	if len(m.Scopes) == 0 {
		return fmt.Errorf("%w: a space member needs at least one input scope", jobs.ErrInvalidArgument)
	}
	seen := map[InputScope]bool{}
	for _, s := range m.Scopes {
		if !s.Valid() || seen[s] {
			return fmt.Errorf("%w: input scope %q is invalid or duplicated", jobs.ErrInvalidArgument, s)
		}
		seen[s] = true
	}
	return nil
}

// TextKind names the origin of a text input.
type TextKind string

// Text kinds.
const (
	TextCaption  TextKind = "caption"
	TextTags     TextKind = "tags"
	TextQuery    TextKind = "query"
	TextSnapshot TextKind = "snapshot"
)

// Input is the identity of what was embedded.
type Input struct {
	Scope InputScope
	// Source is the verified stored revision (required except for a pure
	// text query).
	Source *content.RevisionRef
	// ArtifactID is the derived input (required for region; optional for
	// full when a whole-image preprocess artifact was embedded).
	ArtifactID string
	// SnapshotID binds an enriched vector or a text snapshot document.
	SnapshotID string
	// SubjectRef is an observation UUID/local subject key within the snapshot.
	SubjectRef string
	// TextDigest and TextKind identify text input (text; optional for
	// enriched).
	TextDigest [32]byte
	TextKind   TextKind
}

// Validate checks that the scope has exactly the references it needs.
func (in Input) Validate() error {
	bad := func(why string) error {
		return fmt.Errorf("%w: %s input: %s", jobs.ErrInvalidArgument, in.Scope, why)
	}
	if !in.Scope.Valid() {
		return fmt.Errorf("%w: unknown input scope %q", jobs.ErrInvalidArgument, in.Scope)
	}
	if in.Source != nil {
		if err := in.Source.Validate(); err != nil {
			return err
		}
	}
	if in.ArtifactID != "" && !content.ValidUUID(in.ArtifactID) {
		return bad("artifact id must be a lowercase UUID")
	}
	if in.SnapshotID != "" && !content.ValidUUID(in.SnapshotID) {
		return bad("snapshot id must be a lowercase UUID")
	}
	if in.SubjectRef != "" {
		// Validate locally without introducing a dependency on a model adapter.
		if len(in.SubjectRef) != 39 || !content.ValidUUID(in.SubjectRef[:36]) || in.SubjectRef[36:38] != "/s" || in.SubjectRef[38] < '1' || in.SubjectRef[38] > '8' || in.Scope != ScopeText || in.Source == nil || in.SnapshotID == "" || in.TextKind != TextSnapshot {
			return bad("subject reference requires a snapshot-bound text document")
		}
	}
	hasText := in.TextDigest != [32]byte{}
	if hasText != (in.TextKind != "") {
		return bad("text digest and text kind go together")
	}
	switch in.TextKind {
	case "", TextCaption, TextTags, TextQuery, TextSnapshot:
	default:
		return bad("unknown text kind")
	}
	switch in.Scope {
	case ScopeFull:
		if in.Source == nil || in.SnapshotID != "" || hasText {
			return bad("needs a source revision only")
		}
	case ScopeRegion:
		if in.Source == nil || in.ArtifactID == "" || in.SnapshotID != "" || hasText {
			return bad("needs a source revision and a region artifact")
		}
	case ScopeText:
		if !hasText || in.ArtifactID != "" {
			return bad("needs a text digest and kind")
		}
		if in.SnapshotID != "" && (in.Source == nil || in.TextKind != TextSnapshot) {
			return bad("snapshot text needs a source revision and snapshot text kind")
		}
	case ScopeEnriched:
		if in.Source == nil || in.SnapshotID == "" || (in.ArtifactID != "" && (!hasText || in.TextKind != TextSnapshot)) {
			return bad("needs a source revision and a semantic snapshot")
		}
	}
	return nil
}

// Key is the canonical input key (embedding_vectors.input_key).
func (in Input) Key() [32]byte {
	var asset, rev, sum string
	if in.Source != nil {
		asset, rev, sum = in.Source.AssetID, strconv.Itoa(in.Source.Revision), string(in.Source.StoredSHA256[:])
	}
	key := jobs.RequestHash("embedding_input.v1", string(in.Scope), asset, rev, sum, in.ArtifactID,
		in.SnapshotID, string(in.TextDigest[:]), string(in.TextKind))
	if in.SubjectRef != "" {
		return jobs.RequestHash("embedding_subject_input.v1", string(key[:]), in.SubjectRef)
	}
	return key
}

// Embedding is a vector to commit into a space.
type Embedding struct {
	SpaceID   string
	ProfileID string
	Input     Input
	Vector    []float32
}

// Validate checks the embedding against its space (dimension, finite,
// non-zero; individual zero components are allowed).
func (e Embedding) Validate(space Space) error {
	if e.SpaceID != space.ID {
		return fmt.Errorf("%w: embedding space %q does not match %q", jobs.ErrInvalidArgument, e.SpaceID, space.ID)
	}
	if !jobs.ValidProfileID(e.ProfileID) {
		return fmt.Errorf("%w: embedding profile id is invalid", jobs.ErrInvalidArgument)
	}
	if err := e.Input.Validate(); err != nil {
		return err
	}
	return jobs.ValidateVector(e.Vector, space.Dimension)
}

// Search bounds.
const MaxTopK = 100

// Query is a bounded exact nearest-neighbour query within one space.
type Query struct {
	SpaceID string
	// ProfileID is the query-side profile; it must be a member of the
	// space with role query or both.
	ProfileID string
	Vector    []float32
	TopK      int
	// Scopes restricts the document scopes (empty: all).
	Scopes []InputScope
	// ExcludeAssetID excludes an asset (self-exclusion).
	ExcludeAssetID string
}

// Validate checks the query against the space.
func (q Query) Validate(space Space) error {
	if q.SpaceID != space.ID || !jobs.ValidProfileID(q.ProfileID) {
		return fmt.Errorf("%w: query space/profile is invalid", jobs.ErrInvalidArgument)
	}
	if q.TopK < 1 || q.TopK > MaxTopK {
		return fmt.Errorf("%w: top-k must be 1..%d", jobs.ErrInvalidArgument, MaxTopK)
	}
	for _, s := range q.Scopes {
		if !s.Valid() {
			return fmt.Errorf("%w: unknown scope %q", jobs.ErrInvalidArgument, s)
		}
	}
	if q.ExcludeAssetID != "" && !content.ValidUUID(q.ExcludeAssetID) {
		return fmt.Errorf("%w: excluded asset id must be a lowercase UUID", jobs.ErrInvalidArgument)
	}
	return jobs.ValidateVector(q.Vector, space.Dimension)
}

// Hit is one search result. Distance is the raw metric value (smaller is
// closer); it is not a probability and not identity evidence by itself.
type Hit struct {
	EmbeddingID string
	Scope       InputScope
	AssetID     string
	Revision    int
	ArtifactID  string
	Distance    float64
	SubjectRef  string
	SnapshotID  string
}

// Writer commits embeddings, fenced by the producing attempt, idempotent
// on (space, profile, input key).
type Writer interface {
	PutEmbedding(ctx context.Context, l jobs.Lease, e Embedding) (id string, created bool, err error)
}

// Searcher runs exact searches over active, readable embeddings only
// (deleted/invalidated revisions are filtered by the implementation).
type Searcher interface {
	Nearest(ctx context.Context, q Query) ([]Hit, error)
}
