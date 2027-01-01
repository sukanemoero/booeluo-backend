// Package knowledge holds the read/write views and request shapes shared
// by the retrieval, rerank, semantic and graph modules and the HTTP API
// (S2/S3, additive). It contains no behaviour beyond validation.
//
// Principles carried by these types:
//
//   - Raw scores keep their kind (distance, rerank relevance, RRF fusion
//     score, model confidence...). Different kinds are never averaged or
//     presented as a probability.
//   - A candidate set is immutable; its candidate IDs are stable and a
//     rerank run maps its scores onto them, preserving the original
//     retrieval order and distances.
//   - A rerank failure is never silent: the run reports status fallback
//     (original order served) or failed (rerank was required).
//   - Every read is filtered by the viewer (owner scope) and by current
//     lifecycle at read time, including cached graph and Atlas records.
package knowledge

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// Viewer is the authenticated caller. Non-admin viewers only see assets
// they own (assets.owner_principal).
type Viewer struct {
	Principal string
	Admin     bool
}

// Bounds.
const (
	MaxQueryTextBytes   = 2048
	DefaultTopK         = 20
	MaxHops             = 2
	MaxGraphNodes       = 200
	MaxGraphEdges       = 500
	MaxReviewPage       = 100
	MaxObservationsPage = 200
	MaxNoteLen          = 512
)

// Errors specific to retrieval/semantics (wrapped with jobs sentinels for
// generic mapping).
var (
	// ErrIncompatibleSpace: the space, profile role or scope does not form
	// a verified compatible query/document pairing.
	ErrIncompatibleSpace = fmt.Errorf("%w: incompatible vector space", jobs.ErrInvalidArgument)
	// ErrCapabilityUnavailable: the configured port (reranker, query
	// embedder) does not support the required capability or is absent.
	ErrCapabilityUnavailable = fmt.Errorf("capability unavailable")
	// ErrRerankFailed: a required rerank failed (no fallback allowed).
	ErrRerankFailed = fmt.Errorf("rerank failed")
	// ErrNoCaption: caption_assisted rerank has no adopted caption.
	ErrNoCaption = fmt.Errorf("%w: the origin image has no adopted caption", jobs.ErrInvalidArgument)
)

// RerankStrategy names how the rerank query was formed.
type RerankStrategy string

// Strategies. There is deliberately no image-query strategy: the
// supported reranker API takes a text query only; caption_assisted uses an
// existing caption with recorded provenance and is not native image->image
// ranking.
const (
	StrategyTextQuery       RerankStrategy = "text_query"
	StrategyCaptionAssisted RerankStrategy = "caption_assisted"
)

// RerankOptions requests an optional rerank of a candidate set.
type RerankOptions struct {
	Strategy RerankStrategy
	// ProfileID is the rerank provider profile.
	ProfileID string
	// Query is the text query (text_query only; never stored).
	Query string
	// TopN bounds the reranked output (<= candidates).
	TopN int
	// Required makes a rerank failure fail the request instead of
	// falling back to the original order.
	Required bool
	// WithImages sends candidate images (text->image capability) instead
	// of candidate captions only.
	WithImages bool
}

// Validate checks the options.
func (o RerankOptions) Validate() error {
	switch o.Strategy {
	case StrategyTextQuery:
		if err := ValidateQueryText(o.Query); err != nil {
			return err
		}
	case StrategyCaptionAssisted:
		if o.Query != "" {
			return fmt.Errorf("%w: caption_assisted takes its query from the adopted caption", jobs.ErrInvalidArgument)
		}
	default:
		return fmt.Errorf("%w: unknown rerank strategy %q", jobs.ErrInvalidArgument, o.Strategy)
	}
	if !jobs.ValidProfileID(o.ProfileID) {
		return fmt.Errorf("%w: rerank profile id is invalid", jobs.ErrInvalidArgument)
	}
	if o.TopN < 0 || o.TopN > vectors.MaxTopK {
		return fmt.Errorf("%w: top_n must be 0..%d", jobs.ErrInvalidArgument, vectors.MaxTopK)
	}
	return nil
}

// ValidateQueryText bounds a text query.
func ValidateQueryText(q string) error {
	if strings.TrimSpace(q) == "" || len(q) > MaxQueryTextBytes || !utf8.ValidString(q) {
		return fmt.Errorf("%w: query text must be 1..%d bytes of UTF-8", jobs.ErrInvalidArgument, MaxQueryTextBytes)
	}
	for _, r := range q {
		if r < 0x20 && r != '\n' && r != '\t' {
			return fmt.Errorf("%w: query text contains control characters", jobs.ErrInvalidArgument)
		}
	}
	return nil
}

// SpaceRef selects a space and, for text queries, the query-side profile.
type SpaceRef struct {
	SpaceID        string
	QueryProfileID string
}

// MaxTextTargets matches the persisted candidate set's space count bound.
const MaxTextTargets = 4

// TextTarget selects one verified query/profile pairing and explicit
// document scopes for an image-level multi-space text query.
type TextTarget struct {
	Space  SpaceRef
	Scopes []vectors.InputScope
}

// TextSearch is a text-origin query. With Targets (2..4 distinct spaces)
// the same text is searched separately in each space and the image-level
// rankings are fused. Space and Scopes are then unused. Nil Targets
// preserves the original single-space request; an empty list is invalid.
type TextSearch struct {
	Space    SpaceRef
	Text     string
	TopK     int
	Scopes   []vectors.InputScope
	Rerank   *RerankOptions
	Targets  []TextTarget
	Adaptive *AdaptiveOptions
}

// ImageSearch is an image-origin query: the origin's stored vector in the
// space is the query (the origin's profile must hold role both). No image
// bytes are accepted from the caller.
type ImageSearch struct {
	SpaceID  string
	AssetID  string
	Revision int // 0: current revision
	// OriginScope is the origin vector scope (default full).
	OriginScope vectors.InputScope
	TopK        int
	Scopes      []vectors.InputScope
	Rerank      *RerankOptions
}

// HybridSearch combines a text and an image-origin ranking by reciprocal
// rank fusion over ranks; raw distances stay per component.
type HybridSearch struct {
	Text   TextSearch
	Image  ImageSearch
	TopK   int
	Rerank *RerankOptions
}

// Component is one strategy's raw hit for a candidate.
type Component struct {
	Origin      string // text | image
	SpaceID     string
	EmbeddingID string
	Scope       vectors.InputScope
	Rank        int
	Distance    float64
	Metric      vectors.Metric
	SubjectRef  string
	SnapshotID  string
}

// Candidate is one stable entry of a candidate set.
type Candidate struct {
	ID         string
	Ordinal    int
	AssetID    string
	Revision   int
	ArtifactID string
	Components []Component
	// FusionScore is the legacy RRF score or the adaptive lower bound.
	FusionScore *float64
	Assessment  *CandidateAssessment
}

// RerankScore is a reranker relevance mapped onto a candidate.
type RerankScore struct {
	CandidateID string
	Rank        int
	Score       float64
}

// RerankRun is one rerank attempt over a candidate set.
type RerankRun struct {
	ID                   string
	SetID                string
	Strategy             RerankStrategy
	Capability           string
	ProfileID            string
	CaptionObservationID string
	CaptionSnapshotID    string
	Status               string // succeeded | fallback | failed
	ErrorCode            string
	ErrorClass           string
	Required             bool
	ScoreDirection       string
	TopN                 int
	Scores               []RerankScore
	CreatedAt            time.Time
}

// Rerank statuses.
const (
	RerankSucceeded = "succeeded"
	RerankFallback  = "fallback"
	RerankFailed    = "failed"
)

// SpaceUse records a space used by a candidate set.
type SpaceUse struct {
	Origin         string
	SpaceID        string
	Fingerprint    string // hex
	QueryProfileID string
	Metric         vectors.Metric
	// Scopes records the per-target document selection of a multi-space
	// text query. Nil for older sets and single-space/hybrid searches.
	Scopes []vectors.InputScope
}

// CandidateSet is an immutable bounded retrieval result.
type CandidateSet struct {
	ID             string
	Principal      string
	QueryKind      string // text | image | hybrid
	OriginAssetID  string
	OriginRevision int
	Spaces         []SpaceUse
	TopK           int
	Fusion         string // "", rrf or adaptive_<strategy>
	Adaptive       *AdaptivePlan
	Candidates     []Candidate
	Reranks        []RerankRun
	CreatedAt      time.Time
}

// SearchResult is a candidate set plus the rerank run performed by the
// same request (nil when none was requested).
type SearchResult struct {
	Set    CandidateSet
	Rerank *RerankRun
}

// ObservationView is an observation as read back.
type ObservationView struct {
	ID         string
	AssetID    string
	Revision   int
	ArtifactID string
	Kind       string
	SourceKind string
	SourceRef  string
	Value      []byte
	ScoreKind  string
	RawScore   *float64
	Lifecycle  string
	CreatedAt  time.Time
}

// HumanObservation is a human correction (assert/reject a tag, set a
// caption, link or reject an entity). It is stored with source kind human
// and the caller as source reference; fusion lets it prevail.
type HumanObservation struct {
	Kind  string
	Value []byte
}

// SnapshotView is an immutable semantic snapshot.
type SnapshotView struct {
	ID             string
	AssetID        string
	Revision       int
	Version        int
	PolicyVersion  string
	InputDigest    string // hex
	ObservationIDs []string
	Content        []byte
	PreviousID     string
	CreatedAt      time.Time
}

// RebuildResult reports a snapshot rebuild and exactly which downstream
// outputs it invalidated.
type RebuildResult struct {
	Changed               bool
	Snapshot              SnapshotView
	InvalidatedEmbeddings []string
	RetiredEdges          []string
	CreatedEdges          []string
	ReviewItemsProposed   []string
}

// Node is a graph node as served.
type Node struct {
	ID          string
	Type        string
	AssetID     string
	DisplayName string
	Anonymous   bool
	Status      string
	MergedInto  string
}

// Evidence is one evidence reference of an edge.
type Evidence struct {
	Relation string
	RefKind  string
	RefID    string
}

// Edge is a graph edge as served.
type Edge struct {
	ID           string
	From, To     string
	Relation     string
	Directed     bool
	Origin       string
	Status       string
	GenerationID string
	SnapshotID   string
	ScoreKind    string
	RawScore     *float64
	Rank         *int
	Evidence     []Evidence
}

// NeighborhoodQuery is a bounded subgraph request.
type NeighborhoodQuery struct {
	NodeID    string
	Hops      int
	MaxNodes  int
	MaxEdges  int
	Relations []string
}

// Validate checks bounds.
func (q NeighborhoodQuery) Validate() error {
	if !content.ValidUUID(q.NodeID) {
		return fmt.Errorf("%w: node id must be a lowercase UUID", jobs.ErrInvalidArgument)
	}
	if q.Hops < 1 || q.Hops > MaxHops {
		return fmt.Errorf("%w: hops must be 1..%d", jobs.ErrInvalidArgument, MaxHops)
	}
	if q.MaxNodes < 1 || q.MaxNodes > MaxGraphNodes || q.MaxEdges < 1 || q.MaxEdges > MaxGraphEdges {
		return fmt.Errorf("%w: max_nodes must be 1..%d and max_edges 1..%d", jobs.ErrInvalidArgument, MaxGraphNodes, MaxGraphEdges)
	}
	for _, r := range q.Relations {
		if !ValidRelation(r) {
			return fmt.Errorf("%w: unknown relation %q", jobs.ErrInvalidArgument, r)
		}
	}
	return nil
}

// Relations of graph edges. Similarity, entity links and user relations
// are distinct concepts.
var relations = map[string]bool{
	"similar_visual": true, "similar_semantic": true, "depicts": true, "appears_in": true,
	"created_by": true, "has_style": true, "has_mood": true, "co_occurs_with": true, "user_related": true,
}

// ValidRelation reports whether r is a known relation.
func ValidRelation(r string) bool { return relations[r] }

// Subgraph is a bounded neighborhood. Truncated reports that a node or
// edge limit cut the expansion.
type Subgraph struct {
	Center    string
	Hops      int
	Nodes     []Node
	Edges     []Edge
	Truncated bool
}

// ProjectionRequest asks for an Atlas projection of one space.
type ProjectionRequest struct {
	SpaceID string
	Scopes  []vectors.InputScope
}

// Point is one projected embedding.
type Point struct {
	EmbeddingID string
	AssetID     string
	Revision    int
	X, Y        float64
}

// Projection is an Atlas projection. Status insufficient_data carries no
// points and no clusters; ready points are for exploration only (2D
// distance is not identity evidence).
type Projection struct {
	ID          string
	SpaceID     string
	Algorithm   string
	Params      []byte
	InputDigest string
	Status      string // ready | insufficient_data
	InputCount  int
	MinPoints   int
	Points      []Point
	// HiddenPoints counts points withheld at read time (not visible to
	// the viewer or no longer active).
	HiddenPoints int
	CreatedAt    time.Time
}

// Projection statuses.
const (
	ProjectionReady        = "ready"
	ProjectionInsufficient = "insufficient_data"
)

// ReviewItem is a queued human decision.
type ReviewItem struct {
	ID              string
	Kind            string
	NodeA, NodeB    string
	AssetID         string
	Revision        int
	Payload         []byte
	State           string
	DecidedBy       string
	DecidedAt       *time.Time
	DecisionNote    string
	CreatedAt       time.Time
	EvidenceVersion string
}

// ReviewQuery selects one page of the review queue.
type ReviewQuery struct {
	State  string
	Kind   string
	Newest bool
	Unread *bool
	Limit  int
	After  *ReviewPosition
}

// ReviewPosition is the stable sort key shared by both orders.
type ReviewPosition struct {
	CreatedAt time.Time
	ID        string
}

// ReviewDecision carries an optional evidence precondition for legacy clients.
type ReviewDecision struct {
	Approve                 bool
	Note                    string
	ExpectedEvidenceVersion string
}

var ErrReviewEvidenceChanged = errors.New("review evidence changed")

// SplitRequest moves aliases and edges of an entity to a new entity.
type SplitRequest struct {
	DisplayName string
	// Aliases are "namespace/alias" pairs to move.
	Aliases []AliasRef
	EdgeIDs []string
	Note    string
}

// AliasRef names an alias.
type AliasRef struct {
	Namespace string
	Alias     string
}

// EntityChange reports a human merge or split.
type EntityChange struct {
	Action       string
	NodeID       string
	OtherNode    string
	HistoryID    string
	MovedEdges   []string
	MovedAliases []AliasRef
}

// NewCandidateSet is a candidate set to persist.
type NewCandidateSet struct {
	Principal      string
	QueryKind      string
	QueryDigest    *[32]byte
	OriginAssetID  string
	OriginRevision int
	Spaces         []SpaceUse
	TopK           int
	Scopes         []vectors.InputScope
	Fusion         string
	Adaptive       *AdaptivePlan
	Candidates     []Candidate
}

// RerankMaterial is what may be sent to a reranker for one candidate: the
// verified stored reference (bytes are resolved by the adapter after its
// own authorization) and the adopted caption of the latest snapshot.
type RerankMaterial struct {
	CandidateID string
	Ref         content.RevisionRef
	ArtifactID  string
	Caption     string
}

// EntityRef identifies an entity mention: by namespaced name, or
// anonymously by a stable key (an unknown character need not become a
// named entity).
type EntityRef struct {
	EntityType   string `json:"entity_type"`
	Namespace    string `json:"namespace"`
	Name         string `json:"name,omitempty"`
	AnonymousKey string `json:"anonymous_key,omitempty"`
}

var (
	entityTypes = map[string]bool{"character": true, "work": true, "artist": true, "style": true, "concept": true}
	namespaceRe = regexp.MustCompile(`^[a-z][a-z0-9_:.-]{0,127}$`)
)

// Validate checks the reference.
func (r EntityRef) Validate() error {
	if !entityTypes[r.EntityType] {
		return fmt.Errorf("%w: unknown entity type %q", jobs.ErrInvalidArgument, r.EntityType)
	}
	if !namespaceRe.MatchString(r.Namespace) {
		return fmt.Errorf("%w: entity namespace is invalid", jobs.ErrInvalidArgument)
	}
	if (r.Name == "") == (r.AnonymousKey == "") {
		return fmt.Errorf("%w: an entity reference has exactly one of name and anonymous key", jobs.ErrInvalidArgument)
	}
	if len(r.Name) > 256 || len(r.AnonymousKey) > 128 || !utf8.ValidString(r.Name) || !utf8.ValidString(r.AnonymousKey) {
		return fmt.Errorf("%w: entity name or key too long", jobs.ErrInvalidArgument)
	}
	return nil
}

// Anonymous reports whether the reference is anonymous.
func (r EntityRef) Anonymous() bool { return r.AnonymousKey != "" }

// AnonKey is the stable identity of an anonymous entity candidate.
func (r EntityRef) AnonKey() [32]byte {
	return jobs.RequestHash("anonymous_entity.v1", r.EntityType, r.Namespace, r.AnonymousKey)
}

// DesiredEdge is a semantic edge a snapshot wants from its image node.
type DesiredEdge struct {
	ToNode         string
	Relation       string
	Status         string // active | candidate
	ObservationIDs []string
}

// SnapshotCommit is a new snapshot version with its derived graph edges.
type WritebackIntent struct {
	Key      string
	Actor    string
	Revision int64
}

type SnapshotCommit struct {
	Writeback      *WritebackIntent
	Ref            content.RevisionRef
	PolicyVersion  string
	ObservationIDs []string
	Content        []byte
	ImageNodeID    string
	Edges          []DesiredEdge
}

// NewReviewItem is a proposal for human review.
type NewReviewItem struct {
	Kind         string
	SubjectKey   [32]byte
	NodeA, NodeB string
	AssetID      string
	Revision     int
	Payload      []byte
}

// RevisionKey names an asset revision.
type RevisionKey struct {
	AssetID  string
	Revision int
}

// Obs is an active observation with its creation time (fusion input).
type Obs struct {
	evidence.Observation
	CreatedAt time.Time
}

// SpaceVector is one active document vector of a space (graph and Atlas
// inputs).
type SpaceVector struct {
	EmbeddingID string
	AssetID     string
	Revision    int
	Vector      []float32
}

// SimilarityEdge is one directed top-K membership.
type SimilarityEdge struct {
	FromAsset, ToAsset         string
	FromEmbedding, ToEmbedding string
	Rank                       int
	Distance                   float64
}

// SimilarityGeneration is a complete similarity rebuild of one space.
type SimilarityGeneration struct {
	SpaceID     string
	Relation    string
	Params      map[string]any
	InputDigest [32]byte
	Edges       []SimilarityEdge
}
