// Package views holds the read models of the S7a backend-for-frontend
// routes: asset detail, media sources, Booru post links, upload receipts
// and the administrator system views. They are plain data filled by the
// PostgreSQL adapter and serialized by the API (JSON tags here are the API
// field names). Every time is UTC; no field ever holds a host path, a
// credential or raw provider content.
package views

import (
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
)

// ---- Booru links ----------------------------------------------------------------

// PostLink is the Processing binding of a Booru post.
type PostLink struct {
	AssetID      string
	Revision     int
	StorageState string
	NSFW         *contentrating.Metadata
	// Visible: the viewer may read the asset (owner or administrator).
	Visible bool
	// Quarantined: refused to everyone.
	Quarantined bool
}

// ---- Media -------------------------------------------------------------------------

// ArtifactRef locates a content-addressed artifact (relative reference
// inside the artifact store; never a host path in responses).
type ArtifactRef struct {
	StorageRef string
	SHA256     string // lower-case hex
	MediaType  string
	Size       int64
}

// AssetMediaSource is what the media routes may serve for an asset's
// current revision.
type AssetMediaSource struct {
	AssetID      string
	Revision     int
	Quarantined  bool
	StorageState string
	Instance     string
	PostID       int64 // set only for state stored
	BooruMD5     string
	StoredSHA256 string
	Sample       *ArtifactRef
}

// ---- Asset detail --------------------------------------------------------------------

// AssetDetail is GET /v1/assets/{id}.
type AssetDetail struct {
	ID              string        `json:"id"`
	SourceType      string        `json:"source_type"`
	Lifecycle       string        `json:"lifecycle"`
	Generation      int64         `json:"generation"`
	CurrentRevision int           `json:"current_revision"`
	CreatedAt       time.Time     `json:"created_at"`
	Integrity       *Integrity    `json:"integrity,omitempty"`
	Revisions       []Revision    `json:"revisions"`
	Attributes      Attributes    `json:"attributes"`
	Tags            TagProvenance `json:"tags"`
	Jobs            []JobRef      `json:"jobs"`
	// GraphNodeID is the asset's image node in the knowledge graph (S7b;
	// absent until the semantic pipeline created it).
	GraphNodeID *string           `json:"graph_node_id,omitempty"`
	Links       map[string]string `json:"links"`
}

// Integrity is the watchdog status of the current revision.
type Integrity struct {
	Status         string     `json:"status"`
	Quarantined    bool       `json:"quarantined"`
	Orphaned       bool       `json:"orphaned"`
	LastSeenAt     *time.Time `json:"last_seen_at,omitempty"`
	LastVerifiedAt *time.Time `json:"last_verified_at,omitempty"`
	DeletionIntent bool       `json:"deletion_intent_open"`
}

// Revision is one asset revision with its storage record.
type Revision struct {
	Revision  int       `json:"revision"`
	Lifecycle string    `json:"lifecycle"`
	SHA256    string    `json:"sha256"`
	SizeBytes int64     `json:"size_bytes"`
	CreatedAt time.Time `json:"created_at"`
	Storage   *Storage  `json:"storage,omitempty"`
}

// Storage is the permanent storage record of a revision.
type Storage struct {
	State          string     `json:"state"`
	BooruInstance  string     `json:"booru_instance_id"`
	ExternalPostID *int64     `json:"external_post_id,omitempty"`
	MediaType      string     `json:"media_type"`
	StoredSHA256   string     `json:"stored_sha256,omitempty"`
	StoredSize     *int64     `json:"stored_size,omitempty"`
	BooruMD5       string     `json:"booru_md5,omitempty"`
	Transformed    *bool      `json:"transformed,omitempty"`
	Provenance     string     `json:"provenance,omitempty"`
	VerifiedAt     *time.Time `json:"verified_at,omitempty"`
}

// Attributes are the objective measurements of the revisions.
type Attributes struct {
	Measurements []Measurement `json:"measurements"`
}

// Luma holds relative luminance statistics in [0, 1].
type Luma struct {
	Mean   float64 `json:"mean"`
	Median float64 `json:"median"`
	P05    float64 `json:"p05"`
	P95    float64 `json:"p95"`
	StdDev float64 `json:"stddev"`
}

// Measurement is one image_measurements row with its classifications.
type Measurement struct {
	AlgorithmVersion string           `json:"algorithm_version"`
	Revision         int              `json:"revision"`
	EXIFOrientation  int              `json:"exif_orientation"`
	OrientedWidth    int              `json:"oriented_width"`
	OrientedHeight   int              `json:"oriented_height"`
	Aspect           string           `json:"aspect"`
	AspectRatio      float64          `json:"aspect_ratio"`
	Orientation      string           `json:"orientation"`
	AlphaMode        string           `json:"alpha_mode"`
	OpaqueFraction   float64          `json:"opaque_fraction"`
	ColorAssumption  string           `json:"color_assumption"`
	Luma             *Luma            `json:"luma"`
	MeasuredAt       time.Time        `json:"measured_at"`
	JobID            string           `json:"job_id,omitempty"`
	Classifications  []Classification `json:"classifications"`
}

// Classification is a measurement's categories under a policy version.
type Classification struct {
	PolicyVersion    string   `json:"policy_version"`
	BrightnessClass  string   `json:"brightness_class"`
	OrientationClass string   `json:"orientation_class"`
	TechnicalTags    []string `json:"technical_tags"`
}

// TagProvenance separates where tags come from.
type TagProvenance struct {
	Booru *BooruTags `json:"booru"`
	// BooruWithheld: the post's tags (and booeluo's writeback tags) are not
	// shown to a non-administrator whose upload did not create the post.
	BooruWithheld bool           `json:"booru_withheld,omitempty"`
	Technical     []TechnicalTag `json:"technical"`
	Writeback     []WritebackTag `json:"writeback"`
}

// BooruTags are the post's tags as last read into Processing metadata.
type BooruTags struct {
	Tags       []string          `json:"tags"`
	TagTypes   map[string]string `json:"tag_types"`
	ObservedAt *time.Time        `json:"observed_at,omitempty"`
}

// TechnicalTag is a tag proposed by an attribute policy (never adopted
// automatically).
type TechnicalTag struct {
	Tag           string `json:"tag"`
	PolicyVersion string `json:"policy_version"`
	Adopted       bool   `json:"adopted"`
}

// WritebackTag is a tag booeluo added through the guarded writeback.
type WritebackTag struct {
	Tag     string    `json:"tag"`
	Domain  string    `json:"domain"`
	State   string    `json:"state"`
	AddedAt time.Time `json:"added_at"`
}

// JobRef is a job of the asset visible to the viewer.
type JobRef struct {
	ID          string    `json:"id"`
	State       string    `json:"state"`
	PlanVersion string    `json:"plan_version"`
	Revision    int       `json:"asset_revision"`
	CreatedAt   time.Time `json:"created_at"`
	Path        string    `json:"path"`
}

// ---- Upload receipts ------------------------------------------------------------------

// Receipt is one upload accepted for the caller.
type Receipt struct {
	IdempotencyKey string            `json:"idempotency_key"`
	Batch          *string           `json:"batch"`
	JobID          string            `json:"job_id"`
	State          string            `json:"state"`
	AssetID        string            `json:"asset_id"`
	AssetRevision  int               `json:"asset_revision"`
	PlanVersion    string            `json:"plan_version"`
	Input          ReceiptInput      `json:"input"`
	StorageState   string            `json:"storage_state,omitempty"`
	OriginalFilename string `json:"original_filename,omitempty"`
	ResolvedAssetID string `json:"resolved_asset_id,omitempty"`
	ResolvedRevision int `json:"resolved_asset_revision,omitempty"`
	ExactReused bool `json:"exact_reused,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	Links          map[string]string `json:"links"`
}

// ReceiptInput is the accepted input's identity.
type ReceiptInput struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// ReceiptQuery selects the caller's receipts.
type ReceiptQuery struct {
	Principal      string
	Scope          string
	IdempotencyKey string
	Batch          string
	// After continues after (CreatedAt, JobID) exclusive, newest first.
	AfterAt time.Time
	AfterID string
	Limit   int
}

// ---- System views -------------------------------------------------------------------------

// Usage aggregates provider requests; costs are decimal strings.
type Usage struct {
	Requests            int    `json:"requests"`
	Succeeded           int    `json:"succeeded"`
	Failed              int    `json:"failed"`
	Unknown             int    `json:"unknown"`
	NotSent             int    `json:"not_sent"`
	ActualUSD           string `json:"actual_usd"`
	EstimatedUSD        string `json:"estimated_usd"`
	UnknownCostRequests int    `json:"unknown_cost_requests"`
	FreeModelRequests   int    `json:"free_model_requests"`
}

// ProviderProfile is one registered profile with its usage.
type ProviderProfile struct {
	ID         string         `json:"id"`
	Capability string         `json:"capability"`
	Model      string         `json:"model,omitempty"`
	Version    string         `json:"version,omitempty"`
	Config     map[string]any `json:"config"`
	CreatedAt  time.Time      `json:"created_at"`
	Usage      Usage          `json:"usage"`
}

// Providers is the provider view.
type Providers struct {
	GeneratedAt      time.Time         `json:"generated_at"`
	Window           string            `json:"window"`
	ProvidersEnabled bool              `json:"providers_enabled"`
	Profiles         []ProviderProfile `json:"profiles"`
	UnprofiledUsage  Usage             `json:"unprofiled_usage"`
	Totals           Usage             `json:"totals"`
}

// Outbox counts one backend's outbox rows.
type Outbox struct {
	Pending           int        `json:"pending"`
	Claimed           int        `json:"claimed"`
	Dead              int        `json:"dead"`
	PublishedLastHour int        `json:"published_last_hour"`
	OldestPendingAt   *time.Time `json:"oldest_pending_at,omitempty"`
}

// RouteRevision is a messaging route revision of a backend.
type RouteRevision struct {
	Revision    int       `json:"revision"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

// BackendDB is the PostgreSQL side of a messaging backend.
type BackendDB struct {
	Name   string          `json:"name"`
	Routes []RouteRevision `json:"routes"`
	Outbox Outbox          `json:"outbox"`
}

// StorageView is the PostgreSQL side of the storage view.
type StorageView struct {
	Integrity struct {
		ByStatus            map[string]int `json:"by_status"`
		Quarantined         int            `json:"quarantined"`
		Orphaned            int            `json:"orphaned"`
		OpenDeletionIntents int            `json:"open_deletion_intents"`
		LastScanAt          *time.Time     `json:"last_scan_at,omitempty"`
	} `json:"integrity"`
	Staging struct {
		RetainedInputs int   `json:"retained_inputs"`
		RetainedBytes  int64 `json:"retained_bytes"`
	} `json:"staging"`
	Artifacts struct {
		ByProfile  []ArtifactProfile `json:"by_profile"`
		TotalBytes int64             `json:"total_bytes"`
	} `json:"artifacts"`
	StorageStates map[string]int `json:"storage_states"`
}

// ArtifactProfile counts active artifacts of a preprocess profile.
type ArtifactProfile struct {
	Profile string `json:"profile"`
	Count   int    `json:"count"`
	Bytes   int64  `json:"bytes"`
}

// Events are recent safe events.
type Events struct {
	Failures  []FailureEvent   `json:"failures"`
	Lifecycle []LifecycleEvent `json:"lifecycle"`
	Incidents []IncidentEvent  `json:"incidents"`
}

// FailureEvent is a recorded step failure (safe code and message only).
type FailureEvent struct {
	At      time.Time `json:"at"`
	JobID   string    `json:"job_id"`
	Step    string    `json:"step"`
	Attempt int       `json:"attempt"`
	Code    string    `json:"code"`
	Class   string    `json:"class,omitempty"`
	Message string    `json:"message,omitempty"`
}

// LifecycleEvent is a lifecycle transition.
type LifecycleEvent struct {
	At       time.Time `json:"at"`
	AssetID  string    `json:"asset_id"`
	Revision *int      `json:"revision,omitempty"`
	From     string    `json:"from,omitempty"`
	To       string    `json:"to"`
	Reason   string    `json:"reason"`
	Actor    string    `json:"actor"`
}

// IncidentEvent is a writeback incident.
type IncidentEvent struct {
	At     time.Time `json:"at"`
	ID     string    `json:"id"`
	Kind   string    `json:"kind"`
	PostID int64     `json:"post_id"`
	Open   bool      `json:"open"`
}

// ---- Search catalog (S7b) --------------------------------------------------------

// SearchCatalog is GET /v1/search/spaces: the registered vector spaces
// with their member profiles and the rerank profiles a search may name.
// Identity only: no endpoint, credential or provider configuration.
type SearchCatalog struct {
	Spaces         []SearchSpace `json:"spaces"`
	RerankProfiles []ProfileRef  `json:"rerank_profiles"`
}

// SearchSpace is one immutable vector space.
type SearchSpace struct {
	ID          string        `json:"id"`
	Dimension   int           `json:"dimension"`
	Metric      string        `json:"metric"`
	Description string        `json:"description"`
	Members     []SpaceMember `json:"members"`
}

// SpaceMember binds an embedding profile into a space with a role.
type SpaceMember struct {
	ProfileID   string   `json:"profile_id"`
	Role        string   `json:"role"`
	InputScopes []string `json:"input_scopes"`
}

// ProfileRef names a provider profile.
type ProfileRef struct {
	ID         string `json:"id"`
	Capability string `json:"capability"`
}

// AIStatus is the non-secret AI status of the installation (GET
// /v1/system/ai): whether AI is enabled, which capabilities are configured
// and ready, the budget summary and which processing plans new uploads may
// select. It never carries a credential, a key file path, an endpoint URL
// or a header.
type AIStatus struct {
	Enabled      bool           `json:"enabled"`
	GeneratedAt  time.Time      `json:"generated_at"`
	Capabilities []AICapability `json:"capabilities"`
	Plans        []AIPlan       `json:"plans"`
	DefaultPlan  string         `json:"default_plan"`
	Search       AISearch       `json:"search"`
	Budget       []AIBudget     `json:"budget"`
}

// AI blocked codes.
const (
	AIBlockedDisabled          = "ai_disabled"
	AIBlockedNotConfigured     = "not_configured"
	AIBlockedProviderConfig    = "provider_config"
	AIBlockedBudgetExhausted   = "budget_exhausted"
	AIBlockedBudgetUnavailable = "budget_unavailable"
	AIBlockedWorkerUnavailable = "worker_unavailable"
)

// AICapabilityNames are the capabilities reported, in order.
var AICapabilityNames = []string{"vision", "embedding", "rerank", "regions", "compare"}

// AICapability is one capability's assignment and readiness.
type AICapability struct {
	Capability    string `json:"capability"`
	Configured    bool   `json:"configured"`
	Ready         bool   `json:"ready"`
	ProfileID     string `json:"profile_id"`
	Model         string `json:"model"`
	Connection    string `json:"connection"`
	BlockedReason string `json:"blocked_reason"`
	BlockedCode   string `json:"blocked_code"`
}

// AIPlan is one upload plan and whether new jobs may select it.
type AIPlan struct {
	Version   string `json:"version"`
	AI        bool   `json:"ai"`
	Available bool   `json:"available"`
	Reason    string `json:"reason"`
}

// AISearch names what a search client needs for text queries.
type AISearch struct {
	TextQuery       bool   `json:"text_query"`
	SpaceID         string `json:"space_id"`
	QueryProfileID  string `json:"query_profile_id"`
	RerankProfileID string `json:"rerank_profile_id"`
}

// AIBudget summarizes one budget account.
type AIBudget struct {
	Account             string `json:"account"`
	Available           bool   `json:"available"`
	CapUSD              string `json:"cap_usd"`
	SettledUSD          string `json:"settled_usd"`
	ReservedUSD         string `json:"reserved_usd"`
	UnresolvedUSD       string `json:"unresolved_usd"`
	RemainingUSD        string `json:"remaining_usd"`
	Attempts            int    `json:"attempts"`
	MaxAttempts         int    `json:"max_attempts"`
	OpenReservations    int    `json:"open_reservations"`
	UnknownReservations int    `json:"unknown_reservations"`
	BlockedReason       string `json:"blocked_reason"`
}
