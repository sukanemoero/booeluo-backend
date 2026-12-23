// Package evidence defines source-aware observations, their evidence links
// and immutable semantic snapshots (S1 contract).
//
// An Observation is one bounded, validated output about a stored revision
// (or one of its region artifacts): a classification, caption, tag
// candidate, comparison judgement, OCR text, entity candidate... It always
// records who produced it (SourceKind + SourceRef), the raw score with its
// kind (never averaged into a fabricated probability) and the producing
// attempt. Tags that this pipeline wrote to the Booru and later read back
// are SourcePipelineReadback, never new independent evidence.
//
// A Snapshot binds a deterministic set of adopted observations under a
// policy version. New evidence or a human correction creates a new
// snapshot version; snapshots are never edited.
package evidence

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Kind is the type of an observation.
type Kind string

// Observation kinds.
const (
	KindClassification  Kind = "classification"
	KindContentRating   Kind = "content_rating"
	KindCaption         Kind = "caption"
	KindTag             Kind = "tag"
	KindTechnicalTag    Kind = "technical_tag"
	KindComparison      Kind = "comparison"
	KindOCRText         Kind = "ocr_text"
	KindEntityCandidate Kind = "entity_candidate"
	KindRegion          Kind = "region"
)

// Valid reports whether k is known.
func (k Kind) Valid() bool {
	switch k {
	case KindClassification, KindCaption, KindTag, KindTechnicalTag, KindComparison, KindOCRText,
		KindEntityCandidate, KindRegion, KindContentRating:
		return true
	}
	return false
}

// SourceKind is who produced an observation.
type SourceKind string

// Source kinds.
const (
	SourceModel            SourceKind = "model"
	SourceComputed         SourceKind = "computed"
	SourceHuman            SourceKind = "human"
	SourceBooru            SourceKind = "booru_source"
	SourcePipelineReadback SourceKind = "pipeline_readback"
)

// Valid reports whether s is known.
func (s SourceKind) Valid() bool {
	switch s {
	case SourceModel, SourceComputed, SourceHuman, SourceBooru, SourcePipelineReadback:
		return true
	}
	return false
}

// ScoreKind states what a raw score means; scores of different kinds are
// never combined arithmetically.
type ScoreKind string

// Score kinds.
const (
	ScoreNone              ScoreKind = "none"
	ScoreCosineSimilarity  ScoreKind = "cosine_similarity"
	ScoreDistance          ScoreKind = "distance"
	ScoreRerankRelevance   ScoreKind = "rerank_relevance"
	ScoreModelConfidence   ScoreKind = "model_confidence_uncalibrated"
	ScoreTaggerProbability ScoreKind = "tagger_probability_uncalibrated"
	ScoreRank              ScoreKind = "rank"
	ScoreMeasurement       ScoreKind = "measurement"
)

// Valid reports whether s is known.
func (s ScoreKind) Valid() bool {
	switch s {
	case ScoreNone, ScoreCosineSimilarity, ScoreDistance, ScoreRerankRelevance, ScoreModelConfidence,
		ScoreTaggerProbability, ScoreRank, ScoreMeasurement:
		return true
	}
	return false
}

// Bounds.
const (
	MaxValueBytes    = 32 << 10
	MaxSnapshotBytes = 64 << 10
	MaxSnapshotObs   = 1000
	MaxNoteLen       = 512
)

var refRe = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`)

// Observation is one source-aware output about a stored revision.
type Observation struct {
	ID      string
	Subject content.RevisionRef
	// ArtifactID optionally narrows the subject to a region artifact.
	ArtifactID string
	Kind       Kind
	SourceKind SourceKind
	// SourceRef is the provider profile ID, algorithm version or human
	// principal that produced the observation.
	SourceRef string
	// RequestRef optionally references the provider request record.
	RequestRef string
	// Value is the bounded, schema-validated JSON object (e.g. {"tag":
	// "...","namespace":"general"} or a comparison judgement with
	// supporting/conflicting/unobservable evidence and a verdict of
	// likely_same / likely_different / inconclusive).
	Value     json.RawMessage
	ScoreKind ScoreKind
	// RawScore is nil exactly when ScoreKind is none.
	RawScore *float64
}

// Validate checks the observation.
func (o Observation) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: observation: %s", jobs.ErrInvalidArgument, fmt.Sprintf(format, a...))
	}
	if o.ID != "" && !content.ValidUUID(o.ID) {
		return bad("id must be a lowercase UUID")
	}
	if err := o.Subject.Validate(); err != nil {
		return err
	}
	if o.ArtifactID != "" && !content.ValidUUID(o.ArtifactID) {
		return bad("artifact id must be a lowercase UUID")
	}
	if !o.Kind.Valid() {
		return bad("unknown kind %q", o.Kind)
	}
	if !o.SourceKind.Valid() {
		return bad("unknown source kind %q", o.SourceKind)
	}
	if !refRe.MatchString(o.SourceRef) {
		return bad("source reference is invalid")
	}
	if o.RequestRef != "" && !refRe.MatchString(o.RequestRef) {
		return bad("request reference is invalid")
	}
	if len(o.Value) == 0 {
		return bad("value is required")
	}
	if err := content.ValidObject(o.Value, MaxValueBytes, "observation value"); err != nil {
		return err
	}
	if !o.ScoreKind.Valid() {
		return bad("unknown score kind %q", o.ScoreKind)
	}
	if (o.ScoreKind == ScoreNone) != (o.RawScore == nil) {
		return bad("raw score is set exactly when the score kind is not none")
	}
	if o.RawScore != nil && (math.IsNaN(*o.RawScore) || math.IsInf(*o.RawScore, 0)) {
		return bad("raw score must be finite")
	}
	return nil
}

// Relation is how a reference bears on an observation.
type Relation string

// Relations.
const (
	Supporting   Relation = "supporting"
	Conflicting  Relation = "conflicting"
	Unobservable Relation = "unobservable"
)

// RefKind is the type of an evidence reference.
type RefKind string

// Reference kinds.
const (
	RefObservation   RefKind = "observation"
	RefArtifact      RefKind = "artifact"
	RefEmbedding     RefKind = "embedding"
	RefAssetRevision RefKind = "asset_revision"
	RefBooruPost     RefKind = "booru_post"
)

// Link references evidence of an observation. ObservationID may be empty
// when the link is passed with the observation it belongs to. References
// are always application-bound identities, never model-chosen URLs or
// paths.
type Link struct {
	ObservationID string
	Relation      Relation
	RefKind       RefKind
	RefID         string
	Note          string
}

// Validate checks the link.
func (l Link) Validate() error {
	if l.ObservationID != "" && !content.ValidUUID(l.ObservationID) {
		return fmt.Errorf("%w: evidence link: observation id must be a lowercase UUID", jobs.ErrInvalidArgument)
	}
	switch l.Relation {
	case Supporting, Conflicting, Unobservable:
	default:
		return fmt.Errorf("%w: evidence link: unknown relation %q", jobs.ErrInvalidArgument, l.Relation)
	}
	switch l.RefKind {
	case RefObservation, RefArtifact, RefEmbedding, RefAssetRevision, RefBooruPost:
	default:
		return fmt.Errorf("%w: evidence link: unknown reference kind %q", jobs.ErrInvalidArgument, l.RefKind)
	}
	if !refRe.MatchString(l.RefID) {
		return fmt.Errorf("%w: evidence link: reference id is invalid", jobs.ErrInvalidArgument)
	}
	if len(l.Note) > MaxNoteLen {
		return fmt.Errorf("%w: evidence link: note too long", jobs.ErrInvalidArgument)
	}
	return nil
}

// Snapshot is an immutable semantic snapshot of one stored revision.
type Snapshot struct {
	ID            string
	Subject       content.RevisionRef
	Version       int
	PolicyVersion string
	// ObservationIDs are the adopted observations (any order; the digest
	// sorts them).
	ObservationIDs []string
	// Content is the adopted canonical result (tags, caption, entity
	// references) as a JSON object.
	Content json.RawMessage
	// PreviousID is the snapshot this one supersedes ("" for the first).
	PreviousID string
}

// Validate checks the snapshot.
func (s Snapshot) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: snapshot: %s", jobs.ErrInvalidArgument, fmt.Sprintf(format, a...))
	}
	if err := s.Subject.Validate(); err != nil {
		return err
	}
	if s.Version < 1 {
		return bad("version must be positive")
	}
	if !content.ValidVersion(s.PolicyVersion) {
		return bad("policy version is invalid")
	}
	if len(s.ObservationIDs) > MaxSnapshotObs {
		return bad("at most %d observations", MaxSnapshotObs)
	}
	seen := map[string]bool{}
	for _, id := range s.ObservationIDs {
		if !content.ValidUUID(id) || seen[id] {
			return bad("observation id %q is invalid or duplicated", id)
		}
		seen[id] = true
	}
	if len(s.Content) == 0 {
		return bad("content is required")
	}
	if err := content.ValidObject(s.Content, MaxSnapshotBytes, "snapshot content"); err != nil {
		return err
	}
	for _, id := range []string{s.ID, s.PreviousID} {
		if id != "" && !content.ValidUUID(id) {
			return bad("snapshot ids must be lowercase UUIDs")
		}
	}
	if (s.Version == 1) != (s.PreviousID == "") {
		return bad("exactly the first version has no previous snapshot")
	}
	return nil
}

// InputDigest is the canonical digest of what the snapshot was built from
// (subject, policy and the sorted adopted observation IDs).
func (s Snapshot) InputDigest() [32]byte {
	ids := slices.Clone(s.ObservationIDs)
	slices.Sort(ids)
	f := []string{"semantic_snapshot_input.v1", s.Subject.AssetID, strconv.Itoa(s.Subject.Revision),
		string(s.Subject.StoredSHA256[:]), s.PolicyVersion, strconv.Itoa(len(ids))}
	return jobs.RequestHash(append(f, ids...)...)
}

// Store persists observations, links and snapshots; writes are fenced by
// the producing attempt's lease (human corrections use their own
// authorized path).
type Store interface {
	PutObservation(ctx context.Context, l jobs.Lease, o Observation, links []Link) (id string, err error)
	PutSnapshot(ctx context.Context, l jobs.Lease, s Snapshot) (id string, created bool, err error)
	CurrentSnapshot(ctx context.Context, assetID string, revision int) (Snapshot, error)
}
