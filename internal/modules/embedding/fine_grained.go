package embedding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// BatchInputBuilder is the common fan-in representation boundary. Each
// input remains individually identified; one provider request is not one
// concatenated document. The task's immutable job is available to bind
// region crops to its own detection manifest.
type BatchInputBuilder interface {
	BuildBatch(context.Context, content.RevisionRef, jobs.Job) ([]BuiltInput, error)
}

type BatchVectorCommitter interface {
	CompleteVectors(context.Context, jobs.Lease, []vectors.Embedding) error
}

type SubjectDocument struct{ Ref, Text string }

// SubjectDocuments never pools attributes across subjects or sources.
// Global human-rejected tags are conservatively omitted. Subject-local
// attributes are unverified model claims, not globally adopted tags.
func SubjectDocuments(raw []byte, visionProfile string) ([]SubjectDocument, error) {
	sources, err := provider.SubjectSources(raw)
	if err != nil {
		return nil, err
	}
	var selected *provider.SubjectSource
	for i := range sources {
		if visionProfile != "" && sources[i].ProfileID != visionProfile {
			continue
		}
		if selected != nil {
			return nil, fmt.Errorf("%w: ambiguous subject analysis source", jobs.ErrConflict)
		}
		selected = &sources[i]
	}
	if selected == nil {
		return nil, noEvidence("no_matching_subject_source")
	}
	var c semantic.Content
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	rejected := map[string]bool{}
	for _, t := range c.Suppressed {
		rejected[tagKey(t.Tag)] = true
	}
	var out []SubjectDocument
	for _, s := range selected.Analysis.Subjects {
		var lines []string
		for _, f := range s.Facets {
			if f.State != "present" {
				continue
			}
			var tags []string
			for _, tag := range f.Tags {
				if !rejected[tagKey(tag)] {
					tags = append(tags, strings.ReplaceAll(tag, "_", " "))
				}
			}
			if len(tags) > 0 {
				lines = append(lines, "Unverified "+f.Dimension+": "+joinUnique(tags))
			}
		}
		if len(lines) == 0 {
			continue
		}
		text := "Subject kind: " + s.Kind + "\n" + strings.Join(lines, "\n")
		if len(text) > provider.MaxTextInputBytes {
			return nil, fmt.Errorf("%w: subject document exceeds bound", jobs.ErrInvalidArgument)
		}
		out = append(out, SubjectDocument{Ref: provider.SubjectRef(selected.ObservationID, s.ID), Text: text})
	}
	if len(out) == 0 {
		if len(selected.Analysis.Subjects) == 0 {
			return nil, noEvidence("no_retained_subjects")
		}
		return nil, noEvidence("no_eligible_subject_facets")
	}
	return out, nil
}

func readRepresentationSnapshot(ctx context.Context, reader SnapshotReader, ref content.RevisionRef) (evidence.Snapshot, error) {
	if reader == nil {
		return evidence.Snapshot{}, errors.New("representation snapshot reader missing")
	}
	sn, err := reader.CurrentSnapshot(ctx, ref.AssetID, ref.Revision)
	if errors.Is(err, jobs.ErrNotFound) {
		return evidence.Snapshot{}, worker.Permanent("representation_snapshot_missing", "no semantic snapshot is available", err)
	}
	if err != nil {
		return evidence.Snapshot{}, worker.Transient("store_unavailable", "read semantic snapshot failed", err)
	}
	if sn.Subject != ref || !content.ValidUUID(sn.ID) {
		return evidence.Snapshot{}, fmt.Errorf("%w: snapshot source mismatch", jobs.ErrInputInvalidated)
	}
	return sn, nil
}
func representationFailure(err error) error {
	if errors.Is(err, ErrNoRepresentationEvidence) {
		return worker.Permanent("representation_no_evidence", noEvidenceMessage(err), err)
	}
	return worker.Permanent("representation_invalid", "snapshot representation is invalid", err)
}

type SubjectBuilder struct{ Snapshots SnapshotReader }

func (b SubjectBuilder) BuildBatch(ctx context.Context, ref content.RevisionRef, job jobs.Job) ([]BuiltInput, error) {
	sn, err := readRepresentationSnapshot(ctx, b.Snapshots, ref)
	if err != nil {
		return nil, err
	}
	plan, err := jobs.BoundPlan(job)
	if err != nil {
		return nil, err
	}
	docs, err := SubjectDocuments(sn.Content, jobs.BindingsOf(plan).Vision)
	if err != nil {
		return nil, representationFailure(err)
	}
	out := make([]BuiltInput, 0, len(docs))
	for _, d := range docs {
		sum := sha256.Sum256([]byte(d.Text))
		input := vectors.Input{Scope: vectors.ScopeText, Source: &ref, SnapshotID: sn.ID, TextDigest: sum, TextKind: vectors.TextSnapshot, SubjectRef: d.Ref}
		out = append(out, BuiltInput{Input: input, Items: []provider.EmbedItem{{Text: d.Text}}, RequestClass: "embedding.text_document", Digest: providerstep.InputDigest(sn.ID, d.Ref, hex.EncodeToString(sum[:])), Purpose: "subject text embedding"})
	}
	return out, nil
}

type EnrichedBuilder struct {
	Snapshots   SnapshotReader
	Derivatives providerstep.DerivativeSource
}

func (b EnrichedBuilder) BuildBatch(ctx context.Context, ref content.RevisionRef, _ jobs.Job) ([]BuiltInput, error) {
	sn, err := readRepresentationSnapshot(ctx, b.Snapshots, ref)
	if err != nil {
		return nil, err
	}
	text, err := RepresentationText("semantic", sn.Content)
	if err != nil {
		return nil, representationFailure(err)
	}
	if b.Derivatives == nil {
		return nil, errors.New("enriched derivative reader missing")
	}
	d, err := b.Derivatives.WholeImage(ctx, ref)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if d.Artifact.Source != ref || !content.ValidUUID(d.Artifact.ID) || d.Artifact.Synthetic || d.Artifact.Transform.Crop != nil {
		return nil, fmt.Errorf("%w: enriched derivative mismatch", jobs.ErrInputMismatch)
	}
	img, err := d.Image()
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	sum := sha256.Sum256([]byte(text))
	return []BuiltInput{{Input: vectors.Input{Scope: vectors.ScopeEnriched, Source: &ref, ArtifactID: d.Artifact.ID, SnapshotID: sn.ID, TextDigest: sum, TextKind: vectors.TextSnapshot}, Items: []provider.EmbedItem{{Text: text, Image: &img}}, RequestClass: "embedding.mixed", Digest: providerstep.InputDigest(sn.ID, d.Artifact.ID, hex.EncodeToString(d.Artifact.SHA256[:]), hex.EncodeToString(sum[:])), Purpose: "enriched image text embedding"}}, nil
}

type JobRegionReader interface {
	JobRegionArtifacts(context.Context, content.RevisionRef, string) ([]string, error)
}
type RegionDerivativeSource interface {
	RegionImage(context.Context, content.RevisionRef, string) (providerstep.Derivative, error)
}
type RegionBuilder struct {
	Regions     JobRegionReader
	Derivatives RegionDerivativeSource
}

func (b RegionBuilder) BuildBatch(ctx context.Context, ref content.RevisionRef, job jobs.Job) ([]BuiltInput, error) {
	if b.Regions == nil || b.Derivatives == nil {
		return nil, errors.New("region sources missing")
	}
	ids, err := b.Regions.JobRegionArtifacts(ctx, ref, job.ID)
	if err != nil {
		return nil, worker.Transient("store_unavailable", "read job region crops failed", err)
	}
	if len(ids) == 0 {
		return nil, representationFailure(noEvidence("no_job_region_artifacts"))
	}
	if len(ids) > jobs.P2V3MaxRegions {
		return nil, fmt.Errorf("%w: region batch exceeds plan bound", jobs.ErrInvalidArgument)
	}
	out := make([]BuiltInput, 0, len(ids))
	for _, id := range ids {
		d, err := b.Derivatives.RegionImage(ctx, ref, id)
		if err != nil {
			return nil, providerstep.DerivativeFailure(ctx, err)
		}
		if d.Artifact.Source != ref || d.Artifact.ID != id || d.Artifact.Synthetic || d.Artifact.Transform.Crop == nil {
			return nil, fmt.Errorf("%w: region derivative mismatch", jobs.ErrInputMismatch)
		}
		img, err := d.Image()
		if err != nil {
			return nil, providerstep.DerivativeFailure(ctx, err)
		}
		out = append(out, BuiltInput{Input: vectors.Input{Scope: vectors.ScopeRegion, Source: &ref, ArtifactID: id}, Items: []provider.EmbedItem{{Image: &img}}, RequestClass: "embedding.region_image", Digest: providerstep.InputDigest(id, hex.EncodeToString(d.Artifact.SHA256[:])), Purpose: "region image embedding"})
	}
	return out, nil
}
