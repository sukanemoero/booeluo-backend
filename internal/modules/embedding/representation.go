package embedding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

var ErrNoRepresentationEvidence = errors.New("no applicable representation evidence")

// RepresentationVersion changes whenever the document serialization or
// eligibility policy changes. It is included in the immutable profile id.
func RepresentationVersion(name string) (string, error) {
	switch name {
	case "semantic":
		return "semantic-document.v1", nil
	case "affective":
		return "affective-document.v1", nil
	case "subject":
		return "subject-document.v1", nil
	case "region":
		return "region-image-1024.v1", nil
	case "enriched":
		return "enriched-whole-1536.v1", nil
	default:
		return "", fmt.Errorf("%w: unknown representation", jobs.ErrInvalidArgument)
	}
}

// BuiltInput is an application-owned input, not a model-selected identity.
// Audit fields must never carry text content or bytes of an image.
type BuiltInput struct {
	Input        vectors.Input
	Items        []provider.EmbedItem
	RequestClass string
	Digest       [32]byte
	Summary      map[string]any
	Purpose      string
}

type VectorInputBuilder interface {
	Build(ctx context.Context, ref content.RevisionRef) (BuiltInput, error)
}

type SnapshotReader interface {
	CurrentSnapshot(context.Context, string, int) (evidence.Snapshot, error)
}

// SnapshotBuilder builds both text representations with a shared source
// reader, validation, document bound and input identity.
type SnapshotBuilder struct {
	Name      string
	Snapshots SnapshotReader
}

func (b SnapshotBuilder) Build(ctx context.Context, ref content.RevisionRef) (BuiltInput, error) {
	if b.Snapshots == nil {
		return BuiltInput{}, errors.New("representation snapshot reader missing")
	}
	sn, err := b.Snapshots.CurrentSnapshot(ctx, ref.AssetID, ref.Revision)
	if errors.Is(err, jobs.ErrNotFound) {
		return BuiltInput{}, worker.Permanent("representation_snapshot_missing", "no semantic snapshot is available", err)
	}
	if err != nil {
		return BuiltInput{}, worker.Transient("store_unavailable", "read semantic snapshot failed", err)
	}
	if sn.Subject != ref || !content.ValidUUID(sn.ID) {
		return BuiltInput{}, fmt.Errorf("%w: snapshot source mismatch", jobs.ErrInputInvalidated)
	}
	text, err := RepresentationText(b.Name, sn.Content)
	if errors.Is(err, ErrNoRepresentationEvidence) {
		return BuiltInput{}, representationFailure(err)
	}
	if err != nil {
		return BuiltInput{}, worker.Permanent("representation_invalid", "snapshot representation is invalid", err)
	}
	sum := sha256.Sum256([]byte(text))
	input := vectors.Input{Scope: vectors.ScopeText, Source: &ref, SnapshotID: sn.ID, TextDigest: sum, TextKind: vectors.TextSnapshot}
	if err := input.Validate(); err != nil {
		return BuiltInput{}, err
	}
	version, _ := RepresentationVersion(b.Name)
	return BuiltInput{Input: input, Items: []provider.EmbedItem{{Text: text}}, RequestClass: "embedding.text_document",
		Digest:  providerstep.InputDigest(sn.ID, version, hex.EncodeToString(sum[:])),
		Summary: map[string]any{"texts": 1, "bytes": len(text), "representation": b.Name, "snapshot_id": sn.ID},
		Purpose: "snapshot text embedding"}, nil
}

// RepresentationText is pure and deterministic. Only retrieval-eligible
// fused tags are indexed. Facets and impressions cannot reintroduce a
// human-rejected tag or turn a subjective interpretation into a fact.
func RepresentationText(name string, raw []byte) (string, error) {
	if name != "semantic" && name != "affective" {
		return "", fmt.Errorf("%w: not a snapshot text representation", jobs.ErrInvalidArgument)
	}
	if len(raw) == 0 || len(raw) > evidence.MaxSnapshotBytes {
		return "", fmt.Errorf("%w: snapshot content bound", jobs.ErrInvalidArgument)
	}
	var c semantic.Content
	if err := json.Unmarshal(raw, &c); err != nil {
		return "", fmt.Errorf("%w: malformed snapshot content", jobs.ErrInvalidArgument)
	}
	rejected := map[string]bool{}
	for _, t := range c.Suppressed {
		rejected[tagKey(t.Tag)] = true
	}
	eligible := map[string]bool{}
	var adopted, candidates []string
	for _, group := range [][]semantic.Tag{c.Tags, c.TagCandidates} {
		for _, t := range group {
			k := tagKey(t.Tag)
			if k == "" || rejected[k] || !semantic.RetrievalState(t.State) {
				continue
			}
			// Facets in v2 are general tags; other namespaces still belong
			// in the ordinary semantic document, not impression evidence.
			if t.Namespace == "general" {
				eligible[k] = true
			}
			v := strings.ReplaceAll(k, "_", " ")
			if t.State == semantic.StateModelUnscored {
				candidates = append(candidates, v)
			} else {
				adopted = append(adopted, v)
			}
		}
	}
	var lines []string
	var validUnderstandings, retainedImpressions, eligibleImpressions int
	appendLine := func(label, value string) {
		if value = cleanText(value); value != "" {
			lines = append(lines, label+": "+value)
		}
	}
	if name == "semantic" {
		if c.Caption != nil {
			appendLine("Caption", c.Caption.Text)
		}
		appendLine("Adopted tags", joinUnique(adopted))
		appendLine("Unverified model tags", joinUnique(candidates))
	}
	// A snapshot may retain classifications from several immutable model
	// profiles. Preserve each valid candidate, deduplicate equivalent lines,
	// do not present consensus or infer identity. Source IDs are not text.
	for _, cl := range c.Classifications {
		if cl.SourceKind != string(evidence.SourceModel) {
			continue
		}
		var v provider.Classification
		if json.Unmarshal(cl.Value, &v) != nil || v.Understanding == nil || provider.ValidateClassification(v) != nil {
			continue
		}
		u, err := provider.NormalizeUnderstanding(*v.Understanding)
		if err != nil {
			continue
		}
		validUnderstandings++
		retainedImpressions += len(u.Impressions)
		if name == "semantic" {
			for _, f := range u.Facets {
				if f.State != "present" {
					continue
				}
				var tags []string
				for _, tag := range f.Tags {
					if eligible[tagKey(tag)] {
						tags = append(tags, strings.ReplaceAll(tag, "_", " "))
					}
				}
				appendLine("Unverified "+strings.ReplaceAll(f.Dimension, "_", " "), joinUnique(tags))
			}
		} else {
			for _, p := range u.Impressions {
				allowed := len(p.EvidenceTags) > 0
				for _, tag := range p.EvidenceTags {
					if !eligible[tagKey(tag)] || rejected[tagKey(tag)] {
						allowed = false
						break
					}
				}
				for _, tag := range p.Tags {
					if rejected[tagKey(tag)] {
						allowed = false
						break
					}
				}
				if !allowed {
					continue
				}
				eligibleImpressions++
				appendLine("Subjective "+p.Kind, cleanText(p.Description)+"; concepts: "+joinUnique(p.Tags)+"; visible cues: "+joinUnique(p.EvidenceTags))
			}
		}
	}
	// Sorting and whole-line truncation make digest insensitive to ordering.
	// Preserve the caption and grouped tags ahead of lower priority facets.
	if name == "semantic" {
		// Stable ordering of facets without moving the basic caption/tags.
		n := 0
		for n < len(lines) && (strings.HasPrefix(lines[n], "Caption:") || strings.HasPrefix(lines[n], "Adopted tags:") || strings.HasPrefix(lines[n], "Unverified model tags:")) {
			n++
		}
		slices.Sort(lines[n:])
	} else {
		slices.Sort(lines)
	}
	var out strings.Builder
	seen := map[string]bool{}
	for _, line := range lines {
		if seen[line] {
			continue
		}
		seen[line] = true
		if out.Len()+len(line)+1 > provider.MaxTextInputBytes {
			// A huge tag list should not erase a document that has evidence.
			// Cut at UTF-8 boundary and avoid emitting a partial word.
			remaining := provider.MaxTextInputBytes - out.Len() - 1
			if remaining > 32 {
				line = truncateText(line, remaining)
			} else {
				break
			}
		}
		if line == "" {
			continue
		}
		if out.Len() > 0 {
			out.WriteByte('\n')
		}
		out.WriteString(line)
	}
	if out.Len() == 0 {
		if name == "affective" {
			switch {
			case validUnderstandings == 0:
				return "", noEvidence("no_valid_understanding")
			case retainedImpressions == 0:
				return "", noEvidence("no_retained_impressions")
			case eligibleImpressions == 0:
				return "", noEvidence("impressions_not_eligible")
			}
		}
		return "", noEvidence("no_retrieval_text")
	}
	return out.String(), nil
}

func tagKey(s string) string { return strings.Join(strings.Fields(strings.ToLower(cleanText(s))), "_") }
func cleanText(s string) string {
	if !utf8.ValidString(s) {
		return ""
	}
	return strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)), " ")
}
func joinUnique(values []string) string {
	v := slices.Clone(values)
	slices.Sort(v)
	v = slices.Compact(v)
	return strings.Join(v, ", ")
}
func truncateText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	if n <= 0 {
		return ""
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	s = s[:n]
	if i := strings.LastIndexByte(s, ' '); i > 0 {
		s = s[:i]
	}
	return s
}
