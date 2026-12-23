package provider

import (
	"encoding/json"
	"fmt"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// SubjectSource is an observation-local subject analysis carried by a
// snapshot. Its IDs are assigned by the application, not the model.
type SubjectSource struct {
	ObservationID   string
	ProfileID       string
	InputArtifactID string
	Analysis        SubjectAnalysis
}

// SubjectSources extracts complete v3 analyses without joining subjects
// from different observations. A snapshot may preserve several profiles.
// A malformed v3 source is an integrity error, not empty evidence.
func SubjectSources(raw []byte) ([]SubjectSource, error) {
	var snapshot struct {
		Classifications []struct {
			ObservationID string          `json:"observation_id"`
			SourceKind    string          `json:"source_kind"`
			SourceRef     string          `json:"source_ref"`
			Value         json.RawMessage `json:"value"`
		} `json:"classifications"`
	}
	if len(raw) == 0 || len(raw) > 64<<10 || json.Unmarshal(raw, &snapshot) != nil {
		return nil, fmt.Errorf("%w: invalid subject snapshot", jobs.ErrInvalidArgument)
	}
	out := make([]SubjectSource, 0)
	for _, c := range snapshot.Classifications {
		if c.SourceKind != "model" {
			continue
		}
		var v struct {
			Classification
			Taxonomy   string `json:"subject_taxonomy"`
			ArtifactID string `json:"subject_input_artifact_id"`
		}
		if err := json.Unmarshal(c.Value, &v); err != nil {
			return nil, fmt.Errorf("%w: invalid classification", jobs.ErrInvalidArgument)
		}
		if v.SubjectAnalysis == nil && v.Taxonomy == "" {
			continue
		}
		if v.SubjectAnalysis == nil || v.Taxonomy != SubjectTaxonomyVersion || !content.ValidUUID(c.ObservationID) || !content.ValidUUID(v.ArtifactID) || !jobs.ValidProfileID(c.SourceRef) || ValidateClassification(v.Classification) != nil {
			return nil, fmt.Errorf("%w: invalid subject source", jobs.ErrInvalidArgument)
		}
		a, err := NormalizeSubjectAnalysis(*v.SubjectAnalysis)
		if err != nil {
			return nil, err
		}
		out = append(out, SubjectSource{ObservationID: c.ObservationID, ProfileID: c.SourceRef, InputArtifactID: v.ArtifactID, Analysis: a})
	}
	return out, nil
}
