package semantic

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

// latestIndependentRating selects the newest valid dedicated result across
// profile revisions. Dedicated results replace legacy inline moderation,
// not ordinary understanding. A failed provider call commits no result;
// it therefore cannot silently reset a previous grade to General.
// Caller supplies latestFirst order, over active observations of one revision.
func latestIndependentRating(ordered []Obs) (*contentrating.Summary, Obs) {
	for _, o := range ordered {
		if o.Kind != evidence.KindContentRating || o.SourceKind != evidence.SourceModel || o.RequestRef == "" ||
			o.ScoreKind != evidence.ScoreNone || o.RawScore != nil {
			continue
		}
		if s := contentrating.FromClassification(o.Value); s != nil && s.AnalysisState == "succeeded" {
			return s, o
		}
	}
	return nil, Obs{}
}
