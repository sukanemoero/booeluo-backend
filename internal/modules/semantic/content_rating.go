package semantic

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
)

// currentRatingRequests reads the newest classification per model profile.
// An omitted, failed or lower rating is also a result: it retires that
// profile's previous category evidence from fusion, without deleting the
// immutable observations. Other profiles retain their independent evidence.
// The caller must pass latestFirst order, exactly as used by Fuse.
func currentRatingRequests(ordered []Obs) map[string]string {
	requests := make(map[string]string)
	// Once dedicated evidence exists, inline legacy categories and older
	// dedicated requests are historical, not active moderation evidence.
	if s, o := latestIndependentRating(ordered); s != nil {
		if s.HasDetails() {
			requests[o.SourceRef] = o.RequestRef
		}
		return requests
	}
	for _, o := range ordered {
		if o.Kind != evidence.KindClassification || o.SourceKind != evidence.SourceModel {
			continue
		}
		if _, seen := requests[o.SourceRef]; seen {
			continue
		}
		requests[o.SourceRef] = ""
		if s := contentrating.FromClassification(o.Value); s != nil && s.HasDetails() {
			requests[o.SourceRef] = o.RequestRef
		}
	}
	return requests
}

func currentRatingTag(o Obs, v tagValue, requests map[string]string) bool {
	return o.Kind == evidence.KindTag && o.RequestRef != "" && requests[o.SourceRef] == o.RequestRef &&
		(v.Namespace == "" || v.Namespace == "general") && contentrating.IsCategory(v.Tag) &&
		o.ScoreKind == evidence.ScoreNone && o.RawScore == nil
}
