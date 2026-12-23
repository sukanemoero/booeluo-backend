package semantic

import "github.com/sukanemoero/booeluo-backend/internal/core/evidence"

// DefaultPolicyVersion names DefaultPolicy.
const DefaultPolicyVersion = "fusion.v2"

// DefaultPolicy is the provisional fusion policy shared by the snapshot
// step (worker-attributes) and the API (cmd/api): computed unscored
// technical facts (attributes technical tags) are adopted; a scored kind
// adopts only above its threshold; unscored model tags (vision) stay
// candidates until a human confirms them, labeled model_unscored so they
// may be used in retrieval/rerank text (lead decision after C1 live run
// 1) but never adopted for writeback or identity. Changing it is a new
// version (Reconcile re-fuses).
//
// fusion.v2: RetrieveModelUnscored (fusion.v1 had none).
func DefaultPolicy() Policy {
	return Policy{Version: DefaultPolicyVersion, AcceptComputedUnscored: true, RetrieveModelUnscored: true,
		Thresholds: map[evidence.ScoreKind]Threshold{
			evidence.ScoreTaggerProbability: {Value: 0.7},
			evidence.ScoreModelConfidence:   {Value: 0.8},
		}}
}
