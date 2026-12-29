package jobs

import (
	"errors"
	"fmt"
	"strconv"
)

const ReprocessScope = "POST/v1/assets/reprocess"

var ErrRepairIneligible = errors.New("repair source or capability is not eligible")

// ReprocessRequest describes an explicit current-revision repair or
// reprocess. The caller cannot submit an arbitrary plan document.
type ReprocessRequest struct {
	Principal    string
	Admin        bool
	AssetID      string
	Revision     int
	Generation   int64
	Target       string
	SourceJobID  string
	SourceStepID string
	Key          string
	TraceID      string
	Bindings     SemanticBindings
}

// IntentHash excludes current configuration; a replay always returns the
// original bound plan and cannot silently become a different request.
func (r ReprocessRequest) IntentHash() [32]byte {
	return RequestHash("asset-reprocess.v1", r.AssetID, strconv.Itoa(r.Revision),
		strconv.FormatInt(r.Generation, 10), r.Target, r.SourceJobID, r.SourceStepID)
}

// CoreReprocessJobID reserves a stable job identity before Security/Core
// redemption. It is owner/scope/key scoped; possession of the ID conveys
// no authority. Changing the intent under the same key is a conflict.
func CoreReprocessJobID(principal,key string) string {
	h:=RequestHash("core-reprocess-job.v1",principal,ReprocessScope,key)
	h[6]=(h[6]&0x0f)|0x50
	h[8]=(h[8]&0x3f)|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x",h[0:4],h[4:6],h[6:8],h[8:10],h[10:16])
}

// CoreProfileTarget is the initial reviewed provider-backed apply surface.
// Region branches and comparison selection need additional prerequisite
// and candidate-space wiring before being exposed through this contract.
func CoreProfileTarget(target string) bool {
	switch target {
	case P2VisionStep, P2ContentRatingStep, P2EmbedImageStep, P2EmbedSemanticStep,
		P2EmbedAffectiveStep, P2EmbedSubjectStep, P2EmbedEnrichedStep:
		return true
	}
	return false
}

// CoreNativeProfileTarget enables only plans whose complete prerequisite
// and result paths support native originals. Whole-image indexing uses the
// native direct-vector index contract, never the legacy global graph.
func CoreNativeProfileTarget(target string) bool {
	switch target {
	case P2VisionStep, P2ContentRatingStep, P2EmbedImageStep, P2EmbedSemanticStep, P2EmbedAffectiveStep, P2EmbedSubjectStep, P2EmbedEnrichedStep:
		return true
	}
	return false
}

func (r ReprocessRequest) CoreIntentHash(resourceID, revisionID int64) [32]byte {
	h := r.IntentHash()
	return RequestHash("core-profile-apply.v1", string(h[:]), strconv.FormatInt(resourceID, 10), strconv.FormatInt(revisionID, 10))
}

func (r ReprocessRequest) ValidateCoreIntent(resourceID, revisionID int64) error {
	hasSource := r.SourceJobID != "" || r.SourceStepID != ""
	validSource := !hasSource || (ValidTraceID(r.SourceJobID) && ValidTraceID(r.SourceStepID))
	if !CoreProfileTarget(r.Target) || !ValidTraceID(r.AssetID) || r.Revision < 1 || r.Generation < 1 ||
		!identityRe.MatchString(r.Principal) || !identityRe.MatchString(r.Key) ||
		(r.TraceID != "" && !ValidTraceID(r.TraceID)) || r.Admin || !validSource ||
		resourceID < 1 || revisionID < 1 {
		return ErrInvalidArgument
	}
	return nil
}
