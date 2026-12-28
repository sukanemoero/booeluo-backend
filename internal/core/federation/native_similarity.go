package federation

import "errors"

const NativeSimilarityScanLimit = 128
var ErrNativeVectorMissing = errors.New("no current native representation for the selected profile revision")

type NativeSimilarityRequest struct {
    ResourceID int64 `json:"core_resource_id"`
    RevisionID int64 `json:"core_revision_id"`
    Role string `json:"role"`
    TopK int `json:"top_k"`
}
func (r NativeSimilarityRequest) Validate() error {
    if r.ResourceID<1||r.RevisionID<1||r.TopK<1||r.TopK>20||(r.Role!="semantic"&&r.Role!="affective"&&r.Role!="embedding"){
        return ErrInvalidSnapshot
    }
    return nil
}

// Internal candidate, never returned as public JSON. The complete source
// must match a fresh descriptor from Core before a hit can be displayed.
type NativeSimilarityCandidate struct {
    Source NativeMediaSource
    Distance float64
}
type NativeSimilarityHit struct {
    PostID int64 `json:"post_id"`
    Distance float64 `json:"distance"`
}
type NativeSimilarityResult struct {
    OriginPostID int64 `json:"origin_post_id"`
    ResourceID int64 `json:"core_resource_id"`
    RevisionID int64 `json:"core_revision_id"`
    Role string `json:"role"`
    Complete bool `json:"complete"`
    Hits []NativeSimilarityHit `json:"hits"`
}
