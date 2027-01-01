package jobs

type AttentionReason string

const (
	AttentionUncertain AttentionReason = "uncertain"
	AttentionApproval  AttentionReason = "approval"
	AttentionRetryable AttentionReason = "retryable"
)

func (r AttentionReason) Valid() bool {
	switch r {
	case AttentionUncertain, AttentionApproval, AttentionRetryable:
		return true
	default:
		return false
	}
}

// AttentionQuery is scoped by the authenticated job viewer. NativeAssetIDs
// contains only current Core sources authorized for that same owner.
type AttentionQuery struct {
	Principal      string
	Admin          bool
	PostID         int64
	Reason         AttentionReason
	AfterAssetID   string
	AfterRevision  int
	Limit          int
	LegacyInstance string
	Native         bool
	NativeAssetIDs []string
}

func (q AttentionQuery) Validate() error {
	if q.Principal == "" || q.Limit < 1 || q.Limit > 100 || q.PostID < 0 ||
		(q.Reason != "" && !q.Reason.Valid()) ||
		(q.AfterAssetID == "" && q.AfterRevision != 0) ||
		(q.AfterAssetID != "" && (!ValidTraceID(q.AfterAssetID) || q.AfterRevision < 1)) {
		return ErrInvalidArgument
	}
	return nil
}

type AttentionImage struct {
	AssetID  string            `json:"asset_id"`
	Revision int               `json:"revision"`
	PostID   *int64            `json:"post_id"`
	JobCount int64             `json:"job_count"`
	Reasons  []AttentionReason `json:"reasons"`
}
