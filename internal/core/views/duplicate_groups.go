package views

type DuplicateGroupMember struct {
	AssetID  string `json:"asset_id"`
	Revision int    `json:"revision"`
}

type DuplicateGroup struct {
	ID      string                 `json:"id"`
	Version string                 `json:"version"`
	Reason  string                 `json:"reason"`
	Members []DuplicateGroupMember `json:"members"`
}

type DuplicateResolution string

func (r DuplicateResolution) Valid() bool {
	switch r {
	case "keep_all", "versions", "dismiss":
		return true
	default:
		return false
	}
}
