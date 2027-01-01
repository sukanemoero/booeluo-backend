package knowledge

type CharacterQuery struct {
	Search         string
	ID             string
	With           string
	After          string
	Limit          int
	LegacyInstance string
}

type Character struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Aliases       []string `json:"aliases"`
	Works         []string `json:"works"`
	CoverAssetID  string   `json:"cover_asset_id"`
	CoverRevision int      `json:"cover_revision"`
}

type CharacterImage struct {
	AssetID  string `json:"asset_id"`
	Revision int    `json:"revision"`
}
