package api

// Region and ACG comparison read routes (S4 regions team). They are
// served only when Stores.Regions is set; otherwise they answer 503
// not_enabled. All routes are client routes scoped to the caller: a
// non-admin principal sees only assets it owns, and a comparison pair only
// when both of its images are visible (hidden pairs are counted).

import (
	"context"
	"net/http"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

// RegionService is the region/comparison read facade
// (postgres.RegionReadService in production).
type RegionService interface {
	RegionSets(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]regions.Set, error)
	RegionView(ctx context.Context, v knowledge.Viewer, id string) (regions.Set, error)
	ComparisonRuns(ctx context.Context, v knowledge.Viewer, assetID string, limit int) ([]comparison.Run, int, error)
	ComparisonPair(ctx context.Context, v knowledge.Viewer, id string) (comparison.PairView, error)
	TransferApproval(ctx context.Context, v knowledge.Viewer, assetID string) (transfer.Approval, error)
}

var regionRouteTable = []routeSpec{
	{http.MethodGet, "/v1/assets/{id}/regions", authClient, false, (*Server).listRegionSets},
	{http.MethodGet, "/v1/regions/{id}", authClient, false, (*Server).getRegion},
	{http.MethodGet, "/v1/assets/{id}/comparisons", authClient, false, (*Server).listComparisons},
	{http.MethodGet, "/v1/comparisons/pairs/{id}", authClient, false, (*Server).getComparisonPair},
	{http.MethodGet, "/v1/assets/{id}/transfer-approval", authClient, false, (*Server).getTransferApproval},
}

var errRegionsNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
	message: "region and comparison features are not enabled on this server"}

func (s *Server) regionsOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.Regions == nil {
		s.writeError(w, r, errRegionsNotEnabled)
		return false
	}
	return true
}

// MaxRegionPage bounds region set and comparison run listings.
const MaxRegionPage = 20

func pageParams(w http.ResponseWriter, r *http.Request, s *Server, withRevision bool) (int, int, bool) {
	allowed := []string{"limit"}
	if withRevision {
		allowed = append(allowed, "revision")
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, allowed...)
	}
	rev, limit := 0, MaxRegionPage
	if e == nil && q.Get("revision") != "" {
		n, err := strconv.Atoi(q.Get("revision"))
		if err != nil || n < 1 {
			e = badRequest("invalid_parameter", "revision must be a positive integer")
		}
		rev = n
	}
	if e == nil && q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > MaxRegionPage {
			e = badRequest("invalid_parameter", "limit is out of range")
		}
		limit = n
	}
	if e != nil {
		s.writeError(w, r, e)
		return 0, 0, false
	}
	return rev, limit, true
}

// ---- views ----

type boxView struct {
	X int `json:"x"`
	Y int `json:"y"`
	W int `json:"w"`
	H int `json:"h"`
}

type regionOutputView struct {
	ArtifactID      string `json:"artifact_id"`
	ObservationID   string `json:"observation_id"`
	VectorID        string `json:"vector_id,omitempty"`
	EmbeddingStatus string `json:"embedding_status"`
	CreatedAt       string `json:"created_at"`
}

type regionView struct {
	ID        string            `json:"id"`
	SetID     string            `json:"set_id"`
	Key       string            `json:"key"`
	Label     string            `json:"label"`
	Box       boxView           `json:"box"`
	ScoreKind string            `json:"score_kind"`
	RawScore  *float64          `json:"raw_score"`
	Synthetic bool              `json:"synthetic"`
	Output    *regionOutputView `json:"output"`
}

type regionSetView struct {
	ID              string                         `json:"id"`
	AssetID         string                         `json:"asset_id"`
	Revision        int                            `json:"revision"`
	ContractVersion string                         `json:"contract_version"`
	DetectorID      string                         `json:"detector_id"`
	DetectorKind    string                         `json:"detector_kind"`
	DetectorVersion string                         `json:"detector_version"`
	DetectorRemote  bool                           `json:"detector_remote"`
	InputArtifactID string                         `json:"input_artifact_id,omitempty"`
	SourceWidth     int                            `json:"source_width,omitempty"`
	SourceHeight    int                            `json:"source_height,omitempty"`
	Outcome         string                         `json:"outcome"`
	Reason          string                         `json:"reason"`
	Synthetic       bool                           `json:"synthetic"`
	Detected        bool                           `json:"detected"`
	MaxRegions      int                            `json:"max_regions"`
	Rejected        int                            `json:"rejected"`
	Filtered        int                            `json:"filtered"`
	Truncated       int                            `json:"truncated"`
	JobID           string                         `json:"job_id"`
	CreatedAt       string                         `json:"created_at"`
	Regions         []regionView                   `json:"regions"`
	SubjectBindings []regions.SubjectRegionBinding `json:"subject_bindings,omitempty"`
}

func viewRegionSet(set regions.Set) regionSetView {
	v := regionSetView{ID: set.ID, AssetID: set.Ref.AssetID, Revision: set.Ref.Revision, ContractVersion: set.ContractVersion,
		DetectorID: set.Detector.ID, DetectorKind: string(set.Detector.Kind), DetectorVersion: set.Detector.Version,
		DetectorRemote: set.Detector.Remote, InputArtifactID: set.InputArtifactID, SourceWidth: set.InputTransform.SourceWidth,
		SourceHeight: set.InputTransform.SourceHeight, Outcome: string(set.Outcome), Reason: set.Reason, Synthetic: set.Synthetic,
		Detected: set.Detected, MaxRegions: set.Policy.MaxRegions, Rejected: set.Rejected, Filtered: set.Filtered,
		Truncated: set.Truncated, JobID: set.JobID, CreatedAt: timestamp(set.CreatedAt), Regions: []regionView{}, SubjectBindings: set.SubjectBindings}
	for _, r := range set.Regions {
		d := r.Detection
		rv := regionView{ID: r.ID, SetID: r.SetID, Key: d.Key, Label: d.Label, Box: boxView{d.Box.X, d.Box.Y, d.Box.W, d.Box.H},
			ScoreKind: string(d.ScoreKind), RawScore: d.RawScore, Synthetic: r.Synthetic}
		if o := r.Output; o != nil {
			rv.Output = &regionOutputView{ArtifactID: o.ArtifactID, ObservationID: o.ObservationID, VectorID: o.VectorID,
				EmbeddingStatus: string(o.EmbeddingStatus), CreatedAt: timestamp(o.CreatedAt)}
		}
		v.Regions = append(v.Regions, rv)
	}
	return v
}

type imageRefView struct {
	AssetID  string `json:"asset_id"`
	Revision int    `json:"revision"`
	RegionID string `json:"region_id,omitempty"`
}

type judgmentView struct {
	Dimension    string   `json:"dimension"`
	Verdict      string   `json:"verdict"`
	ModelVerdict string   `json:"model_verdict"`
	Adjustment   string   `json:"adjustment,omitempty"`
	ScoreKind    string   `json:"score_kind"`
	Confidence   *float64 `json:"confidence"`
}

type comparisonEvidenceView struct {
	Dimension string `json:"dimension"`
	Relation  string `json:"relation"`
	Cue       string `json:"cue"`
	Image     string `json:"image"`
	Note      string `json:"note"`
}

type pairView struct {
	ID          string                   `json:"id"`
	RunID       string                   `json:"run_id"`
	Key         string                   `json:"key"`
	A           imageRefView             `json:"a"`
	B           imageRefView             `json:"b"`
	CandidateID string                   `json:"candidate_id,omitempty"`
	State       string                   `json:"state"`
	Reason      string                   `json:"reason,omitempty"`
	ProfileID   string                   `json:"profile_id,omitempty"`
	Policy      string                   `json:"policy_version,omitempty"`
	RealPerson  bool                     `json:"real_person_excluded"`
	Judgments   []judgmentView           `json:"judgments"`
	Evidence    []comparisonEvidenceView `json:"evidence"`
	// EvidenceDropped counts evidence items removed by normalization
	// (exact duplicates, items over the per-dimension cap); judged pairs.
	EvidenceDropped *comparison.EvidenceDrop `json:"evidence_dropped,omitempty"`
	// UntrustedNotes marks evidence notes as model text.
	UntrustedNotes bool `json:"untrusted_notes"`
}

func viewPair(p comparison.PairView) pairView {
	v := pairView{ID: p.ID, RunID: p.RunID, Key: p.Key, A: imageRefView{p.A.AssetID, p.A.Revision, p.A.RegionID},
		B: imageRefView{p.B.AssetID, p.B.Revision, p.B.RegionID}, CandidateID: p.CandidateID, State: p.State, Reason: p.Reason, ProfileID: p.ProfileID,
		Policy: p.Policy, RealPerson: p.RealPerson, Judgments: []judgmentView{}, Evidence: []comparisonEvidenceView{}, UntrustedNotes: true}
	for _, j := range p.Judgments {
		v.Judgments = append(v.Judgments, judgmentView{Dimension: string(j.Dimension), Verdict: string(j.Verdict),
			ModelVerdict: string(j.ModelVerdict), Adjustment: j.Adjustment, ScoreKind: "model_confidence_uncalibrated", Confidence: j.Confidence})
	}
	for _, e := range p.Evidence {
		v.Evidence = append(v.Evidence, comparisonEvidenceView{string(e.Dimension), string(e.Relation), e.Cue, e.Image, e.Note})
	}
	if p.State == comparison.StateJudged {
		d := p.Dropped
		v.EvidenceDropped = &d
	}
	return v
}

type comparisonRunView struct {
	ID              string       `json:"id"`
	Origin          imageRefView `json:"origin"`
	CandidateSetID  string       `json:"candidate_set_id,omitempty"`
	ContractVersion string       `json:"contract_version"`
	MaxPairs        int          `json:"max_pairs"`
	Skipped         int          `json:"skipped_candidates"`
	Outcome         string       `json:"outcome"`
	Pairs           []pairView   `json:"pairs"`
}

// ---- handlers ----

func (s *Server) listRegionSets(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.regionsOn(w, r) {
		return
	}
	rev, limit, ok := pageParams(w, r, s, true)
	if !ok {
		return
	}
	sets, err := s.st.Regions.RegionSets(r.Context(), viewer(p), pathID(r), rev, limit)
	if err != nil {
		s.knowledgeError(w, r, "list region sets", err)
		return
	}
	out := make([]regionSetView, len(sets))
	for i, set := range sets {
		out[i] = viewRegionSet(set)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"region_sets": out})
}

func (s *Server) getRegion(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.regionsOn(w, r) {
		return
	}
	set, err := s.st.Regions.RegionView(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get region", err)
		return
	}
	v := viewRegionSet(set)
	if len(v.Regions) != 1 {
		s.writeError(w, r, errNotFound)
		return
	}
	region := v.Regions[0]
	v.Regions = nil
	s.writeJSON(w, r, http.StatusOK, map[string]any{"region": region, "region_set": v})
}

func (s *Server) listComparisons(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.regionsOn(w, r) {
		return
	}
	_, limit, ok := pageParams(w, r, s, false)
	if !ok {
		return
	}
	runs, hidden, err := s.st.Regions.ComparisonRuns(r.Context(), viewer(p), pathID(r), limit)
	if err != nil {
		s.knowledgeError(w, r, "list comparisons", err)
		return
	}
	out := make([]comparisonRunView, len(runs))
	for i, run := range runs {
		v := comparisonRunView{ID: run.ID, Origin: imageRefView{run.Origin.AssetID, run.Origin.Revision, run.Origin.RegionID},
			CandidateSetID: run.CandidateSetID, ContractVersion: run.ContractVersion, MaxPairs: run.MaxPairs, Skipped: run.Skipped,
			Outcome: string(run.Outcome), Pairs: []pairView{}}
		for _, pr := range run.Pairs {
			v.Pairs = append(v.Pairs, viewPair(pr))
		}
		out[i] = v
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"comparison_runs": out, "hidden_pairs": hidden})
}

func (s *Server) getComparisonPair(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.regionsOn(w, r) {
		return
	}
	pair, err := s.st.Regions.ComparisonPair(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get comparison pair", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewPair(pair))
}

func (s *Server) getTransferApproval(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.regionsOn(w, r) {
		return
	}
	a, err := s.st.Regions.TransferApproval(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get transfer approval", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"asset_id": a.AssetID, "scope": a.Scope, "active": a.Active(),
		"approved_by": a.ApprovedBy, "approved_at": timestamp(a.ApprovedAt), "note": a.Note, "revoked_at": optTimestamp(a.RevokedAt)})
}
