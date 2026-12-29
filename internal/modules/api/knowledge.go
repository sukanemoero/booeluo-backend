package api

// Retrieval, rerank, semantic, graph, Atlas and review routes (S2/S3
// retrieval + semantic team). They are served only when
// Stores.Knowledge is set; otherwise they answer 503 not_enabled.
//
// Authorization: search, candidate sets, observations, snapshots, graph
// neighborhoods and Atlas reads are client routes scoped to the caller
// (non-admin principals only see assets they own, and cached graph/Atlas
// records are filtered at read time); human corrections, snapshot
// rebuilds, similarity rebuilds, projection computation and the review
// queue are admin routes.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// KnowledgeService is the retrieval/semantic/graph facade
// (knowledgesvc.Facade in production).
type KnowledgeService interface {
	SearchText(ctx context.Context, v knowledge.Viewer, req knowledge.TextSearch) (knowledge.SearchResult, error)
	SearchImage(ctx context.Context, v knowledge.Viewer, req knowledge.ImageSearch) (knowledge.SearchResult, error)
	SearchHybrid(ctx context.Context, v knowledge.Viewer, req knowledge.HybridSearch) (knowledge.SearchResult, error)
	CandidateSet(ctx context.Context, v knowledge.Viewer, id string) (knowledge.CandidateSet, int, error)
	Rerank(ctx context.Context, v knowledge.Viewer, setID string, o knowledge.RerankOptions) (knowledge.RerankRun, error)

	Observations(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]knowledge.ObservationView, error)
	AddHumanObservation(ctx context.Context, v knowledge.Viewer, assetID string, revision int, h knowledge.HumanObservation) (string, knowledge.RebuildResult, error)
	CurrentSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.SnapshotView, error)
	RebuildSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.RebuildResult, error)

	BuildSimilarity(ctx context.Context, spaceID string, k int) (string, int, error)
	Neighborhood(ctx context.Context, v knowledge.Viewer, q knowledge.NeighborhoodQuery) (knowledge.Subgraph, error)
	Project(ctx context.Context, v knowledge.Viewer, req knowledge.ProjectionRequest) (knowledge.Projection, error)
	Projection(ctx context.Context, v knowledge.Viewer, id string) (knowledge.Projection, error)

	ReviewItems(ctx context.Context, state string, limit int) ([]knowledge.ReviewItem, error)
	DecideReview(ctx context.Context, v knowledge.Viewer, id string, approve bool, note string) (knowledge.ReviewItem, *knowledge.EntityChange, error)
	MergeEntities(ctx context.Context, v knowledge.Viewer, from, into, note string) (knowledge.EntityChange, error)
	SplitEntity(ctx context.Context, v knowledge.Viewer, nodeID string, req knowledge.SplitRequest) (knowledge.EntityChange, error)
}

var knowledgeRouteTable = []routeSpec{
	{http.MethodPost, "/v1/search/text", authClient, false, (*Server).searchText},
	{http.MethodPost, "/v1/search/image", authClient, false, (*Server).searchImage},
	{http.MethodPost, "/v1/search/hybrid", authClient, false, (*Server).searchHybrid},
	{http.MethodGet, "/v1/search/sets/{id}", authClient, false, (*Server).getCandidateSet},
	{http.MethodPost, "/v1/search/sets/{id}/rerank", authClient, false, (*Server).rerankSet},
	{http.MethodGet, "/v1/assets/{id}/observations", authClient, false, (*Server).listObservations},
	{http.MethodPost, "/v1/assets/{id}/observations", authAdmin, false, (*Server).addObservation},
	{http.MethodGet, "/v1/assets/{id}/snapshot", authClient, false, (*Server).getSnapshot},
	{http.MethodPost, "/v1/assets/{id}/snapshot/rebuild", authAdmin, false, (*Server).rebuildSnapshot},
	{http.MethodGet, "/v1/graph/nodes/{id}/neighborhood", authClient, false, (*Server).neighborhood},
	{http.MethodPost, "/v1/graph/similarity/rebuild", authAdmin, false, (*Server).rebuildSimilarity},
	{http.MethodPost, "/v1/atlas/projections", authAdmin, false, (*Server).createProjection},
	{http.MethodGet, "/v1/atlas/projections/{id}", authClient, false, (*Server).getProjection},
	{http.MethodGet, "/v1/review/items", authAdmin, false, (*Server).listReview},
	{http.MethodPost, "/v1/review/items/{id}/approve", authAdmin, false, (*Server).approveReview},
	{http.MethodPost, "/v1/review/items/{id}/reject", authAdmin, false, (*Server).rejectReview},
	{http.MethodPost, "/v1/review/entities/merge", authAdmin, false, (*Server).mergeEntities},
	{http.MethodPost, "/v1/review/entities/{id}/split", authAdmin, false, (*Server).splitEntity},
}

// allRoutes is the core route table followed by the knowledge routes, the
// region/comparison routes (regions.go) and the writeback/lifecycle routes
// (writeback.go).
func allRoutes() []routeSpec {
	out := append([]routeSpec(nil), routeTable...)
	out = append(out, knowledgeRouteTable...)
	out = append(out, regionRouteTable...)
	out = append(out, transferRouteTable...)
	out = append(out, writebackRouteTable...)
	// S7a (session.go, booru.go, media.go, assets.go, receipts.go, system.go).
	out = append(out, sessionRouteTable...)
	out = append(out, booruRouteTable...)
	out = append(out, mediaRouteTable...)
	out = append(out, assetRouteTable...)
	out = append(out, recoveryRouteTable...)
	out = append(out, receiptRouteTable...)
	out = append(out, systemRouteTable...)
	out = append(out, catalogRouteTable...)
	out = append(out, aiDraftRoutes()...)
	out = append(out, aiCredentialRoutes...)
	out = append(out, aiTestRoutes()...)
	out = append(out, aiConfigurationRoutes()...)
	out = append(out, federationRouteTable...)
	return append(out, budgetAdminRouteTable...)
}

var (
	errNotEnabled = &apiError{status: http.StatusServiceUnavailable, code: "not_enabled",
		message: "retrieval and semantic features are not enabled on this server"}
	errNotFound            = newError(http.StatusNotFound, "not_found", "resource not found")
	errIncompatibleSpace   = newError(http.StatusUnprocessableEntity, "incompatible_space", "the vector space, profile role or scope is not a verified compatible pairing")
	errCapabilityUnavail   = &apiError{status: http.StatusServiceUnavailable, code: "capability_unavailable", message: "a required provider capability is unavailable", retryAfter: 5}
	errNoCaption           = newError(http.StatusUnprocessableEntity, "no_caption", "the origin image has no adopted caption for caption_assisted rerank")
	errConflict            = newError(http.StatusConflict, "conflict", "the request conflicts with the current state")
	errInputInvalidated    = newError(http.StatusConflict, "input_invalidated", "the asset revision is no longer active or stored")
	errInvalidVectorResult = newError(http.StatusUnprocessableEntity, "invalid_vector", "the vector is invalid for the space")
)

func viewer(p *principal) knowledge.Viewer {
	return knowledge.Viewer{Principal: p.name, Admin: p.admin}
}

func (s *Server) knowledgeError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var e *apiError
	switch {
	case errors.Is(err, jobs.ErrQuarantined):
		e = errQuarantined
	case errors.Is(err, knowledge.ErrNoCaption):
		e = errNoCaption
	case errors.Is(err, knowledge.ErrIncompatibleSpace):
		e = errIncompatibleSpace
	case errors.Is(err, knowledge.ErrCapabilityUnavailable):
		e = errCapabilityUnavail
	case errors.Is(err, jobs.ErrNotFound):
		e = errNotFound
	case errors.Is(err, jobs.ErrInputInvalidated):
		e = errInputInvalidated
	case errors.Is(err, jobs.ErrConflict):
		e = errConflict
	case errors.Is(err, jobs.ErrInvalidVector):
		e = errInvalidVectorResult
	default:
		s.storeError(w, r, op, err)
		return
	}
	s.log.Info("knowledge request rejected", "request_id", requestID(r.Context()), "op", op, "code", e.code, "error", err)
	s.writeError(w, r, e)
}

func (s *Server) knowledgeOn(w http.ResponseWriter, r *http.Request) bool {
	if s.st.Knowledge == nil {
		s.writeError(w, r, errNotEnabled)
		return false
	}
	return true
}

// ---- request bodies ----

type rerankBody struct {
	Strategy   string `json:"strategy"`
	ProfileID  string `json:"profile_id"`
	Query      string `json:"query,omitempty"`
	TopN       int    `json:"top_n,omitempty"`
	Required   bool   `json:"required,omitempty"`
	WithImages bool   `json:"with_images,omitempty"`
}

func (b *rerankBody) opts() *knowledge.RerankOptions {
	if b == nil {
		return nil
	}
	return &knowledge.RerankOptions{Strategy: knowledge.RerankStrategy(b.Strategy), ProfileID: b.ProfileID, Query: b.Query,
		TopN: b.TopN, Required: b.Required, WithImages: b.WithImages}
}

type textSearchTargetBody struct {
	SpaceID        string   `json:"space_id"`
	QueryProfileID string   `json:"query_profile_id"`
	Scopes         []string `json:"scopes"`
}

type textSearchBody struct {
	SpaceID        string                     `json:"space_id"`
	QueryProfileID string                     `json:"query_profile_id"`
	Text           string                     `json:"text"`
	TopK           int                        `json:"top_k,omitempty"`
	Scopes         []string                   `json:"scopes,omitempty"`
	Rerank         *rerankBody                `json:"rerank,omitempty"`
	Targets        []textSearchTargetBody     `json:"targets,omitempty"`
	Adaptive       *knowledge.AdaptiveOptions `json:"adaptive,omitempty"`
}

func (b textSearchBody) req() knowledge.TextSearch {
	r := knowledge.TextSearch{Space: knowledge.SpaceRef{SpaceID: b.SpaceID, QueryProfileID: b.QueryProfileID}, Text: b.Text,
		TopK: b.TopK, Scopes: scopes(b.Scopes), Rerank: b.Rerank.opts(), Adaptive: b.Adaptive}
	if b.Targets != nil {
		r.Targets = make([]knowledge.TextTarget, len(b.Targets))
		for i, t := range b.Targets {
			r.Targets[i] = knowledge.TextTarget{Space: knowledge.SpaceRef{SpaceID: t.SpaceID, QueryProfileID: t.QueryProfileID}, Scopes: scopes(t.Scopes)}
		}
	}
	return r
}

type imageSearchBody struct {
	SpaceID     string      `json:"space_id"`
	AssetID     string      `json:"asset_id"`
	Revision    int         `json:"revision,omitempty"`
	OriginScope string      `json:"origin_scope,omitempty"`
	TopK        int         `json:"top_k,omitempty"`
	Scopes      []string    `json:"scopes,omitempty"`
	Rerank      *rerankBody `json:"rerank,omitempty"`
}

func (b imageSearchBody) req() knowledge.ImageSearch {
	return knowledge.ImageSearch{SpaceID: b.SpaceID, AssetID: b.AssetID, Revision: b.Revision,
		OriginScope: vectors.InputScope(b.OriginScope), TopK: b.TopK, Scopes: scopes(b.Scopes), Rerank: b.Rerank.opts()}
}

type hybridSearchBody struct {
	Text   textSearchBody  `json:"text"`
	Image  imageSearchBody `json:"image"`
	TopK   int             `json:"top_k,omitempty"`
	Rerank *rerankBody     `json:"rerank,omitempty"`
}

func scopes(in []string) []vectors.InputScope {
	out := make([]vectors.InputScope, len(in))
	for i, s := range in {
		out[i] = vectors.InputScope(s)
	}
	return out
}

// ---- views ----

type componentView struct {
	Origin      string  `json:"origin"`
	SpaceID     string  `json:"space_id"`
	EmbeddingID string  `json:"embedding_id"`
	InputScope  string  `json:"input_scope"`
	Rank        int     `json:"rank"`
	Distance    float64 `json:"distance"`
	ScoreKind   string  `json:"score_kind"`
	Metric      string  `json:"metric"`
	SubjectRef  string  `json:"subject_ref,omitempty"`
	SnapshotID  string  `json:"snapshot_id,omitempty"`
}

type candidateView struct {
	ID          string                         `json:"candidate_id"`
	Ordinal     int                            `json:"ordinal"`
	AssetID     string                         `json:"asset_id"`
	Revision    int                            `json:"revision"`
	ArtifactID  string                         `json:"artifact_id,omitempty"`
	Components  []componentView                `json:"components"`
	FusionScore *float64                       `json:"fusion_score,omitempty"`
	FusionKind  string                         `json:"fusion_score_kind,omitempty"`
	Assessment  *knowledge.CandidateAssessment `json:"assessment,omitempty"`
}

type rerankScoreView struct {
	CandidateID string  `json:"candidate_id"`
	Rank        int     `json:"rank"`
	Score       float64 `json:"score"`
}

type rerankView struct {
	ID                   string            `json:"id"`
	Strategy             string            `json:"strategy"`
	Capability           string            `json:"capability"`
	ProfileID            string            `json:"profile_id"`
	CaptionObservationID string            `json:"caption_observation_id,omitempty"`
	CaptionSnapshotID    string            `json:"caption_snapshot_id,omitempty"`
	Status               string            `json:"status"`
	Degraded             bool              `json:"degraded"`
	ErrorCode            string            `json:"error_code,omitempty"`
	ErrorClass           string            `json:"error_class,omitempty"`
	Required             bool              `json:"required"`
	ScoreKind            string            `json:"score_kind"`
	ScoreDirection       string            `json:"score_direction"`
	TopN                 int               `json:"top_n"`
	Scores               []rerankScoreView `json:"scores"`
	CreatedAt            string            `json:"created_at"`
}

func viewRerank(k knowledge.RerankRun) rerankView {
	v := rerankView{ID: k.ID, Strategy: string(k.Strategy), Capability: k.Capability, ProfileID: k.ProfileID,
		CaptionObservationID: k.CaptionObservationID, CaptionSnapshotID: k.CaptionSnapshotID, Status: k.Status,
		Degraded: k.Status != knowledge.RerankSucceeded, ErrorCode: k.ErrorCode, ErrorClass: k.ErrorClass, Required: k.Required,
		ScoreKind: "rerank_relevance", ScoreDirection: k.ScoreDirection, TopN: k.TopN, Scores: []rerankScoreView{},
		CreatedAt: timestamp(k.CreatedAt)}
	for _, sc := range k.Scores {
		v.Scores = append(v.Scores, rerankScoreView(sc))
	}
	return v
}

type spaceUseView struct {
	Origin         string               `json:"origin"`
	SpaceID        string               `json:"space_id"`
	Fingerprint    string               `json:"space_fingerprint"`
	QueryProfileID string               `json:"query_profile_id"`
	Metric         string               `json:"metric"`
	Scopes         []vectors.InputScope `json:"scopes,omitempty"`
}

type candidateSetView struct {
	ID               string                  `json:"id"`
	QueryKind        string                  `json:"query_kind"`
	OriginAssetID    string                  `json:"origin_asset_id,omitempty"`
	OriginRevision   int                     `json:"origin_revision,omitempty"`
	Spaces           []spaceUseView          `json:"spaces"`
	TopK             int                     `json:"top_k"`
	Fusion           string                  `json:"fusion,omitempty"`
	Adaptive         *knowledge.AdaptivePlan `json:"adaptive,omitempty"`
	Candidates       []candidateView         `json:"candidates"`
	HiddenCandidates int                     `json:"hidden_candidates"`
	Reranks          []rerankView            `json:"reranks"`
	// Ranking is the order to present: the latest successful rerank, or
	// the original retrieval order (ranking_source says which).
	Ranking       []string `json:"ranking"`
	RankingSource string   `json:"ranking_source"`
	CreatedAt     string   `json:"created_at"`
}

func viewSet(set knowledge.CandidateSet, hidden int) candidateSetView {
	v := candidateSetView{ID: set.ID, QueryKind: set.QueryKind, OriginAssetID: set.OriginAssetID, OriginRevision: set.OriginRevision,
		TopK: set.TopK, Fusion: set.Fusion, Adaptive: set.Adaptive, Candidates: []candidateView{}, HiddenCandidates: hidden, Reranks: []rerankView{},
		Ranking: []string{}, RankingSource: "retrieval", CreatedAt: timestamp(set.CreatedAt)}
	if set.Adaptive != nil {
		v.Spaces = []spaceUseView{}
	}
	for _, u := range set.Spaces {
		v.Spaces = append(v.Spaces, spaceUseView{Origin: u.Origin, SpaceID: u.SpaceID, Fingerprint: u.Fingerprint,
			QueryProfileID: u.QueryProfileID, Metric: string(u.Metric), Scopes: u.Scopes})
	}
	present := map[string]bool{}
	for _, c := range set.Candidates {
		cv := candidateView{ID: c.ID, Ordinal: c.Ordinal, AssetID: c.AssetID, Revision: c.Revision, ArtifactID: c.ArtifactID,
			Components: []componentView{}, FusionScore: c.FusionScore, Assessment: c.Assessment}
		if c.FusionScore != nil {
			cv.FusionKind = "rrf"
			if set.Adaptive != nil {
				cv.FusionKind = set.Fusion
			}
		}
		for _, k := range c.Components {
			cv.Components = append(cv.Components, componentView{Origin: k.Origin, SpaceID: k.SpaceID, EmbeddingID: k.EmbeddingID,
				InputScope: string(k.Scope), Rank: k.Rank, Distance: k.Distance, ScoreKind: "distance", Metric: string(k.Metric), SubjectRef: k.SubjectRef, SnapshotID: k.SnapshotID})
		}
		v.Candidates = append(v.Candidates, cv)
		v.Ranking = append(v.Ranking, c.ID)
		present[c.ID] = true
	}
	var last *knowledge.RerankRun
	for i := range set.Reranks {
		v.Reranks = append(v.Reranks, viewRerank(set.Reranks[i]))
		if set.Reranks[i].Status == knowledge.RerankSucceeded {
			last = &set.Reranks[i]
		}
	}
	if last != nil {
		ranking := []string{}
		for _, sc := range last.Scores {
			if present[sc.CandidateID] {
				ranking = append(ranking, sc.CandidateID)
			}
		}
		v.Ranking, v.RankingSource = ranking, "rerank:"+last.ID
	}
	return v
}

type searchView struct {
	Set    candidateSetView `json:"candidate_set"`
	Rerank *rerankView      `json:"rerank,omitempty"`
}

func (s *Server) writeSearch(w http.ResponseWriter, r *http.Request, op string, res knowledge.SearchResult, err error) {
	if errors.Is(err, knowledge.ErrRerankFailed) && res.Rerank != nil {
		rv := viewRerank(*res.Rerank)
		s.writeJSON(w, r, http.StatusBadGateway, map[string]any{
			"error":  errorDetail{Code: "rerank_failed", Message: "the required rerank failed; see rerank.error_code", RequestID: requestID(r.Context())},
			"rerank": rv, "candidate_set_id": res.Set.ID})
		return
	}
	if err != nil {
		s.knowledgeError(w, r, op, err)
		return
	}
	out := searchView{Set: viewSet(res.Set, 0)}
	if res.Rerank != nil {
		rv := viewRerank(*res.Rerank)
		out.Rerank = &rv
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// ---- search handlers ----

func (s *Server) searchText(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b textSearchBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	res, err := s.st.Knowledge.SearchText(r.Context(), viewer(p), b.req())
	s.writeSearch(w, r, "search text", res, err)
}

func (s *Server) searchImage(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b imageSearchBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	res, err := s.st.Knowledge.SearchImage(r.Context(), viewer(p), b.req())
	s.writeSearch(w, r, "search image", res, err)
}

func (s *Server) searchHybrid(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b hybridSearchBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	if b.Text.Targets != nil || b.Text.Adaptive != nil {
		s.writeError(w, r, badRequest("invalid_argument", "targets and adaptive options are only supported by /v1/search/text"))
		return
	}
	if b.Text.Rerank != nil || b.Image.Rerank != nil {
		s.writeError(w, r, badRequest("invalid_argument", "hybrid search takes one top-level rerank"))
		return
	}
	res, err := s.st.Knowledge.SearchHybrid(r.Context(), viewer(p), knowledge.HybridSearch{Text: b.Text.req(), Image: b.Image.req(),
		TopK: b.TopK, Rerank: b.Rerank.opts()})
	s.writeSearch(w, r, "search hybrid", res, err)
}

func pathID(r *http.Request) string { return strings.ToLower(r.PathValue("id")) }

func (s *Server) getCandidateSet(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	set, hidden, err := s.st.Knowledge.CandidateSet(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get candidate set", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewSet(set, hidden))
}

func (s *Server) rerankSet(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b rerankBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	run, err := s.st.Knowledge.Rerank(r.Context(), viewer(p), pathID(r), *b.opts())
	if run.ID != "" {
		s.writeSearch(w, r, "rerank", knowledge.SearchResult{Set: knowledge.CandidateSet{ID: run.SetID}, Rerank: &run}, err)
		return
	}
	if err != nil {
		s.knowledgeError(w, r, "rerank", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewRerank(run))
}

// ---- observations and snapshots ----

func revisionParam(w http.ResponseWriter, r *http.Request, s *Server, extra ...string) (int, int, bool) {
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, append([]string{"revision"}, extra...)...)
	}
	rev, limit := 0, 0
	if e == nil && q.Get("revision") != "" {
		n, err := strconv.Atoi(q.Get("revision"))
		if err != nil || n < 1 {
			e = badRequest("invalid_parameter", "revision must be a positive integer")
		}
		rev = n
	}
	if e == nil && q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > knowledge.MaxObservationsPage {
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

type observationView struct {
	ID         string          `json:"id"`
	AssetID    string          `json:"asset_id"`
	Revision   int             `json:"revision"`
	ArtifactID string          `json:"artifact_id,omitempty"`
	Kind       string          `json:"kind"`
	SourceKind string          `json:"source_kind"`
	SourceRef  string          `json:"source_ref"`
	Value      json.RawMessage `json:"value"`
	ScoreKind  string          `json:"score_kind"`
	RawScore   *float64        `json:"raw_score"`
	Lifecycle  string          `json:"lifecycle"`
	CreatedAt  string          `json:"created_at"`
}

func (s *Server) listObservations(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	rev, limit, ok := revisionParam(w, r, s, "limit")
	if !ok {
		return
	}
	obs, err := s.st.Knowledge.Observations(r.Context(), viewer(p), pathID(r), rev, limit)
	if err != nil {
		s.knowledgeError(w, r, "list observations", err)
		return
	}
	out := make([]observationView, len(obs))
	for i, o := range obs {
		out[i] = observationView{o.ID, o.AssetID, o.Revision, o.ArtifactID, o.Kind, o.SourceKind, o.SourceRef,
			json.RawMessage(o.Value), o.ScoreKind, o.RawScore, o.Lifecycle, timestamp(o.CreatedAt)}
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"observations": out})
}

type humanObservationBody struct {
	Kind     string          `json:"kind"`
	Revision int             `json:"revision,omitempty"`
	Value    json.RawMessage `json:"value"`
}

type snapshotView struct {
	ID             string          `json:"id"`
	AssetID        string          `json:"asset_id"`
	Revision       int             `json:"revision"`
	Version        int             `json:"version"`
	PolicyVersion  string          `json:"policy_version"`
	InputDigest    string          `json:"input_digest"`
	ObservationIDs []string        `json:"observation_ids"`
	Content        json.RawMessage `json:"content"`
	PreviousID     string          `json:"previous_id,omitempty"`
	CreatedAt      string          `json:"created_at"`
}

func viewSnapshot(v knowledge.SnapshotView) snapshotView {
	ids := v.ObservationIDs
	if ids == nil {
		ids = []string{}
	}
	return snapshotView{v.ID, v.AssetID, v.Revision, v.Version, v.PolicyVersion, v.InputDigest, ids, json.RawMessage(v.Content),
		v.PreviousID, timestamp(v.CreatedAt)}
}

type rebuildView struct {
	Changed               bool         `json:"changed"`
	Snapshot              snapshotView `json:"snapshot"`
	InvalidatedEmbeddings []string     `json:"invalidated_embeddings"`
	RetiredEdges          []string     `json:"retired_edges"`
	CreatedEdges          []string     `json:"created_edges"`
	ReviewItemsProposed   []string     `json:"review_items_proposed"`
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func viewRebuild(r knowledge.RebuildResult) rebuildView {
	return rebuildView{r.Changed, viewSnapshot(r.Snapshot), nonNil(r.InvalidatedEmbeddings), nonNil(r.RetiredEdges),
		nonNil(r.CreatedEdges), nonNil(r.ReviewItemsProposed)}
}

func (s *Server) addObservation(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b humanObservationBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	if b.Revision < 0 {
		s.writeError(w, r, errInvalidArgument)
		return
	}
	id, res, err := s.st.Knowledge.AddHumanObservation(r.Context(), viewer(p), pathID(r), b.Revision,
		knowledge.HumanObservation{Kind: b.Kind, Value: b.Value})
	if err != nil && id == "" {
		s.knowledgeError(w, r, "add observation", err)
		return
	}
	if err != nil {
		// The correction is stored; the rebuild failed and can be retried.
		s.log.Warn("snapshot rebuild after correction failed", "request_id", requestID(r.Context()), "error", err)
		s.writeJSON(w, r, http.StatusAccepted, map[string]any{"observation_id": id, "rebuild": nil})
		return
	}
	s.writeJSON(w, r, http.StatusCreated, map[string]any{"observation_id": id, "rebuild": viewRebuild(res)})
}

func (s *Server) getSnapshot(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	rev, _, ok := revisionParam(w, r, s)
	if !ok {
		return
	}
	sn, err := s.st.Knowledge.CurrentSnapshot(r.Context(), viewer(p), pathID(r), rev)
	if err != nil {
		s.knowledgeError(w, r, "get snapshot", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewSnapshot(sn))
}

func (s *Server) rebuildSnapshot(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	rev, _, ok := revisionParam(w, r, s, "writeback")
	if !ok {
		return
	}
	if e := s.requireEmptyBody(w, r); e != nil {
		s.writeError(w, r, e)
		return
	}
	q, e := parseQuery(r)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	optOut, e := parseWriteback(q)
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	var intent *knowledge.WritebackIntent
	if !optOut && s.st.Writeback != nil {
		st, err := s.st.Writeback.Status(r.Context())
		if err != nil {
			s.writebackError(w, r, "writeback admission", err)
			return
		}
		if st.Settings.Enabled && st.Settings.Revision > 0 {
			intent = &knowledge.WritebackIntent{Key: newRequestID(), Actor: p.name, Revision: st.Settings.Revision}
		}
	}
	var res knowledge.RebuildResult
	var err error
	if rebuild, ok := s.st.Knowledge.(explicitRebuilder); ok {
		res, err = rebuild.RebuildSnapshotWithWriteback(r.Context(), viewer(p), pathID(r), rev, intent)
	} else {
		res, err = s.st.Knowledge.RebuildSnapshot(r.Context(), viewer(p), pathID(r), rev)
	}
	if err != nil {
		s.knowledgeError(w, r, "rebuild snapshot", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewRebuild(res))
}

// ---- graph and Atlas ----

type nodeView struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	AssetID     string `json:"asset_id,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
	Anonymous   bool   `json:"anonymous"`
	Status      string `json:"status"`
	MergedInto  string `json:"merged_into,omitempty"`
}

type evidenceView struct {
	Relation string `json:"relation"`
	RefKind  string `json:"ref_kind"`
	RefID    string `json:"ref_id"`
}

type edgeView struct {
	ID           string         `json:"id"`
	From         string         `json:"from"`
	To           string         `json:"to"`
	Relation     string         `json:"relation"`
	Directed     bool           `json:"directed"`
	Origin       string         `json:"origin"`
	Status       string         `json:"status"`
	GenerationID string         `json:"generation_id,omitempty"`
	SnapshotID   string         `json:"snapshot_id,omitempty"`
	ScoreKind    string         `json:"score_kind"`
	RawScore     *float64       `json:"raw_score"`
	Rank         *int           `json:"rank,omitempty"`
	Evidence     []evidenceView `json:"evidence"`
}

func (s *Server) neighborhood(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "hops", "max_nodes", "max_edges", "relations")
	}
	nq := knowledge.NeighborhoodQuery{NodeID: pathID(r), Hops: 1, MaxNodes: 50, MaxEdges: 100}
	for _, f := range []struct {
		name string
		dst  *int
		max  int
	}{{"hops", &nq.Hops, knowledge.MaxHops}, {"max_nodes", &nq.MaxNodes, knowledge.MaxGraphNodes}, {"max_edges", &nq.MaxEdges, knowledge.MaxGraphEdges}} {
		if e != nil || q.Get(f.name) == "" {
			continue
		}
		n, err := strconv.Atoi(q.Get(f.name))
		if err != nil || n < 1 || n > f.max {
			e = badRequest("invalid_parameter", f.name+" is out of range")
		}
		*f.dst = n
	}
	if e == nil && q.Get("relations") != "" {
		nq.Relations = strings.Split(q.Get("relations"), ",")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	sg, err := s.st.Knowledge.Neighborhood(r.Context(), viewer(p), nq)
	if err != nil {
		s.knowledgeError(w, r, "neighborhood", err)
		return
	}
	nodes := make([]nodeView, len(sg.Nodes))
	for i, n := range sg.Nodes {
		nodes[i] = nodeView(n)
	}
	edges := make([]edgeView, len(sg.Edges))
	for i, e := range sg.Edges {
		ev := edgeView{ID: e.ID, From: e.From, To: e.To, Relation: e.Relation, Directed: e.Directed, Origin: e.Origin, Status: e.Status,
			GenerationID: e.GenerationID, SnapshotID: e.SnapshotID, ScoreKind: e.ScoreKind, RawScore: e.RawScore, Rank: e.Rank,
			Evidence: []evidenceView{}}
		for _, x := range e.Evidence {
			ev.Evidence = append(ev.Evidence, evidenceView(x))
		}
		edges[i] = ev
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"center": sg.Center, "hops": sg.Hops, "nodes": nodes, "edges": edges,
		"truncated": sg.Truncated})
}

type similarityBody struct {
	SpaceID string `json:"space_id"`
	K       int    `json:"k"`
}

func (s *Server) rebuildSimilarity(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b similarityBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	id, n, err := s.st.Knowledge.BuildSimilarity(r.Context(), b.SpaceID, b.K)
	if err != nil {
		s.knowledgeError(w, r, "rebuild similarity", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"generation_id": id, "edge_count": n})
}

type projectionBody struct {
	SpaceID string   `json:"space_id"`
	Scopes  []string `json:"scopes,omitempty"`
}

type pointView struct {
	EmbeddingID string  `json:"embedding_id"`
	AssetID     string  `json:"asset_id"`
	Revision    int     `json:"revision"`
	X           float64 `json:"x"`
	Y           float64 `json:"y"`
}

type projectionView struct {
	ID           string          `json:"id"`
	SpaceID      string          `json:"space_id"`
	Algorithm    string          `json:"algorithm"`
	Params       json.RawMessage `json:"params"`
	Status       string          `json:"status"`
	InputDigest  string          `json:"input_digest,omitempty"`
	InputCount   *int            `json:"input_count,omitempty"`
	MinPoints    int             `json:"min_points"`
	Points       []pointView     `json:"points"`
	HiddenPoints int             `json:"hidden_points"`
	Note         string          `json:"note"`
	CreatedAt    string          `json:"created_at"`
}

func viewProjection(p knowledge.Projection, admin bool) projectionView {
	v := projectionView{ID: p.ID, SpaceID: p.SpaceID, Algorithm: p.Algorithm, Params: json.RawMessage(p.Params), Status: p.Status,
		MinPoints: p.MinPoints, Points: []pointView{}, HiddenPoints: p.HiddenPoints, CreatedAt: timestamp(p.CreatedAt),
		Note: "exploration only: 2D distance is not identity evidence; no clusters are computed"}
	if p.Status == knowledge.ProjectionInsufficient {
		v.Note = "insufficient data: fewer than min_points vectors; no projection or clusters are produced"
	}
	if admin {
		n := p.InputCount
		v.InputCount, v.InputDigest = &n, p.InputDigest
	}
	for _, pt := range p.Points {
		v.Points = append(v.Points, pointView(pt))
	}
	return v
}

func (s *Server) createProjection(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b projectionBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	proj, err := s.st.Knowledge.Project(r.Context(), viewer(p), knowledge.ProjectionRequest{SpaceID: b.SpaceID, Scopes: scopes(b.Scopes)})
	if err != nil {
		s.knowledgeError(w, r, "create projection", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewProjection(proj, p.admin))
}

func (s *Server) getProjection(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	proj, err := s.st.Knowledge.Projection(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get projection", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewProjection(proj, p.admin))
}

// ---- review queue ----

type reviewView struct {
	ID           string          `json:"id"`
	Kind         string          `json:"kind"`
	NodeA        string          `json:"node_a,omitempty"`
	NodeB        string          `json:"node_b,omitempty"`
	AssetID      string          `json:"asset_id,omitempty"`
	Revision     int             `json:"revision,omitempty"`
	Payload      json.RawMessage `json:"payload"`
	State        string          `json:"state"`
	DecidedBy    string          `json:"decided_by,omitempty"`
	DecidedAt    *string         `json:"decided_at,omitempty"`
	DecisionNote string          `json:"decision_note,omitempty"`
	CreatedAt    string          `json:"created_at"`
}

func viewReview(it knowledge.ReviewItem) reviewView {
	var at *time.Time
	if it.DecidedAt != nil {
		at = it.DecidedAt
	}
	return reviewView{it.ID, it.Kind, it.NodeA, it.NodeB, it.AssetID, it.Revision, json.RawMessage(it.Payload), it.State,
		it.DecidedBy, optTimestamp(at), it.DecisionNote, timestamp(it.CreatedAt)}
}

type aliasView struct {
	Namespace string `json:"namespace"`
	Alias     string `json:"alias"`
}

type entityChangeView struct {
	Action       string      `json:"action"`
	NodeID       string      `json:"node_id"`
	OtherNode    string      `json:"other_node_id"`
	HistoryID    string      `json:"history_id"`
	MovedEdges   []string    `json:"moved_edges"`
	MovedAliases []aliasView `json:"moved_aliases"`
}

func viewChange(c knowledge.EntityChange) entityChangeView {
	v := entityChangeView{Action: c.Action, NodeID: c.NodeID, OtherNode: c.OtherNode, HistoryID: c.HistoryID,
		MovedEdges: nonNil(c.MovedEdges), MovedAliases: []aliasView{}}
	for _, a := range c.MovedAliases {
		v.MovedAliases = append(v.MovedAliases, aliasView(a))
	}
	return v
}

func (s *Server) listReview(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "state", "limit")
	}
	limit := knowledge.MaxReviewPage
	if e == nil && q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > knowledge.MaxReviewPage {
			e = badRequest("invalid_parameter", "limit is out of range")
		}
		limit = n
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	items, err := s.st.Knowledge.ReviewItems(r.Context(), q.Get("state"), limit)
	if err != nil {
		s.knowledgeError(w, r, "list review", err)
		return
	}
	out := make([]reviewView, len(items))
	for i, it := range items {
		out[i] = viewReview(it)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"items": out})
}

type noteBody struct {
	Note string `json:"note,omitempty"`
}

func (s *Server) decideReview(w http.ResponseWriter, r *http.Request, p *principal, approve bool) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b noteBody
	if r.ContentLength != 0 {
		if e := s.decodeJSON(w, r, &b); e != nil {
			s.writeError(w, r, e)
			return
		}
	}
	it, change, err := s.st.Knowledge.DecideReview(r.Context(), viewer(p), pathID(r), approve, b.Note)
	if err != nil {
		s.knowledgeError(w, r, "decide review", err)
		return
	}
	out := map[string]any{"item": viewReview(it)}
	if change != nil {
		out["entity_change"] = viewChange(*change)
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

func (s *Server) approveReview(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideReview(w, r, p, true)
}

func (s *Server) rejectReview(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideReview(w, r, p, false)
}

type mergeBody struct {
	From string `json:"from"`
	Into string `json:"into"`
	Note string `json:"note,omitempty"`
}

func (s *Server) mergeEntities(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b mergeBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	c, err := s.st.Knowledge.MergeEntities(r.Context(), viewer(p), b.From, b.Into, b.Note)
	if err != nil {
		s.knowledgeError(w, r, "merge entities", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewChange(c))
}

type splitBody struct {
	DisplayName string      `json:"display_name"`
	Aliases     []aliasView `json:"aliases,omitempty"`
	EdgeIDs     []string    `json:"edge_ids,omitempty"`
	Note        string      `json:"note,omitempty"`
}

func (s *Server) splitEntity(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.knowledgeOn(w, r) {
		return
	}
	var b splitBody
	if e := s.decodeJSON(w, r, &b); e != nil {
		s.writeError(w, r, e)
		return
	}
	req := knowledge.SplitRequest{DisplayName: b.DisplayName, EdgeIDs: b.EdgeIDs, Note: b.Note}
	for _, a := range b.Aliases {
		req.Aliases = append(req.Aliases, knowledge.AliasRef(a))
	}
	c, err := s.st.Knowledge.SplitEntity(r.Context(), viewer(p), pathID(r), req)
	if err != nil {
		s.knowledgeError(w, r, "split entity", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, viewChange(c))
}
