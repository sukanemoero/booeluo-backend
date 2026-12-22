// Package retrieval is the shared exact-search module: text-origin,
// image-origin and hybrid queries. Each exact ranking searches one verified
// compatible vector space; multi-space text queries fuse image-level ranks.
// Results are immutable bounded candidate sets, with optional reranking.
//
// Compatibility is checked per space, not by equal model names or
// dimensions: the space's stored fingerprint must verify; a text query's
// profile must be a member with role query or both and be allowed the
// text scope; an image-origin query reuses the origin's stored vector,
// whose producing profile must hold role both (a document-only vector is
// not a verified query); documents come only from members with role
// document or both (enforced by the store). Raw distances are kept per
// component with their metric; hybrid ranking uses reciprocal rank fusion
// over ranks (score kind rrf) and never averages distances of different
// spaces. Query text is never stored (only a digest).
package retrieval

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/modules/rerank"
)

// Store is the persistence the module needs (postgres.VectorStore +
// postgres.RetrievalStore).
type Store interface {
	Space(ctx context.Context, id string) (vectors.Space, [32]byte, error)
	Member(ctx context.Context, spaceID, profileID string) (vectors.Member, error)
	NearestVisible(ctx context.Context, q vectors.Query, v knowledge.Viewer, fetch int) ([]vectors.Hit, error)
	OriginVector(ctx context.Context, v knowledge.Viewer, spaceID, assetID string, revision int, scope vectors.InputScope) ([]float32, string, int, error)
	VisibleRevision(ctx context.Context, v knowledge.Viewer, assetID string) (int, error)
	SaveCandidateSet(ctx context.Context, n knowledge.NewCandidateSet) (knowledge.CandidateSet, error)
	CandidateSet(ctx context.Context, v knowledge.Viewer, id string) (knowledge.CandidateSet, int, error)
	RerankMaterial(ctx context.Context, v knowledge.Viewer, setID string) ([]knowledge.RerankMaterial, error)
	AdoptedCaption(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (string, string, string, error)
	SaveRerankRun(ctx context.Context, principal string, queryDigest [32]byte, run knowledge.RerankRun, candidateCount int) (knowledge.RerankRun, error)
	// RerankProfile checks that id is a registered rerank profile.
	RerankProfile(ctx context.Context, id string) error
}

// QueryEmbedder embeds a text query with a query-side profile (provider
// port; a mock lives in retrieval/mock).
type QueryEmbedder interface {
	EmbedQuery(ctx context.Context, profileID, text string) ([]float32, error)
}

// Service implements the search side of the API.
type Service struct {
	st  Store
	emb QueryEmbedder
	rr  rerank.Reranker
}

// New returns a Service. emb and rr may be nil: text queries then fail
// with knowledge.ErrCapabilityUnavailable and reranks fall back (or fail
// when required) with code reranker_not_configured.
func New(st Store, emb QueryEmbedder, rr rerank.Reranker) *Service {
	return &Service{st: st, emb: emb, rr: rr}
}

// RRFK is the reciprocal-rank-fusion constant.
const RRFK = 60

func topK(k int) (int, error) {
	if k == 0 {
		return knowledge.DefaultTopK, nil
	}
	if k < 1 || k > vectors.MaxTopK {
		return 0, fmt.Errorf("%w: top_k must be 1..%d", jobs.ErrInvalidArgument, vectors.MaxTopK)
	}
	return k, nil
}

func checkScopes(sc []vectors.InputScope) error {
	if len(sc) > 4 {
		return fmt.Errorf("%w: too many scopes", jobs.ErrInvalidArgument)
	}
	for _, s := range sc {
		if !s.Valid() {
			return fmt.Errorf("%w: unknown scope %q", jobs.ErrInvalidArgument, s)
		}
	}
	return nil
}

// verifiedSpace loads a space and checks its stored fingerprint.
func (s *Service) verifiedSpace(ctx context.Context, id string) (vectors.Space, [32]byte, error) {
	if !content.ValidID(id) {
		return vectors.Space{}, [32]byte{}, fmt.Errorf("%w: space id is invalid", jobs.ErrInvalidArgument)
	}
	sp, fp, err := s.st.Space(ctx, id)
	if err != nil {
		return sp, fp, err
	}
	if sp.Fingerprint() != fp {
		return sp, fp, fmt.Errorf("%w: space %q fingerprint does not verify", knowledge.ErrIncompatibleSpace, id)
	}
	return sp, fp, nil
}

type ranking struct {
	use  knowledge.SpaceUse
	hits []vectors.Hit
}

type textRankingPlan struct {
	space  vectors.Space
	use    knowledge.SpaceUse
	scopes []vectors.InputScope
}

// prepareTextRanking performs only local validation and database reads.
// Both single- and multi-space searches share the compatibility checks.
func (s *Service) prepareTextRanking(ctx context.Context, req knowledge.TextSearch) (textRankingPlan, error) {
	if req.Targets != nil {
		return textRankingPlan{}, fmt.Errorf("%w: nested text targets are not supported", jobs.ErrInvalidArgument)
	}
	if err := knowledge.ValidateQueryText(req.Text); err != nil {
		return textRankingPlan{}, err
	}
	if err := checkScopes(req.Scopes); err != nil {
		return textRankingPlan{}, err
	}
	if req.Space.SpaceID==""||req.Space.QueryProfileID==""{
        if port,ok:=s.emb.(interface{ResolveQuerySpace(context.Context,string,string)(knowledge.SpaceRef,error)});ok{
            resolved,err:=port.ResolveQuerySpace(ctx,req.Space.SpaceID,req.Space.QueryProfileID)
            if err!=nil{return textRankingPlan{},err}
            req.Space=resolved
        }
    }
    sp, fp, err := s.verifiedSpace(ctx, req.Space.SpaceID)
	if err != nil {
		return textRankingPlan{}, err
	}
	if !jobs.ValidProfileID(req.Space.QueryProfileID) {
		return textRankingPlan{}, fmt.Errorf("%w: query profile id is invalid", jobs.ErrInvalidArgument)
	}
	m, err := s.st.Member(ctx, sp.ID, req.Space.QueryProfileID)
	if errors.Is(err, jobs.ErrNotFound) {
		return textRankingPlan{}, fmt.Errorf("%w: profile %q is not a member of space %q", knowledge.ErrIncompatibleSpace, req.Space.QueryProfileID, sp.ID)
	}
	if err != nil {
		return textRankingPlan{}, err
	}
	if m.Role != vectors.RoleQuery && m.Role != vectors.RoleBoth || !slices.Contains(m.Scopes, vectors.ScopeText) {
		return textRankingPlan{}, fmt.Errorf("%w: profile %q has no verified text query role in space %q", knowledge.ErrIncompatibleSpace, m.ProfileID, sp.ID)
	}
	if s.emb == nil {
		return textRankingPlan{}, fmt.Errorf("%w: no query embedder is configured", knowledge.ErrCapabilityUnavailable)
	}
	if port, ok := s.emb.(QueryProfileAvailability); ok && !port.ServesQueryProfile(m.ProfileID) {
		return textRankingPlan{}, fmt.Errorf("%w: query profile %q is not served", knowledge.ErrCapabilityUnavailable, m.ProfileID)
	}
	return textRankingPlan{space: sp, scopes: req.Scopes, use: knowledge.SpaceUse{Origin: "text", SpaceID: sp.ID,
		Fingerprint: hex.EncodeToString(fp[:]), QueryProfileID: m.ProfileID, Metric: sp.Metric}}, nil
}

func (s *Service) embedTextQuery(ctx context.Context, profileID, text string) ([]float32, error) {
	vec, err := s.emb.EmbedQuery(ctx, profileID, text)
	if err != nil {
		return nil, fmt.Errorf("%w: query embedding: %v", knowledge.ErrCapabilityUnavailable, err)
	}
	return vec, nil
}

func (s *Service) runTextRanking(ctx context.Context, v knowledge.Viewer, plan textRankingPlan, vec []float32, k int) (ranking, error) {
	q := vectors.Query{SpaceID: plan.space.ID, ProfileID: plan.use.QueryProfileID, Vector: vec, TopK: k, Scopes: plan.scopes}
	if err := q.Validate(plan.space); err != nil {
		return ranking{}, fmt.Errorf("%w: query embedding does not fit the space: %v", knowledge.ErrIncompatibleSpace, err)
	}
	hits, err := s.st.NearestVisible(ctx, q, v, min(4*k, 4*vectors.MaxTopK))
	if err != nil {
		return ranking{}, err
	}
	return ranking{use: plan.use, hits: hits}, nil
}

// textRanking embeds the query and searches its space.
func (s *Service) textRanking(ctx context.Context, v knowledge.Viewer, req knowledge.TextSearch, k int) (ranking, error) {
	plan, err := s.prepareTextRanking(ctx, req)
	if err != nil {
		return ranking{}, err
	}
	vec, err := s.embedTextQuery(ctx, plan.use.QueryProfileID, req.Text)
	if err != nil {
		return ranking{}, err
	}
	return s.runTextRanking(ctx, v, plan, vec, k)
}

// imageRanking reuses the origin's stored vector as the query.
func (s *Service) imageRanking(ctx context.Context, v knowledge.Viewer, req knowledge.ImageSearch, k int) (ranking, int, error) {
	if !content.ValidUUID(req.AssetID) || req.Revision < 0 {
		return ranking{}, 0, fmt.Errorf("%w: origin asset id/revision is invalid", jobs.ErrInvalidArgument)
	}
	if err := checkScopes(req.Scopes); err != nil {
		return ranking{}, 0, err
	}
	scope := req.OriginScope
	if scope == "" {
		scope = vectors.ScopeFull
	}
	if scope != vectors.ScopeFull && scope != vectors.ScopeEnriched {
		return ranking{}, 0, fmt.Errorf("%w: origin scope must be full or enriched (region queries are not supported yet)", jobs.ErrInvalidArgument)
	}
	sp, fp, err := s.verifiedSpace(ctx, req.SpaceID)
	if err != nil {
		return ranking{}, 0, err
	}
	rev := req.Revision
	if rev == 0 {
		if rev, err = s.st.VisibleRevision(ctx, v, req.AssetID); err != nil {
			return ranking{}, 0, err
		}
	}
	vec, profileID, rev, err := s.st.OriginVector(ctx, v, sp.ID, req.AssetID, rev, scope)
	if err != nil {
		return ranking{}, 0, err
	}
	m, err := s.st.Member(ctx, sp.ID, profileID)
	if err != nil {
		return ranking{}, 0, err
	}
	if m.Role != vectors.RoleBoth {
		return ranking{}, 0, fmt.Errorf("%w: origin vector profile %q is not verified for the query role in space %q",
			knowledge.ErrIncompatibleSpace, profileID, sp.ID)
	}
	q := vectors.Query{SpaceID: sp.ID, ProfileID: profileID, Vector: vec, TopK: k, Scopes: req.Scopes, ExcludeAssetID: req.AssetID}
	if err := q.Validate(sp); err != nil {
		return ranking{}, 0, err
	}
	hits, err := s.st.NearestVisible(ctx, q, v, min(4*k, 4*vectors.MaxTopK))
	if err != nil {
		return ranking{}, 0, err
	}
	return ranking{use: knowledge.SpaceUse{Origin: "image", SpaceID: sp.ID, Fingerprint: hex.EncodeToString(fp[:]),
		QueryProfileID: profileID, Metric: sp.Metric}, hits: hits}, rev, nil
}

type candKey struct {
	asset    string
	revision int
	artifact string
}

// group turns raw hits (distance order) into candidates: one per
// (asset, revision, artifact), rank = position of its best hit among the
// grouped candidates. Components keep every hit of the candidate.
func group(r ranking) (keys []candKey, comps map[candKey][]knowledge.Component) {
	comps = map[candKey][]knowledge.Component{}
	for _, h := range r.hits {
		k := candKey{h.AssetID, h.Revision, h.ArtifactID}
		if _, ok := comps[k]; !ok {
			keys = append(keys, k)
		}
		comps[k] = append(comps[k], knowledge.Component{Origin: r.use.Origin, SpaceID: r.use.SpaceID, EmbeddingID: h.EmbeddingID,
			Scope: h.Scope, Distance: h.Distance, Metric: r.use.Metric, SubjectRef: h.SubjectRef, SnapshotID: h.SnapshotID})
	}
	for i, k := range keys {
		for j := range comps[k] {
			comps[k][j].Rank = i
		}
	}
	return keys, comps
}

func single(r ranking, k int) []knowledge.Candidate {
	keys, comps := group(r)
	if len(keys) > k {
		keys = keys[:k]
	}
	out := make([]knowledge.Candidate, len(keys))
	for i, key := range keys {
		out[i] = knowledge.Candidate{AssetID: key.asset, Revision: key.revision, ArtifactID: key.artifact, Components: limit(comps[key])}
	}
	return out
}

// limit keeps at most 8 components (schema bound), best first.
func limit(c []knowledge.Component) []knowledge.Component {
	if len(c) > 8 {
		return c[:8]
	}
	return c
}

// fuse combines rankings by reciprocal rank fusion over candidate ranks.
func fuse(rs []ranking, k int) []knowledge.Candidate {
	scores := map[candKey]float64{}
	comps := map[candKey][]knowledge.Component{}
	best := map[candKey]int{}
	var order []candKey
	for _, r := range rs {
		keys, c := group(r)
		for i, key := range keys {
			if _, ok := scores[key]; !ok {
				order = append(order, key)
				best[key] = i
			}
			scores[key] += 1.0 / float64(RRFK+i+1)
			comps[key] = append(comps[key], c[key]...)
			best[key] = min(best[key], i)
		}
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if scores[a] != scores[b] {
			return scores[a] > scores[b]
		}
		if best[a] != best[b] {
			return best[a] < best[b]
		}
		if a.asset != b.asset {
			return a.asset < b.asset
		}
		if a.revision != b.revision {
			return a.revision < b.revision
		}
		return a.artifact < b.artifact
	})
	if len(order) > k {
		order = order[:k]
	}
	out := make([]knowledge.Candidate, len(order))
	for i, key := range order {
		sc := scores[key]
		out[i] = knowledge.Candidate{AssetID: key.asset, Revision: key.revision, ArtifactID: key.artifact,
			Components: limit(comps[key]), FusionScore: &sc}
	}
	return out
}

// precheck validates rerank options before anything is searched, stored
// or sent, so an invalid rerank request has no side effects.
func (s *Service) precheck(ctx context.Context, o *knowledge.RerankOptions, searchText string, imageOrigin bool) error {
	if o == nil {
		return nil
	}
	if o.ProfileID==""{
        if port,ok:=s.rr.(interface{DefaultRerankProfile(context.Context)(string,error)});ok{
            id,err:=port.DefaultRerankProfile(ctx);if err!=nil{return err};o.ProfileID=id
        }
    }
    opts := *o
	if opts.Strategy == knowledge.StrategyTextQuery && opts.Query == "" {
		opts.Query = searchText
	}
	if err := opts.Validate(); err != nil {
		return err
	}
	if opts.Strategy == knowledge.StrategyCaptionAssisted && !imageOrigin {
		return fmt.Errorf("%w: caption_assisted needs an image-origin query", jobs.ErrInvalidArgument)
	}
	return s.st.RerankProfile(ctx, opts.ProfileID)
}

func queryDigest(text string) [32]byte { return jobs.RequestHash("retrieval_query.v1", text) }

// SearchText runs a text-origin search.
func (s *Service) SearchText(ctx context.Context, v knowledge.Viewer, req knowledge.TextSearch) (knowledge.SearchResult, error) {
	k, err := topK(req.TopK)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	if req.Adaptive != nil {
		return s.searchAdaptiveText(ctx, v, req, k)
	}
	if req.Targets != nil {
		return s.searchMultiText(ctx, v, req, k)
	}
	if err := s.precheck(ctx, req.Rerank, req.Text, false); err != nil {
		return knowledge.SearchResult{}, err
	}
	r, err := s.textRanking(ctx, v, req, k)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	d := queryDigest(req.Text)
	set, err := s.st.SaveCandidateSet(ctx, knowledge.NewCandidateSet{Principal: v.Principal, QueryKind: "text", QueryDigest: &d,
		Spaces: []knowledge.SpaceUse{r.use}, TopK: k, Scopes: req.Scopes, Candidates: single(r, k)})
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	return s.withRerank(ctx, v, set, req.Rerank, req.Text)
}

// SearchImage runs an image-origin search (self excluded).
func (s *Service) SearchImage(ctx context.Context, v knowledge.Viewer, req knowledge.ImageSearch) (knowledge.SearchResult, error) {
	k, err := topK(req.TopK)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	if err := s.precheck(ctx, req.Rerank, "", true); err != nil {
		return knowledge.SearchResult{}, err
	}
	r, rev, err := s.imageRanking(ctx, v, req, k)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	set, err := s.st.SaveCandidateSet(ctx, knowledge.NewCandidateSet{Principal: v.Principal, QueryKind: "image",
		OriginAssetID: req.AssetID, OriginRevision: rev, Spaces: []knowledge.SpaceUse{r.use}, TopK: k, Scopes: req.Scopes,
		Candidates: single(r, k)})
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	return s.withRerank(ctx, v, set, req.Rerank, "")
}

// SearchHybrid fuses a text ranking and an image-origin ranking.
func (s *Service) SearchHybrid(ctx context.Context, v knowledge.Viewer, req knowledge.HybridSearch) (knowledge.SearchResult, error) {
	if req.Text.Adaptive != nil {
		return knowledge.SearchResult{}, fmt.Errorf("%w: adaptive options are only supported by text search", jobs.ErrInvalidArgument)
	}
	k, err := topK(req.TopK)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	if err := s.precheck(ctx, req.Rerank, req.Text.Text, true); err != nil {
		return knowledge.SearchResult{}, err
	}
	tr, err := s.textRanking(ctx, v, req.Text, k)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	ir, rev, err := s.imageRanking(ctx, v, req.Image, k)
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	scopes := append(slices.Clone(req.Text.Scopes), req.Image.Scopes...)
	slices.Sort(scopes)
	scopes = slices.Compact(scopes)
	d := queryDigest(req.Text.Text)
	set, err := s.st.SaveCandidateSet(ctx, knowledge.NewCandidateSet{Principal: v.Principal, QueryKind: "hybrid", QueryDigest: &d,
		OriginAssetID: req.Image.AssetID, OriginRevision: rev, Spaces: []knowledge.SpaceUse{tr.use, ir.use}, TopK: k,
		Scopes: scopes, Fusion: "rrf", Candidates: fuse([]ranking{tr, ir}, k)})
	if err != nil {
		return knowledge.SearchResult{}, err
	}
	return s.withRerank(ctx, v, set, req.Rerank, req.Text.Text)
}

// CandidateSet reads a candidate set with its rerank runs.
func (s *Service) CandidateSet(ctx context.Context, v knowledge.Viewer, id string) (knowledge.CandidateSet, int, error) {
	return s.st.CandidateSet(ctx, v, id)
}

// Rerank reranks an existing candidate set (text_query needs the query
// text again because it is never stored).
func (s *Service) Rerank(ctx context.Context, v knowledge.Viewer, setID string, o knowledge.RerankOptions) (knowledge.RerankRun, error) {
	set, _, err := s.st.CandidateSet(ctx, v, setID)
	if err != nil {
		return knowledge.RerankRun{}, err
	}
	if err := s.precheck(ctx, &o, "", set.OriginAssetID != ""); err != nil {
		return knowledge.RerankRun{}, err
	}
	var res knowledge.SearchResult
	if set.Adaptive != nil {
		res, err = s.finishAdaptive(ctx, v, set, &o, "")
	} else {
		res, err = s.withRerank(ctx, v, set, &o, "")
	}
	if res.Rerank == nil {
		return knowledge.RerankRun{}, err
	}
	return *res.Rerank, err
}

func (s *Service) withRerank(ctx context.Context, v knowledge.Viewer, set knowledge.CandidateSet, o *knowledge.RerankOptions,
	searchText string) (knowledge.SearchResult, error) {
	res := knowledge.SearchResult{Set: set}
	if o == nil {
		return res, nil
	}
	opts := *o
	if set.Adaptive != nil && opts.WithImages {
		return res, fmt.Errorf("%w: adaptive rerank is text-only", jobs.ErrInvalidArgument)
	}
	if opts.Strategy == knowledge.StrategyTextQuery && opts.Query == "" {
		opts.Query = searchText
	}
	if err := opts.Validate(); err != nil {
		return res, err
	}
	q := rerank.Query{Strategy: opts.Strategy, Text: opts.Query}
	if opts.Strategy == knowledge.StrategyCaptionAssisted {
		if set.OriginAssetID == "" {
			return res, fmt.Errorf("%w: caption_assisted needs an image-origin candidate set", jobs.ErrInvalidArgument)
		}
		text, obs, snap, err := s.st.AdoptedCaption(ctx, v, set.OriginAssetID, set.OriginRevision)
		if err != nil {
			return res, err
		}
		q.Text, q.CaptionObservationID, q.CaptionSnapshotID = text, obs, snap
	}
	mats, err := s.st.RerankMaterial(ctx, v, set.ID)
	if err != nil {
		return res, err
	}
	if err := s.adaptiveRerankMaterial(ctx, v, set, mats); err != nil {
		return res, err
	}
	in := make([]rerank.Input, len(mats))
    transferIDs:=make([]string,0,len(mats)+1)
    if opts.Strategy==knowledge.StrategyCaptionAssisted{transferIDs=append(transferIDs,set.OriginAssetID)}
	for i, m := range mats {
        transferIDs=append(transferIDs,m.Ref.AssetID)
		ref := m.Ref
		in[i] = rerank.Input{CandidateID: m.CandidateID, Text: m.Caption, Image: &ref, ArtifactID: m.ArtifactID}
	}
	rctx, cancel := rerankContext(ctx)
	out, runErr := rerank.Run(rctx, s.rr, rerank.Plan{TransferAssets:transferIDs,ProfileID: opts.ProfileID, Query: q, Candidates: in, TopN: opts.TopN,
		Required: opts.Required, WithImages: opts.WithImages})
	cancel()
	if out.Status == "" {
		return res, runErr
	}
	run := knowledge.RerankRun{SetID: set.ID, Strategy: opts.Strategy, Capability: string(out.Capability), ProfileID: opts.ProfileID,
		CaptionObservationID: q.CaptionObservationID, CaptionSnapshotID: q.CaptionSnapshotID, Status: out.Status,
		ErrorCode: out.ErrorCode, ErrorClass: string(out.ErrorClass), Required: opts.Required, TopN: out.TopN, Scores: out.Scores}
	saved, err := s.st.SaveRerankRun(ctx, v.Principal, jobs.RequestHash("rerank_query.v1", string(opts.Strategy), q.Text), run, len(in))
	if err != nil {
		return res, err
	}
	saved.Scores = out.Scores
	res.Rerank = &saved
	res.Set.Reranks = append(res.Set.Reranks, saved)
	return res, runErr
}

// rerankSaveReserve is the part of the request deadline kept back from the
// optional rerank call so the outcome (scores or a fallback) can still be
// stored and returned. Without it a slow reranker consumed the whole
// request deadline and turned a basic search into a 503 (seen live with a
// free text reranker).
const rerankSaveReserve = 4 * time.Second

// rerankContext bounds the rerank call to the parent deadline minus
// rerankSaveReserve (at least one second). With no parent deadline the
// parent context is used unchanged.
func rerankContext(ctx context.Context) (context.Context, context.CancelFunc) {
	dl, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	at := dl.Add(-rerankSaveReserve)
	if floor := time.Now().Add(time.Second); at.Before(floor) {
		at = floor
	}
	return context.WithDeadline(ctx, at)
}
