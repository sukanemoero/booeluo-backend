// Package graph builds similarity generations, serves bounded
// neighborhoods and computes Atlas projections.
//
// The graph is typed relations with evidence in PostgreSQL, not pgvector's
// internal ANN structure. Similarity edges are directed top-K memberships
// (not symmetric even though the distance is) and belong to a generation:
// a rebuild of one space writes a complete new generation and switches to
// it atomically, which also covers later images changing earlier
// candidates (bounded by MaxGenerationVectors, never unbounded
// recomputation). Human edges belong to no generation and survive every
// rebuild. Reads are bounded (hops, nodes, edges) and filtered by the
// viewer's current permissions and lifecycle at read time.
//
// Atlas projects one space at a time with a deterministic algorithm
// (pca2d.v1: power-iteration PCA on centered vectors, fixed start, sign
// normalized). Below MinPoints the projection is recorded as
// insufficient_data with no points and no clusters; 2D distances are for
// exploration only, never identity evidence.
package graph

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// Store is the persistence the module needs (postgres.GraphStore +
// postgres.VectorStore).
type Store interface {
	Space(ctx context.Context, id string) (vectors.Space, [32]byte, error)
	SpaceVectors(ctx context.Context, spaceID string, scopes []vectors.InputScope, limit int) ([]knowledge.SpaceVector, error)
	NearestVisible(ctx context.Context, q vectors.Query, v knowledge.Viewer, fetch int) ([]vectors.Hit, error)
	SaveSimilarityGeneration(ctx context.Context, g knowledge.SimilarityGeneration) (string, error)
	Nodes(ctx context.Context, v knowledge.Viewer, ids []string) ([]knowledge.Node, error)
	MergedInto(ctx context.Context, id string, limit int) ([]string, error)
	Edges(ctx context.Context, nodes []string, relations []string, limit int) ([]knowledge.Edge, error)
	SaveProjection(ctx context.Context, p knowledge.Projection, paramsDigest [32]byte) (string, bool, error)
	Projection(ctx context.Context, v knowledge.Viewer, id string) (knowledge.Projection, error)
}

// Options bounds the module.
type Options struct {
	// MaxGenerationVectors bounds one similarity rebuild (default 1000).
	MaxGenerationVectors int
	// MaxAtlasVectors bounds one projection (default 2000).
	MaxAtlasVectors int
	// MinPoints is the Atlas minimum (default 5).
	MinPoints int
}

// Service implements graph and Atlas operations.
type Service struct {
	st   Store
	opts Options
}

// New returns a Service.
func New(st Store, o Options) *Service {
	if o.MaxGenerationVectors <= 0 {
		o.MaxGenerationVectors = 1000
	}
	if o.MaxAtlasVectors <= 0 {
		o.MaxAtlasVectors = 2000
	}
	if o.MinPoints <= 0 {
		o.MinPoints = 5
	}
	return &Service{st: st, opts: o}
}

// ErrTooLarge reports a bounded operation over its limit.
var ErrTooLarge = fmt.Errorf("%w: input exceeds the configured bound", jobs.ErrInvalidArgument)

// BuildSimilarity rebuilds the directed top-K similarity generation of a
// space from its active full-image document vectors and activates it.
func (s *Service) BuildSimilarity(ctx context.Context, spaceID string, k int) (string, int, error) {
	if k < 1 || k > 50 {
		return "", 0, fmt.Errorf("%w: k must be 1..50", jobs.ErrInvalidArgument)
	}
	sp, fp, err := s.st.Space(ctx, spaceID)
	if err != nil {
		return "", 0, err
	}
	if sp.Fingerprint() != fp {
		return "", 0, fmt.Errorf("%w: space fingerprint does not verify", knowledge.ErrIncompatibleSpace)
	}
	vs, err := s.st.SpaceVectors(ctx, spaceID, []vectors.InputScope{vectors.ScopeFull}, s.opts.MaxGenerationVectors)
	if err != nil {
		return "", 0, err
	}
	if len(vs) > s.opts.MaxGenerationVectors {
		return "", 0, fmt.Errorf("%w: more than %d vectors in space %q", ErrTooLarge, s.opts.MaxGenerationVectors, spaceID)
	}
	gen := knowledge.SimilarityGeneration{SpaceID: spaceID, Relation: "similar_visual",
		Params: map[string]any{"k": k, "metric": string(sp.Metric), "scope": "full", "algorithm": "exact_topk.v1"}}
	ids := make([]string, 0, len(vs))
	admin := knowledge.Viewer{Admin: true}
	for _, v := range vs {
		ids = append(ids, v.EmbeddingID)
		hits, err := s.st.NearestVisible(ctx, vectors.Query{SpaceID: spaceID, ProfileID: "graph-builder", Vector: v.Vector, TopK: k,
			Scopes: []vectors.InputScope{vectors.ScopeFull}, ExcludeAssetID: v.AssetID}, admin, k)
		if err != nil {
			return "", 0, err
		}
		for i, h := range hits {
			gen.Edges = append(gen.Edges, knowledge.SimilarityEdge{FromAsset: v.AssetID, ToAsset: h.AssetID,
				FromEmbedding: v.EmbeddingID, ToEmbedding: h.EmbeddingID, Rank: i, Distance: h.Distance})
		}
	}
	gen.InputDigest = jobs.RequestHash(append([]string{"similarity_input.v1", spaceID, strconv.Itoa(k)}, ids...)...)
	id, err := s.st.SaveSimilarityGeneration(ctx, gen)
	return id, len(gen.Edges), err
}

// Neighborhood returns a bounded 1-2 hop subgraph around a node visible to
// the viewer. Nodes merged into the center are expanded with it.
func (s *Service) Neighborhood(ctx context.Context, v knowledge.Viewer, q knowledge.NeighborhoodQuery) (knowledge.Subgraph, error) {
	if err := q.Validate(); err != nil {
		return knowledge.Subgraph{}, err
	}
	center, err := s.st.Nodes(ctx, v, []string{q.NodeID})
	if err != nil {
		return knowledge.Subgraph{}, err
	}
	if len(center) != 1 {
		return knowledge.Subgraph{}, fmt.Errorf("%w: graph node", jobs.ErrNotFound)
	}
	sg := knowledge.Subgraph{Center: q.NodeID, Hops: q.Hops}
	nodes := map[string]knowledge.Node{q.NodeID: center[0]}
	order := []string{q.NodeID}
	merged, err := s.st.MergedInto(ctx, q.NodeID, 32)
	if err != nil {
		return sg, err
	}
	frontier := append([]string{q.NodeID}, merged...)
	if len(merged) > 0 {
		ns, err := s.st.Nodes(ctx, v, merged)
		if err != nil {
			return sg, err
		}
		for _, n := range ns {
			if len(nodes) < q.MaxNodes {
				nodes[n.ID] = n
				order = append(order, n.ID)
			}
		}
	}
	edgeSeen := map[string]bool{}
	for hop := 0; hop < q.Hops && len(frontier) > 0; hop++ {
		remaining := q.MaxEdges - len(sg.Edges)
		if remaining <= 0 {
			sg.Truncated = true
			break
		}
		edges, err := s.st.Edges(ctx, frontier, q.Relations, remaining+1)
		if err != nil {
			return sg, err
		}
		if len(edges) > remaining {
			edges, sg.Truncated = edges[:remaining], true
		}
		var newIDs []string
		for _, e := range edges {
			for _, id := range []string{e.From, e.To} {
				if _, ok := nodes[id]; !ok && !slices.Contains(newIDs, id) {
					newIDs = append(newIDs, id)
				}
			}
		}
		visible, err := s.st.Nodes(ctx, v, newIDs)
		if err != nil {
			return sg, err
		}
		var next []string
		for _, n := range visible {
			if len(nodes) >= q.MaxNodes {
				sg.Truncated = true
				break
			}
			nodes[n.ID] = n
			order = append(order, n.ID)
			next = append(next, n.ID)
		}
		for _, e := range edges {
			_, okF := nodes[e.From]
			_, okT := nodes[e.To]
			if okF && okT && !edgeSeen[e.ID] {
				edgeSeen[e.ID] = true
				sg.Edges = append(sg.Edges, e)
			}
		}
		frontier = next
	}
	for _, id := range order {
		sg.Nodes = append(sg.Nodes, nodes[id])
	}
	return sg, nil
}

// Algorithm is the Atlas algorithm identity.
const Algorithm = "pca2d.v1"

// Project computes (or reuses) an Atlas projection of one space.
func (s *Service) Project(ctx context.Context, v knowledge.Viewer, req knowledge.ProjectionRequest) (knowledge.Projection, error) {
	if !content.ValidID(req.SpaceID) {
		return knowledge.Projection{}, fmt.Errorf("%w: space id is invalid", jobs.ErrInvalidArgument)
	}
	scopes := req.Scopes
	if len(scopes) == 0 {
		scopes = []vectors.InputScope{vectors.ScopeFull}
	}
	for _, sc := range scopes {
		if !sc.Valid() {
			return knowledge.Projection{}, fmt.Errorf("%w: unknown scope %q", jobs.ErrInvalidArgument, sc)
		}
	}
	sp, fp, err := s.st.Space(ctx, req.SpaceID)
	if err != nil {
		return knowledge.Projection{}, err
	}
	if sp.Fingerprint() != fp {
		return knowledge.Projection{}, fmt.Errorf("%w: space fingerprint does not verify", knowledge.ErrIncompatibleSpace)
	}
	vs, err := s.st.SpaceVectors(ctx, req.SpaceID, scopes, s.opts.MaxAtlasVectors)
	if err != nil {
		return knowledge.Projection{}, err
	}
	if len(vs) > s.opts.MaxAtlasVectors {
		return knowledge.Projection{}, fmt.Errorf("%w: more than %d vectors in space %q", ErrTooLarge, s.opts.MaxAtlasVectors, req.SpaceID)
	}
	sc := make([]string, len(scopes))
	for i, x := range scopes {
		sc[i] = string(x)
	}
	slices.Sort(sc)
	params, _ := json.Marshal(map[string]any{"scopes": sc, "min_points": s.opts.MinPoints, "iterations": pcaIterations})
	ids := make([]string, len(vs))
	for i, x := range vs {
		ids[i] = x.EmbeddingID
	}
	in := jobs.RequestHash(append([]string{"atlas_input.v1", req.SpaceID}, ids...)...)
	p := knowledge.Projection{SpaceID: req.SpaceID, Algorithm: Algorithm, Params: params, InputDigest: hex.EncodeToString(in[:]),
		InputCount: len(vs), MinPoints: s.opts.MinPoints, Status: knowledge.ProjectionInsufficient}
	if len(vs) >= s.opts.MinPoints {
		xy, ok := PCA2D(vs)
		if ok {
			p.Status = knowledge.ProjectionReady
			for i, x := range vs {
				p.Points = append(p.Points, knowledge.Point{EmbeddingID: x.EmbeddingID, AssetID: x.AssetID, Revision: x.Revision,
					X: xy[i][0], Y: xy[i][1]})
			}
		}
	}
	id, _, err := s.st.SaveProjection(ctx, p, jobs.RequestHash("atlas_params.v1", string(params)))
	if err != nil {
		return knowledge.Projection{}, err
	}
	return s.st.Projection(ctx, v, id)
}

// Projection reads a stored projection for the viewer.
func (s *Service) Projection(ctx context.Context, v knowledge.Viewer, id string) (knowledge.Projection, error) {
	return s.st.Projection(ctx, v, id)
}

const pcaIterations = 100

// PCA2D projects vectors onto their first two principal components with a
// deterministic power iteration. ok is false when the data has no
// variance (no meaningful projection exists).
func PCA2D(vs []knowledge.SpaceVector) ([][2]float64, bool) {
	n := len(vs)
	if n == 0 {
		return nil, false
	}
	d := len(vs[0].Vector)
	mean := make([]float64, d)
	for _, v := range vs {
		for j, x := range v.Vector {
			mean[j] += float64(x) / float64(n)
		}
	}
	c := make([][]float64, n)
	for i, v := range vs {
		c[i] = make([]float64, d)
		for j, x := range v.Vector {
			c[i][j] = float64(x) - mean[j]
		}
	}
	comps := make([][]float64, 0, 2)
	for range 2 {
		w := make([]float64, d)
		for j := range w {
			w[j] = 1 / math.Sqrt(float64(d)) * (1 + float64(j)/float64(d))
		}
		var ok bool
		for range pcaIterations {
			// w <- C^T C w, orthogonalized against earlier components.
			proj := make([]float64, n)
			for i := range c {
				proj[i] = dot(c[i], w)
			}
			nw := make([]float64, d)
			for i := range c {
				for j := range nw {
					nw[j] += proj[i] * c[i][j]
				}
			}
			for _, p := range comps {
				k := dot(nw, p)
				for j := range nw {
					nw[j] -= k * p[j]
				}
			}
			norm := math.Sqrt(dot(nw, nw))
			if norm < 1e-12 {
				ok = false
				break
			}
			for j := range nw {
				nw[j] /= norm
			}
			w, ok = nw, true
		}
		if !ok {
			if len(comps) == 0 {
				return nil, false
			}
			w = make([]float64, d) // second axis degenerate: y = 0
		} else {
			// Sign normalization: largest-magnitude coordinate positive.
			m := 0
			for j := range w {
				if math.Abs(w[j]) > math.Abs(w[m]) {
					m = j
				}
			}
			if w[m] < 0 {
				for j := range w {
					w[j] = -w[j]
				}
			}
		}
		comps = append(comps, w)
	}
	out := make([][2]float64, n)
	for i := range c {
		out[i] = [2]float64{dot(c[i], comps[0]), dot(c[i], comps[1])}
	}
	return out, true
}

func dot(a, b []float64) float64 {
	var s float64
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}
