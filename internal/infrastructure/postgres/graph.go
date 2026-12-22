package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// GraphStore persists similarity generations, serves bounded graph reads
// and stores Atlas projections (migration 0019).
type GraphStore struct {
	pool *pgxpool.Pool
}

// NewGraphStore returns a GraphStore using pool.
func NewGraphStore(pool *pgxpool.Pool) *GraphStore { return &GraphStore{pool: pool} }

// SpaceVectors returns at most limit+1 active, stored, current-revision
// document vectors of a space with the given scopes (administrator view;
// callers detect overflow by the extra row), ordered by embedding ID.
func (g *GraphStore) SpaceVectors(ctx context.Context, spaceID string, scopes []vectors.InputScope, limit int) ([]knowledge.SpaceVector, error) {
	sc := []string{"full"}
	if len(scopes) > 0 {
		sc = sc[:0]
		for _, s := range scopes {
			sc = append(sc, string(s))
		}
	}
	rows, err := g.pool.Query(ctx, `
		SELECT ev.id::text, ev.asset_id::text, ev.asset_revision, ev.embedding::text
		FROM embedding_vectors ev
		JOIN vector_space_members m ON m.space_id = ev.space_id AND m.profile_id = ev.profile_id
		JOIN assets a ON a.id = ev.asset_id
		JOIN asset_revisions r ON r.asset_id = ev.asset_id AND r.revision = ev.asset_revision
		JOIN asset_storage st ON st.asset_id = ev.asset_id AND st.asset_revision = ev.asset_revision
		WHERE ev.space_id = $1 AND ev.lifecycle = 'active' AND ev.input_scope = ANY ($2::text[])
		  AND m.role IN ('document', 'both') AND a.lifecycle = 'active' AND a.current_revision = ev.asset_revision
		  AND r.lifecycle = 'active' AND st.state = 'stored' AND st.stored_sha256 = ev.source_sha256
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
		ORDER BY ev.id LIMIT $3`, spaceID, sc, limit+1)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.SpaceVector, error) {
		var v knowledge.SpaceVector
		var text string
		if err := r.Scan(&v.EmbeddingID, &v.AssetID, &v.Revision, &text); err != nil {
			return v, err
		}
		var err error
		v.Vector, err = ParseVector(text)
		return v, err
	})
}

// SaveSimilarityGeneration writes a complete similarity generation and
// activates it in one transaction: image nodes are ensured, directed
// top-K edges inserted with embedding evidence, the previous active
// generation of the space retired. Human edges are not touched (they
// belong to no generation).
func (g *GraphStore) SaveSimilarityGeneration(ctx context.Context, gen knowledge.SimilarityGeneration) (string, error) {
	params, _ := json.Marshal(gen.Params)
	var id string
	err := pgx.BeginFunc(ctx, g.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('graph_generation:similarity:' || $1, 0))`, gen.SpaceID); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO graph_generations (kind, space_id, params, input_digest)
			VALUES ('similarity', $1, $2, $3) RETURNING id::text`, gen.SpaceID, params, gen.InputDigest[:]).Scan(&id); err != nil {
			return err
		}
		nodes := map[string]string{}
		node := func(asset string) (string, error) {
			if n, ok := nodes[asset]; ok {
				return n, nil
			}
			n, err := imageNode(ctx, tx, asset)
			nodes[asset] = n
			return n, err
		}
		for _, e := range gen.Edges {
			from, err := node(e.FromAsset)
			if err != nil {
				return err
			}
			to, err := node(e.ToAsset)
			if err != nil {
				return err
			}
			var eid string
			err = tx.QueryRow(ctx, `
				INSERT INTO graph_edges (from_node, to_node, relation, directed, origin, generation_id, status, score_kind, raw_score, rank)
				VALUES ($1, $2, $3, true, 'ai', $4, 'active', 'distance', $5, $6)
				ON CONFLICT (generation_id, from_node, to_node, relation) WHERE generation_id IS NOT NULL DO NOTHING
				RETURNING id::text`, from, to, gen.Relation, id, e.Distance, e.Rank).Scan(&eid)
			if err == pgx.ErrNoRows {
				continue // two vectors of the same image pair
			}
			if err != nil {
				return err
			}
			for _, emb := range []string{e.FromEmbedding, e.ToEmbedding} {
				if _, err := tx.Exec(ctx, `INSERT INTO graph_edge_evidence (edge_id, relation, ref_kind, ref_id)
					VALUES ($1, 'supporting', 'embedding', $2) ON CONFLICT DO NOTHING`, eid, emb); err != nil {
					return err
				}
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE graph_generations SET status = 'retired'
			WHERE kind = 'similarity' AND space_id = $1 AND status = 'active'`, gen.SpaceID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			UPDATE graph_generations SET status = 'active', activated_at = now(), node_count = $2,
			    edge_count = (SELECT count(*) FROM graph_edges WHERE generation_id = $1)
			WHERE id = $1`, id, len(nodes))
		return err
	})
	return id, mapErr(err)
}

// nodeVisibleSQL is true when node n may be shown to the viewer ($v: owner
// or NULL for administrators): entity nodes always, image nodes only for
// an active, stored current revision of a visible asset.
const nodeVisibleSQL = `(n.node_type <> 'image' OR EXISTS (
	SELECT 1 FROM assets a
	JOIN asset_storage st ON st.asset_id = a.id AND st.asset_revision = a.current_revision AND st.state = 'stored'
	JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = a.current_revision AND r.lifecycle = 'active'
	WHERE a.id = n.asset_id AND a.lifecycle = 'active' AND ($1::text IS NULL OR a.owner_principal = $1::text)
	  AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)))`

// Nodes returns the visible nodes among ids.
func (g *GraphStore) Nodes(ctx context.Context, v knowledge.Viewer, ids []string) ([]knowledge.Node, error) {
	rows, err := g.pool.Query(ctx, `
		SELECT n.id::text, n.node_type, coalesce(n.asset_id::text, ''), coalesce(n.display_name, ''), n.anon_key IS NOT NULL,
		       n.status, coalesce(n.merged_into::text, '')
		FROM graph_nodes n WHERE n.id = ANY ($2::uuid[]) AND `+nodeVisibleSQL+` ORDER BY n.id`, ownerArg(v), ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.Node, error) {
		var n knowledge.Node
		err := r.Scan(&n.ID, &n.Type, &n.AssetID, &n.DisplayName, &n.Anonymous, &n.Status, &n.MergedInto)
		return n, err
	})
}

// MergedInto returns the nodes merged into id (directly), bounded.
func (g *GraphStore) MergedInto(ctx context.Context, id string, limit int) ([]string, error) {
	rows, err := g.pool.Query(ctx, `SELECT id::text FROM graph_nodes WHERE merged_into = $1 ORDER BY id LIMIT $2`, id, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Edges returns at most limit live edges touching any of the nodes: status
// active or candidate, and for AI similarity edges only those of the
// active generation. Evidence is attached.
func (g *GraphStore) Edges(ctx context.Context, nodes []string, relations []string, limit int) ([]knowledge.Edge, error) {
	rows, err := g.pool.Query(ctx, `
		SELECT e.id::text, e.from_node::text, e.to_node::text, e.relation, e.directed, e.origin, e.status,
		       coalesce(e.generation_id::text, ''), coalesce(e.semantic_snapshot_id::text, ''), e.score_kind, e.raw_score, e.rank
		FROM graph_edges e LEFT JOIN graph_generations gg ON gg.id = e.generation_id
		WHERE (e.from_node = ANY ($1::uuid[]) OR e.to_node = ANY ($1::uuid[]))
		  AND e.status IN ('active', 'candidate')
		  AND (e.generation_id IS NULL OR gg.status = 'active')
		  AND (coalesce(cardinality($2::text[]), 0) = 0 OR e.relation = ANY ($2::text[]))
		ORDER BY e.relation, e.rank NULLS LAST, e.id LIMIT $3`, nodes, relations, limit)
	if err != nil {
		return nil, err
	}
	edges, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.Edge, error) {
		var e knowledge.Edge
		err := r.Scan(&e.ID, &e.From, &e.To, &e.Relation, &e.Directed, &e.Origin, &e.Status, &e.GenerationID, &e.SnapshotID,
			&e.ScoreKind, &e.RawScore, &e.Rank)
		return e, err
	})
	if err != nil || len(edges) == 0 {
		return edges, err
	}
	ids := make([]string, len(edges))
	idx := map[string]int{}
	for i, e := range edges {
		ids[i] = e.ID
		idx[e.ID] = i
	}
	rows, err = g.pool.Query(ctx, `SELECT edge_id::text, relation, ref_kind, ref_id FROM graph_edge_evidence
		WHERE edge_id = ANY ($1::uuid[]) ORDER BY edge_id, ref_kind, ref_id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var ev knowledge.Evidence
		if err := rows.Scan(&id, &ev.Relation, &ev.RefKind, &ev.RefID); err != nil {
			return nil, err
		}
		edges[idx[id]].Evidence = append(edges[idx[id]].Evidence, ev)
	}
	return edges, rows.Err()
}

// SaveProjection stores a projection, or returns the existing one with
// the same identity (space, algorithm, params, input digest).
func (g *GraphStore) SaveProjection(ctx context.Context, p knowledge.Projection, paramsDigest [32]byte) (string, bool, error) {
	digest, err := hex.DecodeString(p.InputDigest)
	if err != nil || len(digest) != 32 {
		return "", false, fmt.Errorf("%w: projection input digest", jobs.ErrInvalidArgument)
	}
	var id string
	created := false
	err = pgx.BeginFunc(ctx, g.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO atlas_projections (space_id, algorithm, params, params_digest, input_digest, status, input_count, min_points)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (space_id, algorithm, params_digest, input_digest) DO NOTHING RETURNING id::text`,
			p.SpaceID, p.Algorithm, p.Params, paramsDigest[:], digest, p.Status, p.InputCount, p.MinPoints).Scan(&id)
		if err == pgx.ErrNoRows {
			return tx.QueryRow(ctx, `SELECT id::text FROM atlas_projections
				WHERE space_id = $1 AND algorithm = $2 AND params_digest = $3 AND input_digest = $4`,
				p.SpaceID, p.Algorithm, paramsDigest[:], digest).Scan(&id)
		}
		if err != nil {
			return err
		}
		created = true
		for _, pt := range p.Points {
			if _, err := tx.Exec(ctx, `INSERT INTO atlas_points (projection_id, embedding_id, asset_id, asset_revision, x, y)
				VALUES ($1, $2, $3, $4, $5, $6)`, id, pt.EmbeddingID, pt.AssetID, pt.Revision, pt.X, pt.Y); err != nil {
				return err
			}
		}
		return nil
	})
	return id, created, mapErr(err)
}

// Projection reads a projection; points are filtered at read time by the
// viewer's current permissions and by lifecycle (vector active, asset
// active and stored at the same current revision). Withheld points are
// counted in HiddenPoints.
func (g *GraphStore) Projection(ctx context.Context, v knowledge.Viewer, id string) (knowledge.Projection, error) {
	var p knowledge.Projection
	if !corecontent.ValidUUID(id) {
		return p, fmt.Errorf("%w: projection", jobs.ErrNotFound)
	}
	var digest []byte
	err := g.pool.QueryRow(ctx, `SELECT id::text, space_id, algorithm, params, input_digest, status, input_count, min_points, created_at
		FROM atlas_projections WHERE id = $1`, id).
		Scan(&p.ID, &p.SpaceID, &p.Algorithm, &p.Params, &digest, &p.Status, &p.InputCount, &p.MinPoints, &p.CreatedAt)
	if err != nil {
		return p, wrapNotFound(err, "projection")
	}
	p.InputDigest = hex.EncodeToString(digest)
	rows, err := g.pool.Query(ctx, `
		SELECT pt.embedding_id::text, pt.asset_id::text, pt.asset_revision, pt.x, pt.y,
		       ev.lifecycle = 'active' AND a.lifecycle = 'active' AND a.current_revision = pt.asset_revision
		       AND r.lifecycle = 'active' AND st.state = 'stored'
		       AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
		       AND ($2::text IS NULL OR a.owner_principal = $2::text) AS visible
		FROM atlas_points pt
		JOIN embedding_vectors ev ON ev.id = pt.embedding_id
		JOIN assets a ON a.id = pt.asset_id
		JOIN asset_revisions r ON r.asset_id = pt.asset_id AND r.revision = pt.asset_revision
		LEFT JOIN asset_storage st ON st.asset_id = pt.asset_id AND st.asset_revision = pt.asset_revision
		WHERE pt.projection_id = $1 ORDER BY pt.embedding_id`, id, ownerArg(v))
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var pt knowledge.Point
		var visible *bool
		if err := rows.Scan(&pt.EmbeddingID, &pt.AssetID, &pt.Revision, &pt.X, &pt.Y, &visible); err != nil {
			return p, err
		}
		if visible == nil || !*visible {
			p.HiddenPoints++
			continue
		}
		p.Points = append(p.Points, pt)
	}
	return p, rows.Err()
}
