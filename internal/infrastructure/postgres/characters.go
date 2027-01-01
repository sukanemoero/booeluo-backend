package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

// Character reads use the graph's image visibility predicate before using
// any edge, and additionally exclude pending deletion and native media.
// The image node is asset-wide: snapshot edges must be tied to the current
// stored revision; edges with no revision evidence cannot follow a replace.
const characterEvidenceSQL = `
	WITH RECURSIVE links AS (
		SELECT a.id AS asset_id, a.current_revision AS revision, e.to_node AS entity_id
		FROM graph_nodes n
		JOIN assets a ON a.id = n.asset_id
		JOIN asset_storage st ON st.asset_id = a.id AND st.asset_revision = a.current_revision
		                     AND st.state = 'stored' AND st.booru_instance_id = $3
		JOIN graph_edges e ON e.from_node = n.id AND e.status = 'active' AND e.generation_id IS NULL
		JOIN graph_nodes ent ON ent.id = e.to_node
		LEFT JOIN semantic_snapshots ss ON ss.id = e.semantic_snapshot_id
		WHERE n.node_type = 'image' AND n.status = 'confirmed' AND a.source_type <> 'core_native'
		  AND ((ent.node_type = 'character' AND e.relation = 'depicts')
		       OR (ent.node_type = 'work' AND e.relation = 'appears_in'))
		  AND ` + nodeVisibleSQL + `
		  AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND i.status <> 'active')
		  AND NOT EXISTS (SELECT 1 FROM deletion_intents d WHERE d.asset_id = a.id AND d.state = 'requested')
		  AND ((ss.asset_id = a.id AND ss.asset_revision = a.current_revision AND ss.source_sha256 = st.stored_sha256)
		       OR (e.semantic_snapshot_id IS NULL AND a.current_revision = 1))
		  AND NOT EXISTS (SELECT 1 FROM graph_edges veto WHERE veto.from_node = e.from_node
		                  AND veto.to_node = e.to_node AND veto.relation = e.relation
		                  AND veto.origin = 'human' AND veto.status = 'rejected')
	), targets AS (
		SELECT DISTINCT entity_id AS original_id, entity_id AS id, 1 AS depth FROM links
		UNION ALL
		SELECT t.original_id, n.merged_into, t.depth + 1
		FROM targets t JOIN graph_nodes n ON n.id = t.id
		WHERE n.status = 'merged' AND t.depth < $2
	), confirmed AS (
		SELECT DISTINCT n.id, n.display_name AS name, n.node_type, l.asset_id, l.revision, l.entity_id
		FROM links l
		JOIN targets t ON t.original_id = l.entity_id
		JOIN graph_nodes n ON n.id = t.id
		WHERE n.status = 'confirmed' AND n.display_name IS NOT NULL
	), images AS (
		SELECT DISTINCT id, asset_id, revision FROM confirmed WHERE node_type = 'character'
	), alias_names AS (
		SELECT DISTINCT c.id, ea.alias
		FROM (SELECT DISTINCT id, entity_id, name FROM confirmed WHERE node_type = 'character') c
		JOIN entity_aliases ea ON ea.node_id IN (c.id, c.entity_id)
		WHERE ea.source_kind IN ('human', 'booru_source') AND ea.alias <> c.name
	)`

// Each query supplies chosen IDs first, keeping metadata aggregation to the
// requested summaries rather than requiring one query per character.
const characterSummariesSQL = `
	, alias_lists AS (
		SELECT a.id, array_agg(a.alias ORDER BY a.alias COLLATE "C") AS names
		FROM alias_names a JOIN chosen c ON c.id = a.id GROUP BY a.id
	), work_names AS (
		SELECT DISTINCT i.id, w.name COLLATE "C" AS name
		FROM chosen c JOIN images i ON i.id = c.id
		JOIN confirmed w ON w.node_type = 'work' AND (w.asset_id, w.revision) = (i.asset_id, i.revision)
	), work_lists AS (
		SELECT id, array_agg(name ORDER BY name) AS names FROM work_names GROUP BY id
	), covers AS (
		SELECT DISTINCT ON (i.id) i.id, i.asset_id, i.revision
		FROM chosen c JOIN images i ON i.id = c.id
		ORDER BY i.id, i.asset_id, i.revision
	), summaries AS (
		SELECT n.id, n.display_name AS name, coalesce(al.names, ARRAY[]::text[]) AS aliases,
		       coalesce(wl.names, ARRAY[]::text[]) AS works, cv.asset_id AS cover_asset_id, cv.revision AS cover_revision
		FROM covers cv JOIN graph_nodes n ON n.id = cv.id
		LEFT JOIN alias_lists al ON al.id = cv.id
		LEFT JOIN work_lists wl ON wl.id = cv.id
	)`

// Characters returns up to limit+1 visible, confirmed characters, ordered
// by stable ID. Search is literal case-insensitive text, never a SQL pattern.
func (g *GraphStore) Characters(ctx context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) ([]knowledge.Character, error) {
	if v.Principal == "" || q.LegacyInstance == "" || q.Limit < 1 || q.Limit > 100 || (q.After != "" && !corecontent.ValidUUID(q.After)) {
		return nil, jobs.ErrInvalidArgument
	}
	rows, err := g.pool.Query(ctx, characterEvidenceSQL+`
		, chosen AS (
			SELECT DISTINCT c.id FROM confirmed c
			WHERE c.node_type = 'character' AND (NULLIF($4, '')::uuid IS NULL OR c.id > NULLIF($4, '')::uuid)
			  AND ($5::text = '' OR strpos(lower(c.name), lower($5)) > 0 OR EXISTS (
			       SELECT 1 FROM alias_names a WHERE a.id = c.id AND strpos(lower(a.alias), lower($5)) > 0))
			ORDER BY c.id LIMIT $6
		)`+characterSummariesSQL+`
		SELECT id::text, name, aliases, works, cover_asset_id::text, cover_revision FROM summaries ORDER BY id`,
		ownerArg(v), maxMergeChain, q.LegacyInstance, q.After, q.Search, q.Limit+1)
	if err != nil {
		return nil, mapErr(err)
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.Character, error) {
		var c knowledge.Character
		err := r.Scan(&c.ID, &c.Name, &c.Aliases, &c.Works, &c.CoverAssetID, &c.CoverRevision)
		return c, err
	})
	return items, mapErr(err)
}

// CharacterDetail reads the center, peers and the image page from the same
// database snapshot. Peers must share a visible image and revision with the
// center; a similarity edge or an unconfirmed candidate is never sufficient.
func (g *GraphStore) CharacterDetail(ctx context.Context, v knowledge.Viewer, q knowledge.CharacterQuery) (
	knowledge.Character, []knowledge.Character, []knowledge.CharacterImage, error,
) {
	var center knowledge.Character
	if v.Principal == "" || q.LegacyInstance == "" || q.Limit < 1 || q.Limit > 100 || !corecontent.ValidUUID(q.ID) ||
		(q.After != "" && !corecontent.ValidUUID(q.After)) || (q.With != "" && !corecontent.ValidUUID(q.With)) {
		return center, nil, nil, jobs.ErrInvalidArgument
	}
	var related []knowledge.Character
	var images []knowledge.CharacterImage
	err := g.pool.QueryRow(ctx, characterEvidenceSQL+`
		, center_images AS (
			SELECT asset_id, revision FROM images WHERE id = $4::uuid
		), peers AS (
			SELECT DISTINCT i.id FROM center_images ci JOIN images i USING (asset_id, revision)
			WHERE i.id <> $4 AND (NULLIF($5, '')::uuid IS NULL OR i.id = NULLIF($5, '')::uuid)
			ORDER BY i.id LIMIT 100
		), chosen AS (
			SELECT $4::uuid AS id UNION ALL SELECT id FROM peers
		), image_page AS (
			SELECT ci.asset_id, ci.revision FROM center_images ci
			WHERE (NULLIF($6, '')::uuid IS NULL OR ci.asset_id > NULLIF($6, '')::uuid)
			  AND (NULLIF($5, '')::uuid IS NULL OR EXISTS (
			       SELECT 1 FROM images i WHERE i.id = NULLIF($5, '')::uuid AND
			           (i.asset_id, i.revision) = (ci.asset_id, ci.revision)))
			ORDER BY ci.asset_id LIMIT $7
		)`+characterSummariesSQL+`
		SELECT to_jsonb(s),
		       coalesce((SELECT jsonb_agg(related ORDER BY related.id) FROM summaries related WHERE related.id <> s.id), '[]'::jsonb),
		       coalesce((SELECT jsonb_agg(image_page ORDER BY asset_id) FROM image_page), '[]'::jsonb)
		FROM summaries s WHERE s.id = $4
		  AND (NULLIF($5, '')::uuid IS NULL OR EXISTS (SELECT 1 FROM images i WHERE i.id = NULLIF($5, '')::uuid))`,
		ownerArg(v), maxMergeChain, q.LegacyInstance, q.ID, q.With, q.After, q.Limit+1).Scan(&center, &related, &images)
	if err != nil {
		return center, nil, nil, mapErr(wrapNotFound(err, "character"))
	}
	return center, related, images, nil
}
