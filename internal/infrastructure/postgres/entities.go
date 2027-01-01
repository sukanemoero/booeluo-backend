package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

// maxMergeChain bounds following merged_into links.
const maxMergeChain = 16

// ImageNode returns (creating if needed) the image node of an asset.
func (s *SemanticStore) ImageNode(ctx context.Context, assetID string) (string, error) {
	return imageNode(ctx, s.pool, assetID)
}

func imageNode(ctx context.Context, q queryRower, assetID string) (string, error) {
	var id string
	err := q.QueryRow(ctx, `
		WITH ins AS (
		    INSERT INTO graph_nodes (node_type, asset_id, status, origin) VALUES ('image', $1, 'confirmed', 'pipeline')
		    ON CONFLICT (asset_id) DO NOTHING RETURNING id)
		SELECT id::text FROM ins UNION ALL SELECT id::text FROM graph_nodes WHERE asset_id = $1 LIMIT 1`, assetID).Scan(&id)
	return id, mapErr(err)
}

// resolveMerged follows merged_into links to the surviving node.
func resolveMerged(ctx context.Context, q queryRower, id string) (string, string, error) {
	for range maxMergeChain {
		var status string
		var into *string
		if err := q.QueryRow(ctx, `SELECT status, merged_into::text FROM graph_nodes WHERE id = $1`, id).Scan(&status, &into); err != nil {
			return "", "", wrapNotFound(err, "graph node")
		}
		if into == nil {
			return id, status, nil
		}
		id = *into
	}
	return "", "", fmt.Errorf("%w: merge chain too long", jobs.ErrConflict)
}

// ResolveEntity resolves a mention: anonymous references by their stable
// key, named references by exact (namespace, alias) among entities of the
// same type. Zero matches create a candidate node (with the alias); more
// than one distinct surviving match is ambiguous (no node returned).
// Rejected entities are never linked again automatically.
func (s *SemanticStore) ResolveEntity(ctx context.Context, ref knowledge.EntityRef, source evidence.SourceKind) (string, []string, error) {
	if err := ref.Validate(); err != nil {
		return "", nil, err
	}
	origin := "pipeline"
	switch source {
	case evidence.SourceHuman:
		origin = "human"
	case evidence.SourceBooru:
		origin = "booru_source"
	}
	aliasSource := string(source)
	if source == evidence.SourcePipelineReadback {
		return "", nil, fmt.Errorf("%w: readback mentions are not evidence", jobs.ErrInvalidArgument)
	}
	var node string
	var ambiguous []string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		node, ambiguous = "", nil
		if ref.Anonymous() {
			key := ref.AnonKey()
			var id string
			if err := tx.QueryRow(ctx, `
				WITH ins AS (
				    INSERT INTO graph_nodes (node_type, anon_key, status, origin) VALUES ($1, $2, 'candidate', $3)
				    ON CONFLICT (anon_key) DO NOTHING RETURNING id)
				SELECT id::text FROM ins UNION ALL SELECT id::text FROM graph_nodes WHERE anon_key = $2 LIMIT 1`,
				ref.EntityType, key[:], origin).Scan(&id); err != nil {
				return err
			}
			id, status, err := resolveMerged(ctx, tx, id)
			if err != nil {
				return err
			}
			if status != "rejected" {
				node = id
			}
			return nil
		}
		// Serialize creation of the same alias.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('entity_alias:' || $1::text || ':' || $2::text || ':' || $3::text, 0))`,
			ref.EntityType, ref.Namespace, ref.Name); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT n.id::text FROM entity_aliases ea JOIN graph_nodes n ON n.id = ea.node_id
			WHERE ea.namespace = $1 AND ea.alias = $2 AND n.node_type = $3 ORDER BY n.created_at, n.id`,
			ref.Namespace, ref.Name, ref.EntityType)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		var live []string
		rejected := false
		for _, id := range ids {
			r, status, err := resolveMerged(ctx, tx, id)
			if err != nil {
				return err
			}
			if status == "rejected" {
				rejected = true
				continue
			}
			if !seen[r] {
				seen[r] = true
				live = append(live, r)
			}
		}
		switch {
		case len(live) == 1:
			node = live[0]
		case len(live) > 1:
			ambiguous = live
		case rejected:
			// A human rejected this entity: do not recreate it.
		default:
			if err := tx.QueryRow(ctx, `
				INSERT INTO graph_nodes (node_type, display_name, status, origin) VALUES ($1, $2, $3, $4) RETURNING id::text`,
				ref.EntityType, ref.Name, map[bool]string{true: "confirmed", false: "candidate"}[origin == "human"], origin).
				Scan(&node); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO entity_aliases (node_id, namespace, alias, source_kind) VALUES ($1, $2, $3, $4)`,
				node, ref.Namespace, ref.Name, aliasSource); err != nil {
				return err
			}
		}
		return nil
	})
	return node, ambiguous, mapErr(err)
}

// ProposeReview creates a candidate or refreshes the evidence of an open
// candidate with the same subject. A decided proposal is never raised again.
func (s *SemanticStore) ProposeReview(ctx context.Context, it knowledge.NewReviewItem) (string, bool, error) {
	var asset *string
	var rev *int
	if it.AssetID != "" {
		asset, rev = &it.AssetID, &it.Revision
	}
	var id string
	var version int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO review_items (kind, subject_key, node_a, node_b, asset_id, asset_revision, payload)
		VALUES ($1, $2, NULLIF($3, '')::uuid, NULLIF($4, '')::uuid, $5, $6, $7)
		ON CONFLICT (kind, subject_key) DO UPDATE
		SET node_a = EXCLUDED.node_a, node_b = EXCLUDED.node_b, asset_id = EXCLUDED.asset_id,
		    asset_revision = EXCLUDED.asset_revision, payload = EXCLUDED.payload,
		    evidence_version = review_items.evidence_version + 1
		WHERE review_items.state = 'open' AND
		    (review_items.node_a, review_items.node_b, review_items.asset_id, review_items.asset_revision, review_items.payload)
		    IS DISTINCT FROM
		    (EXCLUDED.node_a, EXCLUDED.node_b, EXCLUDED.asset_id, EXCLUDED.asset_revision, EXCLUDED.payload)
		RETURNING id::text, evidence_version`,
		it.Kind, it.SubjectKey[:], it.NodeA, it.NodeB, asset, rev, it.Payload).Scan(&id, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		err = s.pool.QueryRow(ctx, `SELECT id::text FROM review_items WHERE kind = $1 AND subject_key = $2`, it.Kind, it.SubjectKey[:]).Scan(&id)
		return id, false, mapErr(err)
	}
	return id, err == nil && version == 1, mapErr(err)
}

const reviewSelect = `
	SELECT id::text, kind, coalesce(node_a::text, ''), coalesce(node_b::text, ''), coalesce(asset_id::text, ''),
	       coalesce(asset_revision, 0), payload, state, coalesce(decided_by, ''), decided_at, coalesce(decision_note, ''), created_at,
	       id::text || ':' || evidence_version::text
	FROM review_items`

func scanReview(r pgx.Row) (knowledge.ReviewItem, error) {
	var it knowledge.ReviewItem
	err := r.Scan(&it.ID, &it.Kind, &it.NodeA, &it.NodeB, &it.AssetID, &it.Revision, &it.Payload, &it.State, &it.DecidedBy,
		&it.DecidedAt, &it.DecisionNote, &it.CreatedAt, &it.EvidenceVersion)
	return it, err
}

// ReviewItem reads the current durable status by ID independently of the list.
func (s *SemanticStore) ReviewItem(ctx context.Context, id string) (knowledge.ReviewItem, error) {
	it, err := scanReview(s.pool.QueryRow(ctx, reviewSelect+` WHERE id = $1`, id))
	return it, mapErr(wrapNotFound(err, "review item"))
}

// ReviewItems filters before applying the sort key and bounded page size.
func (s *SemanticStore) ReviewItems(ctx context.Context, principal string, q knowledge.ReviewQuery) ([]knowledge.ReviewItem, error) {
	var at *time.Time
	var id *string
	if q.After != nil {
		at, id = &q.After.CreatedAt, &q.After.ID
	}
	op, order := ">", "ASC"
	if q.Newest {
		op, order = "<", "DESC"
	}
	rows, err := s.pool.Query(ctx, reviewSelect+`
		WHERE state = $1
		  AND ($2 = '' OR kind = $2)
		  AND ($3::boolean IS NULL OR (decided_by IS DISTINCT FROM $4) = $3)
		  AND ($5::timestamptz IS NULL OR (created_at, id) `+op+` ($5, $6::uuid))
		ORDER BY created_at `+order+`, id `+order+` LIMIT $7`, q.State, q.Kind, q.Unread, principal, at, id, q.Limit+1)
	if err != nil {
		return nil, mapErr(err)
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (knowledge.ReviewItem, error) { return scanReview(r) })
	return items, mapErr(err)
}

// DecideReview approves or rejects an open review item. Approving an
// entity_merge merges node_b into node_a in the same transaction.
func (s *SemanticStore) DecideReview(ctx context.Context, principal, id string, decision knowledge.ReviewDecision) (knowledge.ReviewItem, *knowledge.EntityChange, error) {
	var it knowledge.ReviewItem
	var change *knowledge.EntityChange
	note := decision.Note
	guarded := decision.ExpectedEvidenceVersion != ""
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		change = nil
		var err error
		it, err = scanReview(tx.QueryRow(ctx, reviewSelect+` WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return wrapNotFound(err, "review item")
		}
		if it.State != "open" {
			return fmt.Errorf("%w: review item is already %s", jobs.ErrConflict, it.State)
		}
		if guarded && it.EvidenceVersion != decision.ExpectedEvidenceVersion {
			return knowledge.ErrReviewEvidenceChanged
		}
		state := "rejected"
		if decision.Approve {
			state = "approved"
		}
		if _, err := tx.Exec(ctx, `UPDATE review_items SET state = $2, decided_by = $3, decided_at = now(),
			decision_note = NULLIF($4, '') WHERE id = $1`, id, state, principal, note); err != nil {
			return err
		}
		if it.Kind == "entity_merge" {
			if decision.Approve {
				c, err := mergeLocked(ctx, tx, principal, it.NodeB, it.NodeA, id, note, guarded)
				if err != nil {
					return err
				}
				change = &c
			} else {
				details, _ := json.Marshal(map[string]string{"note": note})
				if _, err := tx.Exec(ctx, `INSERT INTO entity_history (action, node_id, other_node_id, principal, review_item_id, details)
					VALUES ('reject', $1, $2, $3, $4, $5)`, it.NodeA, it.NodeB, principal, id, details); err != nil {
					return err
				}
			}
		}
		it, err = scanReview(tx.QueryRow(ctx, reviewSelect+` WHERE id = $1`, id))
		return err
	})
	return it, change, mapErr(err)
}

// MergeEntities merges from into into (human decision).
func (s *SemanticStore) MergeEntities(ctx context.Context, principal, from, into, reviewItemID, note string) (knowledge.EntityChange, error) {
	var c knowledge.EntityChange
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		c, err = mergeLocked(ctx, tx, principal, from, into, reviewItemID, note, false)
		return err
	})
	return c, mapErr(err)
}

func mergeLocked(ctx context.Context, tx pgx.Tx, principal, from, into, reviewItemID, note string, exact bool) (knowledge.EntityChange, error) {
	if !exact {
		var err error
		from, _, err = resolveMerged(ctx, tx, from)
		if err != nil {
			return knowledge.EntityChange{}, err
		}
		into, _, err = resolveMerged(ctx, tx, into)
		if err != nil {
			return knowledge.EntityChange{}, err
		}
	}
	if from == into {
		return knowledge.EntityChange{}, fmt.Errorf("%w: the entities are already merged", jobs.ErrConflict)
	}
	rows, err := tx.Query(ctx, `SELECT id::text, node_type, status FROM graph_nodes WHERE id = ANY ($1::uuid[]) ORDER BY id FOR UPDATE`,
		[]string{from, into})
	if err != nil {
		return knowledge.EntityChange{}, err
	}
	type n struct{ id, typ, status string }
	ns, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (n, error) {
		var x n
		err := r.Scan(&x.id, &x.typ, &x.status)
		return x, err
	})
	if err != nil {
		return knowledge.EntityChange{}, err
	}
	if len(ns) != 2 || ns[0].typ != ns[1].typ || ns[0].typ == "image" {
		return knowledge.EntityChange{}, fmt.Errorf("%w: only two entities of the same type can be merged", jobs.ErrInvalidArgument)
	}
	for _, x := range ns {
		if x.status == "rejected" || x.status == "merged" {
			if exact {
				return knowledge.EntityChange{}, knowledge.ErrReviewEvidenceChanged
			}
			return knowledge.EntityChange{}, fmt.Errorf("%w: entity is %s", jobs.ErrConflict, x.status)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE graph_nodes SET status = 'merged', merged_into = $2, updated_at = now() WHERE id = $1`, from, into); err != nil {
		return knowledge.EntityChange{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE graph_nodes SET status = 'confirmed', updated_at = now() WHERE id = $1`, into); err != nil {
		return knowledge.EntityChange{}, err
	}
	details, _ := json.Marshal(map[string]string{"note": note})
	var rid *string
	if reviewItemID != "" {
		rid = &reviewItemID
	}
	c := knowledge.EntityChange{Action: "merge", NodeID: into, OtherNode: from}
	err = tx.QueryRow(ctx, `INSERT INTO entity_history (action, node_id, other_node_id, principal, review_item_id, details)
		VALUES ('merge', $1, $2, $3, $4, $5) RETURNING id::text`, into, from, principal, rid, details).Scan(&c.HistoryID)
	return c, err
}

// SplitEntity creates a new confirmed entity (human origin) and moves the
// named aliases and edges of nodeID to it.
func (s *SemanticStore) SplitEntity(ctx context.Context, principal, nodeID string, req knowledge.SplitRequest) (knowledge.EntityChange, error) {
	var c knowledge.EntityChange
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		c = knowledge.EntityChange{Action: "split", NodeID: nodeID}
		var typ, status string
		if err := tx.QueryRow(ctx, `SELECT node_type, status FROM graph_nodes WHERE id = $1 FOR UPDATE`, nodeID).Scan(&typ, &status); err != nil {
			return wrapNotFound(err, "entity")
		}
		if typ == "image" || status == "merged" || status == "rejected" {
			return fmt.Errorf("%w: entity is %s %s", jobs.ErrConflict, typ, status)
		}
		if err := tx.QueryRow(ctx, `INSERT INTO graph_nodes (node_type, display_name, status, origin)
			VALUES ($1, $2, 'confirmed', 'human') RETURNING id::text`, typ, req.DisplayName).Scan(&c.OtherNode); err != nil {
			return err
		}
		for _, a := range req.Aliases {
			tag, err := tx.Exec(ctx, `UPDATE entity_aliases SET node_id = $4, source_kind = 'human'
				WHERE node_id = $1 AND namespace = $2 AND alias = $3`, nodeID, a.Namespace, a.Alias, c.OtherNode)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: alias %s/%s is not on the entity", jobs.ErrInvalidArgument, a.Namespace, a.Alias)
			}
			c.MovedAliases = append(c.MovedAliases, a)
		}
		for _, e := range req.EdgeIDs {
			tag, err := tx.Exec(ctx, `
				UPDATE graph_edges SET from_node = CASE WHEN from_node = $2 THEN $3 ELSE from_node END,
				    to_node = CASE WHEN to_node = $2 THEN $3 ELSE to_node END, updated_at = now()
				WHERE id = $1 AND (from_node = $2 OR to_node = $2)`, e, nodeID, c.OtherNode)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: edge %s does not touch the entity", jobs.ErrInvalidArgument, e)
			}
			c.MovedEdges = append(c.MovedEdges, e)
		}
		details, _ := json.Marshal(map[string]any{"note": req.Note, "aliases": req.Aliases, "edges": req.EdgeIDs})
		return tx.QueryRow(ctx, `INSERT INTO entity_history (action, node_id, other_node_id, principal, details)
			VALUES ('split', $1, $2, $3, $4) RETURNING id::text`, nodeID, c.OtherNode, principal, details).Scan(&c.HistoryID)
	})
	return c, mapErr(err)
}
