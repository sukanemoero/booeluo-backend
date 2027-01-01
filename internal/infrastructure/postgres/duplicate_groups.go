package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// Only the verified stored original can prove byte identity. Upload digests,
// pixel equivalence and vector scores cannot prove it. Match only within the
// Booru instance that can serve these assets. Native Core links require a
// different, live visibility check and never appear in this read model.
//
// Visual candidates are deduplicated unordered pairs from existing evidence,
// rather than an all-pairs join or transitive closure over the library.
// A top-K graph edge by itself can be an arbitrary nearest neighbor; only
// admit the close cosine-distance subset, and fence both vectors to the
// current stored originals and the producing job generations.
// IDs are deterministic UUIDv8 values, with the UUID version and variant
// set after deriving the group key.
const duplicateGroupsSQL = `
WITH visible AS MATERIALIZED (
    SELECT a.id, r.revision, a.generation, st.stored_sha256 AS digest, st.stored_size AS size
    FROM asset_storage st
    JOIN assets a ON a.id = st.asset_id AND a.current_revision = st.asset_revision
    JOIN asset_revisions r ON r.asset_id = a.id AND r.revision = a.current_revision
    WHERE st.booru_instance_id = $1 AND st.state = 'stored'
      AND a.source_type = 'staged_upload' AND a.lifecycle = 'active' AND r.lifecycle = 'active'
      AND ($2::text IS NULL OR a.owner_principal = $2)
      AND NOT EXISTS (SELECT 1 FROM asset_integrity i WHERE i.asset_id = a.id AND (i.quarantined OR i.status <> 'active'))
      AND NOT EXISTS (SELECT 1 FROM deletion_intents di WHERE di.asset_id = a.id AND di.state = 'requested')
), local_pairs AS (
    SELECT LEAST(a.id, b.id) AS first_id, GREATEST(a.id, b.id) AS second_id
    FROM image_relationship_evidence e
    JOIN visible a ON a.id = e.a_asset_id AND a.revision = e.a_revision AND a.generation = e.a_generation
    JOIN visible b ON b.id = e.b_asset_id AND b.revision = e.b_revision AND b.generation = e.b_generation
    JOIN image_fingerprints af ON (af.asset_id, af.revision, af.generation, af.algorithm) = (a.id, a.revision, a.generation, e.algorithm)
    JOIN image_fingerprints bf ON (bf.asset_id, bf.revision, bf.generation, bf.algorithm) = (b.id, b.revision, b.generation, e.algorithm)
    WHERE e.algorithm = $3 AND e.verdict IN ('candidate', 'confirmed')
      AND e.relation IN ('PIXEL_EQUIVALENT', 'METADATA_VARIANT_OF', 'FORMAT_VARIANT_OF', 'RESOLUTION_VARIANT_OF',
                         'COMPRESSION_VARIANT_OF', 'CROP_OF', 'SIMILAR_VISUAL')
      AND af.source_sha256 = a.digest AND bf.source_sha256 = b.digest
), vector_pairs AS (
    SELECT LEAST(a.id, b.id), GREATEST(a.id, b.id)
    FROM graph_generations gg
    JOIN vector_spaces vs ON vs.id = gg.space_id AND vs.metric = 'cosine'
    JOIN graph_edges e ON e.generation_id = gg.id AND e.origin = 'ai'
    JOIN graph_nodes n1 ON n1.id = e.from_node AND n1.node_type = 'image' AND n1.status IN ('candidate', 'confirmed')
    JOIN graph_nodes n2 ON n2.id = e.to_node AND n2.node_type = 'image' AND n2.status IN ('candidate', 'confirmed')
    JOIN visible a ON a.id = n1.asset_id
    JOIN visible b ON b.id = n2.asset_id
    WHERE gg.status = 'active' AND e.relation = 'similar_visual' AND e.status IN ('active', 'candidate')
      AND e.score_kind = 'distance' AND e.raw_score >= 0 AND e.raw_score <= 0.10
      AND a.id <> b.id
      AND NOT EXISTS (
          SELECT 1 FROM (VALUES (a.id, a.revision, a.generation, a.digest), (b.id, b.revision, b.generation, b.digest))
              AS endpoint(id, revision, generation, digest)
          WHERE NOT EXISTS (
              SELECT 1
              FROM graph_edge_evidence ge
              JOIN embedding_vectors ev ON ev.id = CASE WHEN ge.ref_id ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                                                      THEN ge.ref_id::uuid END
              JOIN jobs j ON j.id = ev.job_id AND j.asset_id = endpoint.id AND j.asset_revision = endpoint.revision
                  AND j.asset_generation = endpoint.generation
              WHERE ge.edge_id = e.id AND ge.ref_kind = 'embedding' AND ge.relation = 'supporting'
                AND ev.space_id = gg.space_id AND ev.input_scope = 'full' AND ev.lifecycle = 'active' AND ev.subject_ref IS NULL
                AND ev.asset_id = endpoint.id AND ev.asset_revision = endpoint.revision AND ev.source_sha256 = endpoint.digest
                AND ($2::text IS NULL OR j.principal = $2)
          )
      )
), pairs AS (
    SELECT * FROM local_pairs UNION SELECT * FROM vector_pairs
)` + duplicateVersionsSQL

const duplicateVersionsSQL = `, groups AS (
    SELECT 'exact:' || encode(digest, 'hex') || ':' || size AS identity, 'exact' AS reason,
           string_agg(concat_ws(':', id, revision, generation), ',' ORDER BY id) AS evidence,
           jsonb_agg(jsonb_build_object('asset_id', id, 'revision', revision) ORDER BY id) AS members
    FROM visible GROUP BY digest, size HAVING count(*) >= 2
    UNION ALL
    SELECT 'similar:' || a.id || ':' || b.id, 'similar',
           concat_ws(':', a.revision, a.generation, encode(a.digest, 'hex'), a.size,
                          b.revision, b.generation, encode(b.digest, 'hex'), b.size),
           jsonb_build_array(jsonb_build_object('asset_id', a.id, 'revision', a.revision),
                             jsonb_build_object('asset_id', b.id, 'revision', b.revision))
    FROM pairs p
    JOIN visible a ON a.id = p.first_id
    JOIN visible b ON b.id = p.second_id
    WHERE (a.digest, a.size) <> (b.digest, b.size)
), fingerprints AS (
    SELECT substr(encode(sha256(convert_to('duplicate-group-v1:' || $1 || ':' || identity, 'UTF8')), 'hex'), 1, 32) AS group_key,
           encode(sha256(convert_to(identity || '/' || evidence, 'UTF8')), 'hex') AS version,
           reason, members
    FROM groups
), versioned AS (
    SELECT overlay(overlay(group_key PLACING '8' FROM 13 FOR 1) PLACING '8' FROM 17 FOR 1)::uuid AS id,
           version, reason, members
    FROM fingerprints
)`

const listDuplicateGroupsSQL = `
SELECT id::text, version, reason, members
FROM versioned g
WHERE ($6 = '' OR g.id > NULLIF($6, '')::uuid)
  AND NOT EXISTS (
      SELECT 1 FROM duplicate_group_resolutions d
      WHERE d.principal = $4 AND d.admin_view = $5 AND d.instance IS NOT DISTINCT FROM NULLIF($1, '')
        AND d.group_id = g.id AND d.version = g.version
  )
ORDER BY id LIMIT $7`

// DuplicateGroups returns up to fetch unresolved groups for this viewer.
// Cursor filtering and personal decisions both apply before the page limit.
func (s *ViewStore) DuplicateGroups(ctx context.Context, v knowledge.Viewer, instance, after string, fetch int) ([]views.DuplicateGroup, error) {
	if instance == "" || v.Principal == "" || fetch < 1 || fetch > 101 || (after != "" && !corecontent.ValidUUID(after)) {
		return nil, jobs.ErrInvalidArgument
	}
	return s.listGroups(ctx, duplicateGroupsSQL, instance, ownerArg(v), relationships.Algorithm, v.Principal, v.Admin, after, fetch)
}

func (s *ViewStore) listGroups(ctx context.Context, evidence string, args ...any) ([]views.DuplicateGroup, error) {
	rows, err := s.pool.Query(ctx, evidence+listDuplicateGroupsSQL, args...)
	if err != nil {
		return nil, mapErr(err)
	}
	groups, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (views.DuplicateGroup, error) {
		var group views.DuplicateGroup
		err := row.Scan(&group.ID, &group.Version, &group.Reason, &group.Members)
		return group, err
	})
	return groups, mapErr(err)
}

const resolveDuplicateGroupSQL = `,
current_group AS MATERIALIZED (
    SELECT id, version FROM versioned WHERE id = $6
), recorded AS (
    INSERT INTO duplicate_group_resolutions AS d (principal, admin_view, instance, group_id, version, resolution)
    SELECT $4, $5, NULLIF($1, ''), id, version, $8
    FROM current_group WHERE version = $7
    ON CONFLICT (principal, admin_view, instance, group_id) DO UPDATE
    SET version = EXCLUDED.version, resolution = EXCLUDED.resolution
    WHERE d.version <> EXCLUDED.version OR d.resolution = EXCLUDED.resolution
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM current_group), EXISTS (SELECT 1 FROM recorded)`

// ResolveDuplicateGroup checks visibility and the current version in the same
// transaction as the decision. The first decision for a version wins; a replay
// of that exact decision is idempotent.
func (s *ViewStore) ResolveDuplicateGroup(ctx context.Context, v knowledge.Viewer, instance, id, version string, resolution views.DuplicateResolution) error {
	if instance == "" || v.Principal == "" || !corecontent.ValidUUID(id) || strings.TrimSpace(version) == "" || len(version) > 128 || !resolution.Valid() {
		return jobs.ErrInvalidArgument
	}
	return s.resolveGroup(ctx, duplicateGroupsSQL, instance, ownerArg(v), relationships.Algorithm, v.Principal, v.Admin, id, version, resolution)
}

func (s *ViewStore) resolveGroup(ctx context.Context, evidence string, args ...any) error {
	resolve := func(tx pgx.Tx) error {
		var visible, recorded bool
		if err := tx.QueryRow(ctx, evidence+resolveDuplicateGroupSQL, args...).Scan(&visible, &recorded); err != nil {
			return err
		}
		if !visible {
			return jobs.ErrNotFound
		}
		if !recorded {
			return jobs.ErrConflict
		}
		return nil
	}
	var err error
	for range 3 {
		err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, resolve)
		var pgErr *pgconn.PgError
		// Retry only a confirmed PostgreSQL abort, never an unknown commit result.
		if !errors.As(err, &pgErr) || pgErr.Code != pgSerializationFailure {
			break
		}
	}
	return mapErr(err)
}
