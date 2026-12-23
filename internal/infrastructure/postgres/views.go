package postgres

// S7a read models (internal/core/views) for the API's backend-for-frontend
// routes: Booru post links, media sources, asset detail, upload receipts
// and the administrator system views. Read only; every query is bounded.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// ViewStore serves the S7a read models.
type ViewStore struct{ pool *pgxpool.Pool }

// NewViewStore returns a ViewStore.
func NewViewStore(pool *pgxpool.Pool) *ViewStore { return &ViewStore{pool: pool} }

// SampleProfile is the derivative served as an asset's sample
// (derivatives.WholeProfile).
const SampleProfile = "whole-jpeg-1536.v1"

// maxLinkPosts bounds one Links call.
const maxLinkPosts = 200

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// ---- Booru links ---------------------------------------------------------------------

// Links returns the Processing bindings of the posts (active assets only).
// When several assets are bound to one post, a binding the viewer may read
// is preferred; Quarantined is true when any bound asset is quarantined.
// A non-administrator sees a binding as Visible only when it owns the asset
// and its own upload created the post (provenance created): a
// duplicate_existing or reconciled binding would reveal that someone else
// stored the same image (docs/security.md, duplicate-post oracle).
func (s *ViewStore) Links(ctx context.Context, v knowledge.Viewer, instance string, ids []int64) (map[int64]views.PostLink, error) {
	out := map[int64]views.PostLink{}
	if len(ids) == 0 {
		return out, nil
	}
	if len(ids) > maxLinkPosts {
		return nil, fmt.Errorf("%w: too many posts", jobs.ErrInvalidArgument)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT bp.external_post_id, s.asset_id::text, s.asset_revision, s.state,
		       ($3::text IS NULL OR (a.owner_principal = $3::text AND s.provenance = 'created')) AS visible,
		       EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined) AS quarantined,
		       CASE WHEN s.asset_revision = a.current_revision AND s.state = 'stored'
		             AND ($3::text IS NULL OR (a.owner_principal = $3::text AND s.provenance = 'created'))
		             AND NOT EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
		            THEN COALESCE((SELECT ss.content->'nsfw' FROM semantic_snapshots ss
		                 WHERE ss.asset_id = s.asset_id AND ss.asset_revision = s.asset_revision
		                 ORDER BY ss.snapshot_version DESC LIMIT 1), '{}'::jsonb)
		       END AS nsfw
		FROM booru_posts bp
		JOIN asset_storage s ON s.booru_post_id = bp.id
		JOIN assets a ON a.id = s.asset_id AND a.lifecycle = 'active'
		WHERE bp.booru_instance_id = $1 AND bp.external_post_id = ANY($2)
		ORDER BY bp.external_post_id, s.updated_at DESC
		LIMIT 1000`, instance, ids, ownerArg(v))
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var l views.PostLink
		var rawNSFW []byte
		if err := rows.Scan(&id, &l.AssetID, &l.Revision, &l.StorageState, &l.Visible, &l.Quarantined, &rawNSFW); err != nil {
			return nil, mapErr(err)
		}
		if rawNSFW != nil && l.Visible && !l.Quarantined {
			metadata := contentrating.ReadMetadata(rawNSFW)
			l.NSFW = &metadata
		}
		prev, seen := out[id]
		switch {
		case !seen:
			out[id] = l
		case !prev.Visible && l.Visible:
			l.Quarantined = l.Quarantined || prev.Quarantined
			out[id] = l
		default:
			prev.Quarantined = prev.Quarantined || l.Quarantined
			out[id] = prev
		}
	}
	return out, mapErr(rows.Err())
}

// OpenIncident reports an open writeback incident of the post.
func (s *ViewStore) OpenIncident(ctx context.Context, instance string, id int64) (bool, error) {
	var open bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM writeback_incidents
		WHERE booru_instance_id = $1 AND external_post_id = $2 AND state = 'open')`, instance, id).Scan(&open)
	return open, mapErr(err)
}

// DeletionGate reports whether active assets are bound to the post and
// whether each of them has an open deletion intent.
func (s *ViewStore) DeletionGate(ctx context.Context, instance string, id int64) (bool, bool, error) {
	var bound, withIntent int
	err := s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT a.id),
		       count(DISTINCT a.id) FILTER (WHERE EXISTS (SELECT 1 FROM deletion_intents d
		                                                  WHERE d.asset_id = a.id AND d.state = 'requested'))
		FROM booru_posts bp
		JOIN asset_storage s ON s.booru_post_id = bp.id
		JOIN assets a ON a.id = s.asset_id AND a.lifecycle = 'active'
		WHERE bp.booru_instance_id = $1 AND bp.external_post_id = $2`, instance, id).Scan(&bound, &withIntent)
	if err != nil {
		return false, false, mapErr(err)
	}
	return bound > 0, bound > 0 && withIntent == bound, nil
}

// ---- Media ---------------------------------------------------------------------------

// AssetMedia returns the media source of the asset's current revision
// (jobs.ErrNotFound when the viewer may not read the asset). A quarantined
// asset is returned with Quarantined set so the API refuses it explicitly.
func (s *ViewStore) AssetMedia(ctx context.Context, v knowledge.Viewer, assetID string) (views.AssetMediaSource, error) {
	if !corecontent.ValidUUID(assetID) {
		return views.AssetMediaSource{}, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	var m views.AssetMediaSource
	var state, inst, md5, sha *string
	var post *int64
	err := s.pool.QueryRow(ctx, `
		SELECT a.id::text, a.current_revision,
		       EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined),
		       s.state, s.booru_instance_id, CASE WHEN s.state = 'stored' THEN bp.external_post_id END,
		       s.booru_md5, encode(s.stored_sha256, 'hex')
		FROM assets a
		LEFT JOIN asset_storage s ON s.asset_id = a.id AND s.asset_revision = a.current_revision
		LEFT JOIN booru_posts bp ON bp.id = s.booru_post_id
		WHERE a.id = $1 AND a.lifecycle = 'active' AND ($2::text IS NULL OR a.owner_principal = $2::text)`,
		assetID, ownerArg(v)).Scan(&m.AssetID, &m.Revision, &m.Quarantined, &state, &inst, &post, &md5, &sha)
	if err != nil {
		return views.AssetMediaSource{}, wrapNotFound(mapErr(err), "asset")
	}
	if state != nil {
		m.StorageState = *state
	}
	if inst != nil {
		m.Instance = *inst
	}
	if post != nil {
		m.PostID = *post
	}
	if md5 != nil {
		m.BooruMD5 = *md5
	}
	if sha != nil {
		m.StoredSHA256 = *sha
	}
	if m.StorageState != "stored" {
		return m, nil
	}
	var a views.ArtifactRef
	err = s.pool.QueryRow(ctx, `
		SELECT storage_ref, encode(sha256, 'hex'), media_type, size_bytes
		FROM artifacts
		WHERE asset_id = $1 AND asset_revision = $2 AND preprocess_profile_id IN ($3, $5) AND region_key = ''
		  AND NOT synthetic AND lifecycle = 'active' AND encode(source_sha256, 'hex') = $4
		ORDER BY (preprocess_profile_id = $3) DESC, created_at DESC LIMIT 1`, m.AssetID, m.Revision, SampleProfile, m.StoredSHA256, corecontent.WholeConditionalProfile).
		Scan(&a.StorageRef, &a.SHA256, &a.MediaType, &a.Size)
	switch {
	case err == nil:
		m.Sample = &a
	case !errors.Is(err, pgx.ErrNoRows):
		return views.AssetMediaSource{}, mapErr(err)
	}
	return m, nil
}

// RegionCrop returns the crop artifact of a committed region of an active
// asset the viewer may read.
func (s *ViewStore) RegionCrop(ctx context.Context, v knowledge.Viewer, regionID string) (views.ArtifactRef, bool, error) {
	if !corecontent.ValidUUID(regionID) {
		return views.ArtifactRef{}, false, fmt.Errorf("%w: region", jobs.ErrNotFound)
	}
	var a views.ArtifactRef
	var q bool
	err := s.pool.QueryRow(ctx, `
		SELECT ar.storage_ref, encode(ar.sha256, 'hex'), ar.media_type, ar.size_bytes,
		       EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined)
		FROM regions rg
		JOIN region_outputs ro ON ro.region_id = rg.id
		JOIN artifacts ar ON ar.id = ro.artifact_id AND ar.lifecycle = 'active'
		JOIN assets a ON a.id = rg.asset_id AND a.lifecycle = 'active'
		WHERE rg.id = $1 AND ($2::text IS NULL OR a.owner_principal = $2::text)`, regionID, ownerArg(v)).
		Scan(&a.StorageRef, &a.SHA256, &a.MediaType, &a.Size, &q)
	if err != nil {
		return views.ArtifactRef{}, false, wrapNotFound(mapErr(err), "region")
	}
	return a, q, nil
}

// ---- Asset detail ----------------------------------------------------------------------

// maxDetailRows bounds the lists of an asset detail.
const maxDetailRows = 20

// AssetDetail returns the asset detail. Clients see their own active,
// non-quarantined assets; administrators see every active asset, a
// quarantined one with integrity.quarantined set.
func (s *ViewStore) AssetDetail(ctx context.Context, v knowledge.Viewer, assetID string) (views.AssetDetail, error) {
	if !corecontent.ValidUUID(assetID) {
		return views.AssetDetail{}, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	var d views.AssetDetail
	var quarantined bool
	err := s.pool.QueryRow(ctx, `
		SELECT a.id::text, a.source_type, a.lifecycle, a.generation, a.current_revision, a.created_at,
		       EXISTS (SELECT 1 FROM asset_integrity qi WHERE qi.asset_id = a.id AND qi.quarantined),
		       (SELECT n.id::text FROM graph_nodes n WHERE n.asset_id = a.id AND n.node_type = 'image')
		FROM assets a
		WHERE a.id = $1 AND a.lifecycle = 'active' AND ($2::text IS NULL OR a.owner_principal = $2::text)`,
		assetID, ownerArg(v)).Scan(&d.ID, &d.SourceType, &d.Lifecycle, &d.Generation, &d.CurrentRevision, &d.CreatedAt, &quarantined,
		&d.GraphNodeID)
	if err != nil {
		return views.AssetDetail{}, wrapNotFound(mapErr(err), "asset")
	}
	if quarantined && !v.Admin {
		return views.AssetDetail{}, fmt.Errorf("%w: asset", jobs.ErrNotFound)
	}
	d.CreatedAt = d.CreatedAt.UTC()
	if err := s.detailRevisions(ctx, &d); err != nil {
		return views.AssetDetail{}, err
	}
	// Duplicate-post oracle (docs/security.md): a non-administrator sees the
	// post, its provenance and the post's shared metadata only when its own
	// upload created the post.
	ownPost := v.Admin
	for i := range d.Revisions {
		st := d.Revisions[i].Storage
		if st == nil || v.Admin {
			continue
		}
		if st.Provenance != "created" {
			st.ExternalPostID, st.Provenance = nil, ""
		} else if d.Revisions[i].Revision == d.CurrentRevision {
			ownPost = true
		}
	}
	if err := s.detailIntegrity(ctx, &d); err != nil {
		return views.AssetDetail{}, err
	}
	if err := s.detailMeasurements(ctx, &d); err != nil {
		return views.AssetDetail{}, err
	}
	if err := s.detailTags(ctx, &d, ownPost); err != nil {
		return views.AssetDetail{}, err
	}
	if err := s.detailJobs(ctx, v, &d); err != nil {
		return views.AssetDetail{}, err
	}
	return d, nil
}

func (s *ViewStore) detailRevisions(ctx context.Context, d *views.AssetDetail) error {
	rows, err := s.pool.Query(ctx, `
		SELECT r.revision, r.lifecycle, encode(r.sha256, 'hex'), r.size_bytes, r.created_at,
		       s.state, s.booru_instance_id, bp.external_post_id, s.media_type, encode(s.stored_sha256, 'hex'),
		       s.stored_size, s.booru_md5, s.transformed, s.provenance, s.verified_at
		FROM asset_revisions r
		LEFT JOIN asset_storage s ON s.asset_id = r.asset_id AND s.asset_revision = r.revision
		LEFT JOIN booru_posts bp ON bp.id = s.booru_post_id
		WHERE r.asset_id = $1
		ORDER BY r.revision DESC LIMIT $2`, d.ID, maxDetailRows)
	if err != nil {
		return mapErr(err)
	}
	defer rows.Close()
	d.Revisions = []views.Revision{}
	for rows.Next() {
		var rv views.Revision
		var state, inst, mt, ssha, md5, prov *string
		var post, ssize *int64
		var transformed *bool
		var verified *time.Time
		if err := rows.Scan(&rv.Revision, &rv.Lifecycle, &rv.SHA256, &rv.SizeBytes, &rv.CreatedAt,
			&state, &inst, &post, &mt, &ssha, &ssize, &md5, &transformed, &prov, &verified); err != nil {
			return mapErr(err)
		}
		rv.CreatedAt = rv.CreatedAt.UTC()
		if state != nil {
			st := &views.Storage{State: *state, BooruInstance: deref(inst), MediaType: deref(mt), StoredSHA256: deref(ssha),
				StoredSize: ssize, BooruMD5: deref(md5), Transformed: transformed, Provenance: deref(prov), VerifiedAt: utcPtr(verified)}
			if *state == "stored" {
				st.ExternalPostID = post
			}
			rv.Storage = st
		}
		d.Revisions = append(d.Revisions, rv)
	}
	return mapErr(rows.Err())
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (s *ViewStore) detailIntegrity(ctx context.Context, d *views.AssetDetail) error {
	var in views.Integrity
	var seen, verified *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT i.status, i.quarantined, i.orphaned, i.last_seen_at, i.last_verified_at,
		       EXISTS (SELECT 1 FROM deletion_intents di WHERE di.asset_id = i.asset_id AND di.state = 'requested')
		FROM asset_integrity i WHERE i.asset_id = $1 AND i.asset_revision = $2`, d.ID, d.CurrentRevision).
		Scan(&in.Status, &in.Quarantined, &in.Orphaned, &seen, &verified, &in.DeletionIntent)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return mapErr(err)
	}
	in.LastSeenAt, in.LastVerifiedAt = utcPtr(seen), utcPtr(verified)
	d.Integrity = &in
	return nil
}

func (s *ViewStore) detailMeasurements(ctx context.Context, d *views.AssetDetail) error {
	rows, err := s.pool.Query(ctx, `
		SELECT m.id::text, m.algorithm_version, m.asset_revision, m.exif_orientation, m.oriented_width, m.oriented_height,
		       m.aspect_num, m.aspect_den, m.aspect_ratio, m.orientation, m.alpha_mode, m.opaque_fraction,
		       m.color_assumption, m.luma_mean, m.luma_median, m.luma_p05, m.luma_p95, m.luma_stddev,
		       m.created_at, coalesce(m.job_id::text, '')
		FROM image_measurements m
		WHERE m.asset_id = $1
		ORDER BY m.asset_revision DESC, m.created_at DESC LIMIT $2`, d.ID, maxDetailRows)
	if err != nil {
		return mapErr(err)
	}
	type row struct {
		id string
		m  views.Measurement
	}
	var list []row
	for rows.Next() {
		var r row
		var num, den int
		var mean, median, p05, p95, sd *float64
		if err := rows.Scan(&r.id, &r.m.AlgorithmVersion, &r.m.Revision, &r.m.EXIFOrientation, &r.m.OrientedWidth,
			&r.m.OrientedHeight, &num, &den, &r.m.AspectRatio, &r.m.Orientation, &r.m.AlphaMode, &r.m.OpaqueFraction,
			&r.m.ColorAssumption, &mean, &median, &p05, &p95, &sd, &r.m.MeasuredAt, &r.m.JobID); err != nil {
			rows.Close()
			return mapErr(err)
		}
		r.m.Aspect = fmt.Sprintf("%d:%d", num, den)
		r.m.MeasuredAt = r.m.MeasuredAt.UTC()
		if mean != nil && median != nil && p05 != nil && p95 != nil && sd != nil {
			r.m.Luma = &views.Luma{Mean: *mean, Median: *median, P05: *p05, P95: *p95, StdDev: *sd}
		}
		r.m.Classifications = []views.Classification{}
		list = append(list, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return mapErr(err)
	}
	d.Attributes.Measurements = []views.Measurement{}
	for _, r := range list {
		crows, err := s.pool.Query(ctx, `SELECT policy_version, brightness_class, orientation_class, technical_tags
			FROM image_classifications WHERE measurement_id = $1 ORDER BY policy_version LIMIT $2`, r.id, maxDetailRows)
		if err != nil {
			return mapErr(err)
		}
		for crows.Next() {
			var c views.Classification
			if err := crows.Scan(&c.PolicyVersion, &c.BrightnessClass, &c.OrientationClass, &c.TechnicalTags); err != nil {
				crows.Close()
				return mapErr(err)
			}
			if c.TechnicalTags == nil {
				c.TechnicalTags = []string{}
			}
			r.m.Classifications = append(r.m.Classifications, c)
		}
		crows.Close()
		if err := crows.Err(); err != nil {
			return mapErr(err)
		}
		d.Attributes.Measurements = append(d.Attributes.Measurements, r.m)
	}
	return nil
}

func (s *ViewStore) detailTags(ctx context.Context, d *views.AssetDetail, ownPost bool) error {
	d.Tags = views.TagProvenance{Technical: []views.TechnicalTag{}, Writeback: []views.WritebackTag{}}
	if !ownPost {
		d.Tags.BooruWithheld = true
	}
	// Booru tags as last read into Processing metadata (current revision's
	// stored post).
	var tags []string
	var typesRaw []byte
	var observed time.Time
	var inst string
	var post int64
	err := s.pool.QueryRow(ctx, `
		SELECT m.tags, m.tag_types, m.last_observed_at, bp.booru_instance_id, bp.external_post_id
		FROM asset_storage s
		JOIN booru_posts bp ON bp.id = s.booru_post_id
		JOIN booru_post_metadata m ON m.booru_post_id = bp.id AND m.metadata_version = bp.current_metadata_version
		WHERE s.asset_id = $1 AND s.asset_revision = $2 AND s.state = 'stored'`, d.ID, d.CurrentRevision).
		Scan(&tags, &typesRaw, &observed, &inst, &post)
	switch {
	case err == nil && !ownPost:
		post = 0 // writeback tags of the shared post are withheld too
	case err == nil:
		types := map[string]string{}
		_ = json.Unmarshal(typesRaw, &types)
		if tags == nil {
			tags = []string{}
		}
		o := observed.UTC()
		d.Tags.Booru = &views.BooruTags{Tags: tags, TagTypes: types, ObservedAt: &o}
	case !errors.Is(err, pgx.ErrNoRows):
		return mapErr(err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT t.tag, c.policy_version
		FROM image_measurements m
		JOIN image_classifications c ON c.measurement_id = m.id
		CROSS JOIN LATERAL unnest(c.technical_tags) AS t(tag)
		WHERE m.asset_id = $1 AND m.asset_revision = $2
		ORDER BY 2, 1 LIMIT 100`, d.ID, d.CurrentRevision)
	if err != nil {
		return mapErr(err)
	}
	for rows.Next() {
		var t views.TechnicalTag
		if err := rows.Scan(&t.Tag, &t.PolicyVersion); err != nil {
			rows.Close()
			return mapErr(err)
		}
		d.Tags.Technical = append(d.Tags.Technical, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return mapErr(err)
	}
	if post == 0 {
		return nil
	}
	rows, err = s.pool.Query(ctx, `SELECT tag, domain, state, applied_at FROM writeback_tag_origins
		WHERE booru_instance_id = $1 AND external_post_id = $2 ORDER BY applied_at DESC, tag LIMIT 100`, inst, post)
	if err != nil {
		return mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var t views.WritebackTag
		if err := rows.Scan(&t.Tag, &t.Domain, &t.State, &t.AddedAt); err != nil {
			return mapErr(err)
		}
		t.AddedAt = t.AddedAt.UTC()
		d.Tags.Writeback = append(d.Tags.Writeback, t)
	}
	return mapErr(rows.Err())
}

func (s *ViewStore) detailJobs(ctx context.Context, v knowledge.Viewer, d *views.AssetDetail) error {
	rows, err := s.pool.Query(ctx, `SELECT id::text, state, plan_version, asset_revision, created_at FROM jobs
		WHERE asset_id = $1 AND ($2::text IS NULL OR principal = $2::text)
		ORDER BY created_at DESC, id DESC LIMIT $3`, d.ID, ownerArg(v), maxDetailRows)
	if err != nil {
		return mapErr(err)
	}
	defer rows.Close()
	d.Jobs = []views.JobRef{}
	for rows.Next() {
		var j views.JobRef
		if err := rows.Scan(&j.ID, &j.State, &j.PlanVersion, &j.Revision, &j.CreatedAt); err != nil {
			return mapErr(err)
		}
		j.CreatedAt = j.CreatedAt.UTC()
		d.Jobs = append(d.Jobs, j)
	}
	return mapErr(rows.Err())
}

// ---- Upload receipts -------------------------------------------------------------------

// Receipts lists the principal's accepted uploads, newest first.
func (s *ViewStore) Receipts(ctx context.Context, q views.ReceiptQuery) ([]views.Receipt, error) {
	if q.Principal == "" || q.Scope == "" || q.Limit < 1 || q.Limit > 101 {
		return nil, fmt.Errorf("%w: receipt query", jobs.ErrInvalidArgument)
	}
	var afterAt *time.Time
	var afterID *string
	if q.AfterID != "" {
		afterAt, afterID = &q.AfterAt, &q.AfterID
	}
	rows, err := s.pool.Query(ctx, `
		SELECT j.idempotency_key, j.upload_batch, j.id::text, j.state, j.asset_id::text, j.asset_revision, j.plan_version,
		       encode(r.sha256, 'hex'), r.size_bytes, coalesce(s.state, ''), j.created_at,
		       coalesce(visible.canonical_asset_id::text,''), coalesce(visible.canonical_revision,0), er.job_id IS NOT NULL, coalesce(j.upload_filename,'')
		FROM jobs j
		JOIN asset_revisions r ON r.asset_id = j.asset_id AND r.revision = j.asset_revision
		LEFT JOIN asset_storage s ON s.asset_id = j.asset_id AND s.asset_revision = j.asset_revision
		LEFT JOIN exact_upload_reuses er ON er.job_id=j.id
		LEFT JOIN exact_upload_reuses visible ON visible.job_id=j.id AND EXISTS(
			SELECT 1 FROM assets ca JOIN asset_revisions cr ON cr.asset_id=ca.id AND cr.revision=ca.current_revision
			WHERE ca.id=er.canonical_asset_id AND ca.current_revision=er.canonical_revision AND ca.generation=er.canonical_generation
				AND ca.owner_principal=j.principal AND ca.lifecycle='active' AND cr.lifecycle='active'
				AND NOT EXISTS(SELECT 1 FROM asset_integrity ai WHERE ai.asset_id=ca.id AND (ai.quarantined OR ai.status<>'active'))
				AND NOT EXISTS(SELECT 1 FROM deletion_intents di WHERE di.asset_id=ca.id AND di.state='requested'))
		WHERE j.principal = $1 AND j.scope = $2
		  AND ($3 = '' OR j.idempotency_key = $3)
		  AND ($4 = '' OR j.upload_batch = $4)
		  AND ($5::timestamptz IS NULL OR (j.created_at, j.id) < ($5::timestamptz, $6::uuid))
		ORDER BY j.created_at DESC, j.id DESC LIMIT $7`,
		q.Principal, q.Scope, q.IdempotencyKey, q.Batch, afterAt, afterID, q.Limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	out := []views.Receipt{}
	for rows.Next() {
		var rc views.Receipt
		if err := rows.Scan(&rc.IdempotencyKey, &rc.Batch, &rc.JobID, &rc.State, &rc.AssetID, &rc.AssetRevision, &rc.PlanVersion,
			&rc.Input.SHA256, &rc.Input.SizeBytes, &rc.StorageState, &rc.CreatedAt, &rc.ResolvedAssetID,&rc.ResolvedRevision,&rc.ExactReused,&rc.OriginalFilename); err != nil {
			return nil, mapErr(err)
		}
		rc.CreatedAt = rc.CreatedAt.UTC()
		out = append(out, rc)
	}
	return out, mapErr(rows.Err())
}

// ---- System views ----------------------------------------------------------------------

var secretKeyRe = regexp.MustCompile(`(?i)(key|secret|token|password|passwd|authorization|credential|cookie)`)

// redactConfig removes values of secret-looking keys and URL user info
// (defense in depth: profiles never store credentials).
func redactConfig(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			if secretKeyRe.MatchString(k) {
				t[k] = "[REDACTED]"
				continue
			}
			t[k] = redactConfig(x)
		}
		return t
	case []any:
		for i := range t {
			t[i] = redactConfig(t[i])
		}
		return t
	case string:
		if i := strings.Index(t, "://"); i >= 0 {
			if at := strings.Index(t[i+3:], "@"); at >= 0 && !strings.Contains(t[i+3:i+3+at], "/") {
				return t[:i+3] + "[REDACTED]@" + t[i+3+at+1:]
			}
		}
		return t
	}
	return v
}

const usageColumns = `count(*),
	count(*) FILTER (WHERE state = 'succeeded'),
	count(*) FILTER (WHERE state = 'failed'),
	count(*) FILTER (WHERE state IN ('unknown', 'dispatched')),
	count(*) FILTER (WHERE state = 'not_sent'),
	coalesce(sum(cost_usd) FILTER (WHERE cost_status = 'reported'), 0)::text,
	coalesce(sum(estimated_usd) FILTER (WHERE state <> 'not_sent' AND cost_status IS DISTINCT FROM 'reported'
	                                     AND cost_status IS DISTINCT FROM 'none'), 0)::text,
	count(*) FILTER (WHERE state <> 'not_sent' AND NOT free_model
	                 AND (cost_status IS NULL OR cost_status = 'unknown')),
	count(*) FILTER (WHERE free_model)`

func scanUsage(dst []any, u *views.Usage) []any {
	return append(dst, &u.Requests, &u.Succeeded, &u.Failed, &u.Unknown, &u.NotSent, &u.ActualUSD, &u.EstimatedUSD,
		&u.UnknownCostRequests, &u.FreeModelRequests)
}

func zeroUsage() views.Usage { return views.Usage{ActualUSD: "0", EstimatedUSD: "0"} }

// Providers returns the registered profiles (redacted) and the usage of
// provider requests created since since.
func (s *ViewStore) Providers(ctx context.Context, since time.Time) (views.Providers, error) {
	var pv views.Providers
	rows, err := s.pool.Query(ctx, `SELECT id, capability, provider, model, model_revision, dimension,
		coalesce(connection, ''), coalesce(contract_version, ''), coalesce(params, '{}'), created_at
		FROM provider_profiles ORDER BY capability, id LIMIT 200`)
	if err != nil {
		return pv, mapErr(err)
	}
	idx := map[string]int{}
	for rows.Next() {
		var p views.ProviderProfile
		var provider, revision, conn, contract, params string
		var dim *int
		if err := rows.Scan(&p.ID, &p.Capability, &provider, &p.Model, &revision, &dim, &conn, &contract, &params, &p.CreatedAt); err != nil {
			rows.Close()
			return pv, mapErr(err)
		}
		cfg := map[string]any{"provider": provider, "model_revision": revision}
		if dim != nil {
			cfg["dimension"] = *dim
		}
		if conn != "" {
			cfg["connection"] = conn
		}
		if contract != "" {
			cfg["contract_version"] = contract
		}
		var pm map[string]any
		if json.Unmarshal([]byte(params), &pm) == nil && len(pm) > 0 {
			cfg["params"] = redactConfig(pm)
		}
		p.Config = redactConfig(cfg).(map[string]any)
		p.Version = revision
		p.CreatedAt = p.CreatedAt.UTC()
		p.Usage = zeroUsage()
		idx[p.ID] = len(pv.Profiles)
		pv.Profiles = append(pv.Profiles, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return pv, mapErr(err)
	}
	pv.UnprofiledUsage, pv.Totals = zeroUsage(), zeroUsage()
	urows, err := s.pool.Query(ctx, `SELECT GROUPING(profile_id), coalesce(profile_id, ''), `+usageColumns+`
		FROM provider_requests WHERE created_at >= $1 GROUP BY ROLLUP (profile_id)`, since)
	if err != nil {
		return pv, mapErr(err)
	}
	defer urows.Close()
	for urows.Next() {
		var g int
		var id string
		var u views.Usage
		if err := urows.Scan(scanUsage([]any{&g, &id}, &u)...); err != nil {
			return pv, mapErr(err)
		}
		switch i, ok := idx[id]; {
		case g == 1:
			pv.Totals = u
		case id == "":
			pv.UnprofiledUsage = u
		case ok:
			pv.Profiles[i].Usage = u
		default:
			// Usage of a profile that is no longer listed (bounded list).
			pv.UnprofiledUsage = u
		}
	}
	return pv, mapErr(urows.Err())
}

// Messaging returns route revisions and outbox counts per backend.
func (s *ViewStore) Messaging(ctx context.Context) ([]views.BackendDB, error) {
	byName := map[string]*views.BackendDB{}
	var order []string
	get := func(n string) *views.BackendDB {
		b, ok := byName[n]
		if !ok {
			b = &views.BackendDB{Name: n, Routes: []views.RouteRevision{}}
			byName[n] = b
			order = append(order, n)
		}
		return b
	}
	rows, err := s.pool.Query(ctx, `SELECT backend, revision, description, created_at FROM messaging_route_revisions
		ORDER BY backend, revision LIMIT 500`)
	if err != nil {
		return nil, mapErr(err)
	}
	for rows.Next() {
		var n string
		var rr views.RouteRevision
		if err := rows.Scan(&n, &rr.Revision, &rr.Description, &rr.CreatedAt); err != nil {
			rows.Close()
			return nil, mapErr(err)
		}
		rr.CreatedAt = rr.CreatedAt.UTC()
		b := get(n)
		b.Routes = append(b.Routes, rr)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `
		SELECT backend,
		       count(*) FILTER (WHERE status = 'pending' AND claimed_by IS NULL),
		       count(*) FILTER (WHERE status = 'pending' AND claimed_by IS NOT NULL),
		       count(*) FILTER (WHERE status = 'dead'),
		       count(*) FILTER (WHERE status = 'published' AND published_at > now() - interval '1 hour'),
		       min(created_at) FILTER (WHERE status = 'pending')
		FROM outbox
		WHERE status <> 'published' OR published_at > now() - interval '1 hour'
		GROUP BY backend`)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		var o views.Outbox
		var oldest *time.Time
		if err := rows.Scan(&n, &o.Pending, &o.Claimed, &o.Dead, &o.PublishedLastHour, &oldest); err != nil {
			return nil, mapErr(err)
		}
		o.OldestPendingAt = utcPtr(oldest)
		get(n).Outbox = o
	}
	if err := rows.Err(); err != nil {
		return nil, mapErr(err)
	}
	out := make([]views.BackendDB, 0, len(order))
	for _, n := range order {
		out = append(out, *byName[n])
	}
	return out, nil
}

// Storage returns integrity, staging and artifact counts.
func (s *ViewStore) Storage(ctx context.Context) (views.StorageView, error) {
	var sv views.StorageView
	sv.Integrity.ByStatus = map[string]int{}
	sv.StorageStates = map[string]int{}
	if err := s.countInto(ctx, `SELECT status, count(*) FROM asset_integrity GROUP BY status`, sv.Integrity.ByStatus); err != nil {
		return sv, err
	}
	if err := s.countInto(ctx, `SELECT state, count(*) FROM asset_storage GROUP BY state`, sv.StorageStates); err != nil {
		return sv, err
	}
	var last *time.Time
	err := s.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM asset_integrity WHERE quarantined),
		(SELECT count(*) FROM asset_integrity WHERE orphaned),
		(SELECT count(*) FROM deletion_intents WHERE state = 'requested'),
		(SELECT max(finished_at) FROM integrity_scans WHERE state = 'completed')`).
		Scan(&sv.Integrity.Quarantined, &sv.Integrity.Orphaned, &sv.Integrity.OpenDeletionIntents, &last)
	if err != nil {
		return sv, mapErr(err)
	}
	sv.Integrity.LastScanAt = utcPtr(last)
	err = s.pool.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(r.size_bytes), 0)
		FROM assets a JOIN asset_revisions r ON r.asset_id = a.id AND r.storage_ref = a.source_key
		WHERE (a.source_type = 'staged_mock' AND a.lifecycle = 'active' AND r.lifecycle = 'active')
		   OR (a.source_type = 'staged_upload' AND `+uploadRetained+`)`).Scan(&sv.Staging.RetainedInputs, &sv.Staging.RetainedBytes)
	if err != nil {
		return sv, mapErr(err)
	}
	rows, err := s.pool.Query(ctx, `SELECT preprocess_profile_id, count(*), sum(size_bytes) FROM artifacts
		WHERE lifecycle = 'active' GROUP BY 1 ORDER BY 1 LIMIT 100`)
	if err != nil {
		return sv, mapErr(err)
	}
	defer rows.Close()
	sv.Artifacts.ByProfile = []views.ArtifactProfile{}
	for rows.Next() {
		var a views.ArtifactProfile
		if err := rows.Scan(&a.Profile, &a.Count, &a.Bytes); err != nil {
			return sv, mapErr(err)
		}
		sv.Artifacts.TotalBytes += a.Bytes
		sv.Artifacts.ByProfile = append(sv.Artifacts.ByProfile, a)
	}
	return sv, mapErr(rows.Err())
}

func (s *ViewStore) countInto(ctx context.Context, sql string, dst map[string]int) error {
	rows, err := s.pool.Query(ctx, sql)
	if err != nil {
		return mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return mapErr(err)
		}
		dst[k] = n
	}
	return mapErr(rows.Err())
}

// Events returns the newest step failures, lifecycle events and writeback
// incidents (at most limit each).
func (s *ViewStore) Events(ctx context.Context, limit int) (views.Events, error) {
	var ev views.Events
	if limit < 1 || limit > 100 {
		return ev, fmt.Errorf("%w: limit", jobs.ErrInvalidArgument)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT f.occurred_at, f.job_id::text, st.name, f.attempt, f.error_code, f.failure_class, f.message
		FROM job_step_failures f JOIN job_steps st ON st.id = f.step_id
		ORDER BY f.id DESC LIMIT $1`, limit)
	if err != nil {
		return ev, mapErr(err)
	}
	ev.Failures = []views.FailureEvent{}
	for rows.Next() {
		var f views.FailureEvent
		if err := rows.Scan(&f.At, &f.JobID, &f.Step, &f.Attempt, &f.Code, &f.Class, &f.Message); err != nil {
			rows.Close()
			return ev, mapErr(err)
		}
		f.At = f.At.UTC()
		ev.Failures = append(ev.Failures, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ev, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `SELECT created_at, asset_id::text, asset_revision, coalesce(from_status, ''), to_status,
		reason, actor FROM lifecycle_events ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return ev, mapErr(err)
	}
	ev.Lifecycle = []views.LifecycleEvent{}
	for rows.Next() {
		var l views.LifecycleEvent
		if err := rows.Scan(&l.At, &l.AssetID, &l.Revision, &l.From, &l.To, &l.Reason, &l.Actor); err != nil {
			rows.Close()
			return ev, mapErr(err)
		}
		l.At = l.At.UTC()
		ev.Lifecycle = append(ev.Lifecycle, l)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ev, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `SELECT created_at, id::text, kind, external_post_id, state = 'open'
		FROM writeback_incidents ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil {
		return ev, mapErr(err)
	}
	defer rows.Close()
	ev.Incidents = []views.IncidentEvent{}
	for rows.Next() {
		var i views.IncidentEvent
		if err := rows.Scan(&i.At, &i.ID, &i.Kind, &i.PostID, &i.Open); err != nil {
			return ev, mapErr(err)
		}
		i.At = i.At.UTC()
		ev.Incidents = append(ev.Incidents, i)
	}
	return ev, mapErr(rows.Err())
}

// maxCatalogRows bounds the search catalog (spaces, members and rerank
// profiles each).
const maxCatalogRows = 100

// SearchCatalog lists the registered vector spaces with their members and
// the rerank profiles (S7b, GET /v1/search/spaces). Identity fields only.
func (s *ViewStore) SearchCatalog(ctx context.Context) (views.SearchCatalog, error) {
	c := views.SearchCatalog{Spaces: []views.SearchSpace{}, RerankProfiles: []views.ProfileRef{}}
	rows, err := s.pool.Query(ctx, `
		SELECT id, dimension, metric, description FROM vector_spaces ORDER BY id LIMIT $1`, maxCatalogRows)
	if err != nil {
		return c, mapErr(err)
	}
	idx := map[string]int{}
	for rows.Next() {
		var sp views.SearchSpace
		if err := rows.Scan(&sp.ID, &sp.Dimension, &sp.Metric, &sp.Description); err != nil {
			rows.Close()
			return c, mapErr(err)
		}
		sp.Members = []views.SpaceMember{}
		idx[sp.ID] = len(c.Spaces)
		c.Spaces = append(c.Spaces, sp)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return c, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `
		SELECT space_id, profile_id, role, input_scopes FROM vector_space_members
		ORDER BY space_id, profile_id LIMIT $1`, maxCatalogRows)
	if err != nil {
		return c, mapErr(err)
	}
	for rows.Next() {
		var spaceID string
		var m views.SpaceMember
		if err := rows.Scan(&spaceID, &m.ProfileID, &m.Role, &m.InputScopes); err != nil {
			rows.Close()
			return c, mapErr(err)
		}
		if i, ok := idx[spaceID]; ok {
			c.Spaces[i].Members = append(c.Spaces[i].Members, m)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return c, mapErr(err)
	}
	rows, err = s.pool.Query(ctx, `
		SELECT id, capability FROM provider_profiles WHERE capability = 'rerank' ORDER BY id LIMIT $1`, maxCatalogRows)
	if err != nil {
		return c, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var p views.ProfileRef
		if err := rows.Scan(&p.ID, &p.Capability); err != nil {
			return c, mapErr(err)
		}
		c.RerankProfiles = append(c.RerankProfiles, p)
	}
	return c, mapErr(rows.Err())
}
