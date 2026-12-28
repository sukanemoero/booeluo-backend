package postgres

import (
	"context"
	"encoding/json"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	corecontent "github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// AttributesStore persists objective image attributes, their
// classifications, preprocessing profiles and derived artifacts of a
// verified stored revision (migration 0011), as the fenced reads/commit of
// the attributes step (coreattr.StepStore), plus read queries.
//
// Every write verifies, in the same transaction, the attempt's lease (as
// StorageStore), that the job's asset revision is still active at the
// job's generation and that the revision is stored with exactly the
// digest the result names (the foreign keys pin the digest; the stored
// state and generation are checked here).
type AttributesStore struct {
	pool *pgxpool.Pool
}

// NewAttributesStore returns an AttributesStore.
func NewAttributesStore(pool *pgxpool.Pool) *AttributesStore { return &AttributesStore{pool: pool} }

var _ coreattr.StepStore = (*AttributesStore)(nil)

// EventAttributesMeasured is appended with every attributes commit.
const EventAttributesMeasured = "attributes.measured"

func beginAttributesAttempt(ctx context.Context, tx pgx.Tx, l jobs.Lease) (jobs.Job, jobs.Step, error) {
	job, err := getJob(ctx, tx, l.JobID, true)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	st, err := checkLease(ctx, tx, l)
	if err != nil {
		return jobs.Job{}, jobs.Step{}, err
	}
	if !jobs.MeasuresAttributes(job.PlanVersion) || st.Name != jobs.P2AttributesStep {
		return jobs.Job{}, jobs.Step{}, fmt.Errorf("%w: step %s of plan %s is not an attributes step",
			jobs.ErrInvalidArgument, st.Name, job.PlanVersion)
	}
	return job, st, nil
}

// storedTarget reads (share lock) the verified stored binding.
func storedTarget(ctx context.Context, tx pgx.Tx, job jobs.Job) (coreattr.Target, error) {
	t := coreattr.Target{Ref: corecontent.RevisionRef{AssetID: job.AssetID, Revision: job.AssetRevision, Generation: job.AssetGeneration}}
	src,gen,err:=nativeSourceForAsset(ctx,tx,job.AssetID,job.AssetRevision)
	if err!=nil{return coreattr.Target{},err}
	if src!=nil{
		if gen!=job.AssetGeneration{return coreattr.Target{},jobs.ErrInputInvalidated}
		sum,_:=hex.DecodeString(src.SHA256)
		copy(t.Ref.StoredSHA256[:],sum)
		t.Native,t.PostID,t.StoredSize=true,src.PostID,src.FileSize
		return t,nil
	}
	var state string
	var sum []byte
	var size *int64
	var instance string
	err = tx.QueryRow(ctx, `
		SELECT s.state, s.booru_instance_id, coalesce(p.external_post_id, 0), s.stored_sha256, s.stored_size
		FROM asset_storage s LEFT JOIN booru_posts p ON p.id = s.booru_post_id
		WHERE s.asset_id = $1 AND s.asset_revision = $2
		FOR SHARE OF s`, job.AssetID, job.AssetRevision).Scan(&state, &instance, &t.PostID, &sum, &size)
	if errors.Is(err, pgx.ErrNoRows) {
		return coreattr.Target{}, fmt.Errorf("%w: no storage record", coreattr.ErrNotStored)
	}
	if err != nil {
		return coreattr.Target{}, mapErr(err)
	}
	if state != "stored" || len(sum) != 32 || size == nil || t.PostID < 1 {
		return coreattr.Target{}, fmt.Errorf("%w: storage is %s", coreattr.ErrNotStored, state)
	}
	copy(t.Ref.StoredSHA256[:], sum)
	t.StoredSize, t.Instance = *size, booru.InstanceID(instance)
	return t, nil
}

// StoredRevision implements corecontent.RevisionReader (outside any attempt).
func (s *AttributesStore) StoredRevision(ctx context.Context, assetID string, revision int) (corecontent.RevisionRef, error) {
	ref := corecontent.RevisionRef{AssetID: assetID, Revision: revision}
	src,gen,err:=nativeSourceForAsset(ctx,s.pool,assetID,revision)
	if err!=nil{return corecontent.RevisionRef{},err}
	if src!=nil{
		sum,_:=hex.DecodeString(src.SHA256)
		copy(ref.StoredSHA256[:],sum)
		ref.Generation=gen
		return ref,nil
	}
	var sum []byte
	err = s.pool.QueryRow(ctx, `
		SELECT a.generation, s.stored_sha256 FROM asset_storage s
		JOIN assets a ON a.id = s.asset_id
		JOIN asset_revisions r ON r.asset_id = s.asset_id AND r.revision = s.asset_revision
		WHERE s.asset_id = $1 AND s.asset_revision = $2 AND s.state = 'stored'
		  AND a.lifecycle = 'active' AND r.lifecycle = 'active'`, assetID, revision).Scan(&ref.Generation, &sum)
	if err != nil {
		return corecontent.RevisionRef{}, mapErr(wrapNotFound(err, "stored revision"))
	}
	copy(ref.StoredSHA256[:], sum)
	return ref, nil
}

// Target implements attributes.Store.
func (s *AttributesStore) Target(ctx context.Context, l jobs.Lease) (coreattr.Target, error) {
	var t coreattr.Target
	var outcome error
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, st, err := beginAttributesAttempt(ctx, tx, l)
		if err != nil {
			return err
		}
		if st.State == jobs.StateCancelRequested {
			outcome = fmt.Errorf("%w: attributes not measured", jobs.ErrCanceled)
			return finishCanceled(ctx, tx, job, st)
		}
		if err := requireActiveInput(ctx, tx, job); err != nil {
			return err
		}
		t, err = storedTarget(ctx, tx, job)
		return err
	})
	if err != nil {
		return coreattr.Target{}, mapErr(err)
	}
	if outcome != nil {
		return coreattr.Target{}, outcome
	}
	return t, nil
}

// Complete implements attributes.Store. It commits through the runtime's
// generic fenced step commit (StepStore.CompleteStepWith: lease, cancel and
// active-input checks, job_step_results row, step succeeded, job refresh)
// and writes measurement, classification, profiles and artifacts in the
// same transaction.
func (s *AttributesStore) Complete(ctx context.Context, l jobs.Lease, r coreattr.Result) (coreattr.Committed, error) {
	m := r.Measurement
	if err := m.Validate(); err != nil {
		return coreattr.Committed{}, err
	}
	for _, a := range r.Artifacts {
		if err := a.Validate(); err != nil {
			return coreattr.Committed{}, err
		}
		if a.Source != m.Source {
			return coreattr.Committed{}, fmt.Errorf("%w: artifact source differs from the measurement source", jobs.ErrInvalidArgument)
		}
	}
	var out coreattr.Committed
	_, err := NewStepStore(s.pool).CompleteStepWith(ctx, l, func(ctx context.Context, tx pgx.Tx, job jobs.Job, st jobs.Step) (StepResult, error) {
		out = coreattr.Committed{}
		if !jobs.MeasuresAttributes(job.PlanVersion) || st.Name != jobs.P2AttributesStep {
			return StepResult{}, fmt.Errorf("%w: step %s of plan %s is not an attributes step",
				jobs.ErrInvalidArgument, st.Name, job.PlanVersion)
		}
		t, err := storedTarget(ctx, tx, job)
		if err != nil {
			return StepResult{}, err
		}
		if t.Ref != m.Source {
			return StepResult{}, fmt.Errorf("%w: measurement source is not the job's stored revision", jobs.ErrInvalidArgument)
		}
		out.MeasurementID, out.Created, err = insertMeasurement(ctx, tx, st, m)
		if err != nil {
			return StepResult{}, err
		}
		if r.Fingerprint!=nil {
			if err:=commitImageRelationships(ctx,tx,job,st,m,*r.Fingerprint);err!=nil{return StepResult{},err}
		}
		c := r.Classification
		c.MeasurementID = out.MeasurementID
		if err := c.Validate(); err != nil {
			return StepResult{}, err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO image_classifications (measurement_id, policy_version, brightness_class, orientation_class, technical_tags)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT (measurement_id, policy_version) DO NOTHING`,
			c.MeasurementID, c.PolicyVersion, string(c.Brightness), string(c.Orientation), append([]string{}, c.TechnicalTags...)); err != nil {
			return StepResult{}, mapErr(err)
		}
		nobs, err := insertTechnicalTagObservations(ctx, tx, l, job, m, c)
		if err != nil {
			return StepResult{}, err
		}
		for _, p := range r.Profiles {
			if err := putProfile(ctx, tx, p); err != nil {
				return StepResult{}, err
			}
		}
		for _, a := range r.Artifacts {
			if err := insertArtifact(ctx, tx, st, a); err != nil {
				return StepResult{}, err
			}
		}
		if _, err := appendEvent(ctx, tx, job.ID, EventAttributesMeasured, map[string]any{
			"step_id": st.ID, "measurement_id": out.MeasurementID, "policy_version": c.PolicyVersion,
			"brightness": c.Brightness, "orientation": c.Orientation, "artifacts": len(r.Artifacts),
			"technical_tag_observations": nobs,
		}); err != nil {
			return StepResult{}, err
		}
		res, err := json.Marshal(map[string]any{"measurement_id": out.MeasurementID, "policy_version": c.PolicyVersion,
			"brightness": c.Brightness, "orientation": c.Orientation, "artifacts": len(r.Artifacts),
			"technical_tag_observations": nobs})
		if err != nil {
			return StepResult{}, err
		}
		return StepResult{Output: res}, nil
	})
	if err != nil {
		return coreattr.Committed{}, err
	}
	return out, nil
}

// insertTechnicalTagObservations records the classification's technical
// tags as observations of the measured revision (kind technical_tag,
// source computed, source ref = classification policy version, unscored),
// so fusion adopts them into semantic snapshots and rerank text. They stay
// proposals: the value is marked proposal_only and nothing here writes to
// the Booru. Idempotent: a tag already observed (active) for the revision
// under the same policy version is not recorded again. Returns the number
// of observations written.
func insertTechnicalTagObservations(ctx context.Context, tx pgx.Tx, l jobs.Lease, job jobs.Job, m coreattr.Measurement, c coreattr.Classification) (int, error) {
	if len(c.TechnicalTags) == 0 {
		return 0, nil
	}
	ref := m.Source
	ref.Generation = job.AssetGeneration
	if err := boundToJob(job, ref); err != nil {
		return 0, err
	}
	if err := lockStoredRevision(ctx, tx, ref); err != nil {
		return 0, err
	}
	n := 0
	for _, tag := range c.TechnicalTags {
		var exists bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM observations WHERE asset_id = $1 AND asset_revision = $2 AND kind = 'technical_tag'
			    AND source_kind = 'computed' AND source_ref = $3 AND lifecycle = 'active' AND value ->> 'tag' = $4)`,
			ref.AssetID, ref.Revision, c.PolicyVersion, tag).Scan(&exists); err != nil {
			return 0, mapErr(err)
		}
		if exists {
			continue
		}
		v, err := json.Marshal(map[string]any{"tag": tag, "namespace": "technical", "origin": "attributes",
			"basis": coreattr.TechnicalTagBasis(tag), "policy_version": c.PolicyVersion,
			"measurement_id": c.MeasurementID, "algorithm_version": m.AlgorithmVersion, "proposal_only": true})
		if err != nil {
			return 0, err
		}
		o := evidence.Observation{Subject: ref, Kind: evidence.KindTechnicalTag, SourceKind: evidence.SourceComputed,
			SourceRef: c.PolicyVersion, Value: v, ScoreKind: evidence.ScoreNone}
		if err := o.Validate(); err != nil {
			return 0, err
		}
		if _, err := insertObservation(ctx, tx, &l, o, nil); err != nil {
			return 0, mapErr(err)
		}
		n++
	}
	return n, nil
}

func insertMeasurement(ctx context.Context, tx pgx.Tx, st jobs.Step, m coreattr.Measurement) (string, bool, error) {
	extra := m.Extra
	if len(extra) == 0 {
		extra = json.RawMessage(`{}`)
	}
	var b [5]any
	if m.Brightness != nil {
		b = [5]any{m.Brightness.Mean, m.Brightness.Median, m.Brightness.P05, m.Brightness.P95, m.Brightness.StdDev}
	}
	var id string
	err := tx.QueryRow(ctx, `
		INSERT INTO image_measurements (asset_id, asset_revision, source_sha256, algorithm_version, exif_orientation,
			oriented_width, oriented_height, aspect_num, aspect_den, aspect_ratio, orientation, alpha_mode, opaque_fraction,
			color_assumption, luma_mean, luma_median, luma_p05, luma_p95, luma_stddev, extra, job_id, step_id, attempt, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)
		ON CONFLICT (asset_id, asset_revision, algorithm_version) DO NOTHING
		RETURNING id::text`,
		m.Source.AssetID, m.Source.Revision, m.Source.StoredSHA256[:], m.AlgorithmVersion, m.ExifOrientation,
		m.OrientedWidth, m.OrientedHeight, m.AspectNum, m.AspectDen, m.AspectRatio, string(m.Orientation), string(m.AlphaMode),
		m.OpaqueFraction, string(m.Color), b[0], b[1], b[2], b[3], b[4], string(extra), st.JobID, st.ID, st.Attempt, st.FencingToken).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", false, mapErr(err)
	}
	// Already measured with this algorithm (replay or an earlier job): the
	// first row stays authoritative; its digest must be the same.
	var sum []byte
	if err := tx.QueryRow(ctx, `SELECT id::text, source_sha256 FROM image_measurements
		WHERE asset_id = $1 AND asset_revision = $2 AND algorithm_version = $3`,
		m.Source.AssetID, m.Source.Revision, m.AlgorithmVersion).Scan(&id, &sum); err != nil {
		return "", false, mapErr(err)
	}
	if string(sum) != string(m.Source.StoredSHA256[:]) {
		return "", false, fmt.Errorf("%w: existing measurement has another digest", jobs.ErrConflict)
	}
	return id, false, nil
}

// putProfile registers an immutable preprocessing profile; an existing id
// must have the same fingerprint.
func putProfile(ctx context.Context, tx pgx.Tx, p corecontent.PreprocessProfile) error {
	if err := p.Validate(); err != nil {
		return err
	}
	fp := p.Fingerprint()
	params := p.Params
	if len(params) == 0 {
		params = json.RawMessage(`{}`)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO preprocess_profiles (id, kind, algorithm_version, params, fingerprint)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING`,
		p.ID, string(p.Kind), p.AlgorithmVersion, string(params), fp[:]); err != nil {
		return mapErr(err)
	}
	var got []byte
	if err := tx.QueryRow(ctx, `SELECT fingerprint FROM preprocess_profiles WHERE id = $1`, p.ID).Scan(&got); err != nil {
		return mapErr(err)
	}
	if string(got) != string(fp[:]) {
		return fmt.Errorf("%w: preprocess profile %s is registered with another definition", jobs.ErrConflict, p.ID)
	}
	return nil
}

func insertArtifact(ctx context.Context, tx pgx.Tx, st jobs.Step, a corecontent.Artifact) error {
	tr, err := json.Marshal(a.Transform)
	if err != nil {
		return fmt.Errorf("%w: transform: %v", jobs.ErrInvalidArgument, err)
	}
	d := a.Transform.Digest()
	_, err = tx.Exec(ctx, `
		INSERT INTO artifacts (asset_id, asset_revision, source_sha256, preprocess_profile_id, region_key, transform,
			transform_digest, synthetic, media_type, width, height, sha256, size_bytes, storage_ref, job_id, step_id, attempt, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
		ON CONFLICT (asset_id, asset_revision, preprocess_profile_id, region_key, transform_digest) DO NOTHING`,
		a.Source.AssetID, a.Source.Revision, a.Source.StoredSHA256[:], a.PreprocessProfile, a.RegionKey, string(tr), d[:],
		a.Synthetic, a.MediaType, a.Transform.OutputWidth, a.Transform.OutputHeight, a.SHA256[:], a.Size, a.StorageRef,
		st.JobID, st.ID, st.Attempt, st.FencingToken)
	return mapErr(err)
}

// --- reads ------------------------------------------------------------------------

// Measurement implements the read side of attributes.Store.
func (s *AttributesStore) Measurement(ctx context.Context, assetID string, revision int, algorithmVersion string) (coreattr.Measurement, error) {
	return scanMeasurement(s.pool.QueryRow(ctx, `SELECT `+measurementColumns+` FROM image_measurements m
		JOIN assets a ON a.id = m.asset_id
		WHERE m.asset_id = $1 AND m.asset_revision = $2 AND m.algorithm_version = $3`, assetID, revision, algorithmVersion))
}

const measurementColumns = `m.id::text, m.asset_id::text, m.asset_revision, a.generation, m.source_sha256, m.algorithm_version,
	m.exif_orientation, m.oriented_width, m.oriented_height, m.aspect_num, m.aspect_den, m.aspect_ratio, m.orientation,
	m.alpha_mode, m.opaque_fraction, m.color_assumption, m.luma_mean, m.luma_median, m.luma_p05, m.luma_p95, m.luma_stddev, m.extra::text`

func scanMeasurement(row pgx.Row) (coreattr.Measurement, error) {
	var m coreattr.Measurement
	var sum []byte
	var orient, alpha, color, extra string
	var mean, median, p05, p95, sd *float64
	err := row.Scan(&m.ID, &m.Source.AssetID, &m.Source.Revision, &m.Source.Generation, &sum, &m.AlgorithmVersion,
		&m.ExifOrientation, &m.OrientedWidth, &m.OrientedHeight, &m.AspectNum, &m.AspectDen, &m.AspectRatio, &orient,
		&alpha, &m.OpaqueFraction, &color, &mean, &median, &p05, &p95, &sd, &extra)
	if err != nil {
		return coreattr.Measurement{}, mapErr(wrapNotFound(err, "measurement"))
	}
	copy(m.Source.StoredSHA256[:], sum)
	m.Orientation, m.AlphaMode, m.Color = coreattr.Orientation(orient), coreattr.AlphaMode(alpha), coreattr.ColorAssumption(color)
	if mean != nil {
		m.Brightness = &coreattr.Brightness{Mean: *mean, Median: *median, P05: *p05, P95: *p95, StdDev: *sd}
	}
	m.Extra = json.RawMessage(extra)
	return m, nil
}

// AttributeFilter selects stored measurements and their classification
// under one policy version (exact numeric ranges and bounded categories).
type AttributeFilter struct {
	PolicyVersion string
	Orientation   coreattr.Orientation
	Brightness    coreattr.BrightnessClass
	MinAspect     float64
	MaxAspect     float64
	MinLumaMean   *float64
	MaxLumaMean   *float64
	Tag           string
	Limit         int
}

// AttributeRow is one filter result.
type AttributeRow struct {
	Measurement    coreattr.Measurement
	Classification coreattr.Classification
}

// FindAttributes returns active stored revisions whose attributes match f
// (newest first, at most f.Limit <= 100) for the API's range and category
// filters.
func (s *AttributesStore) FindAttributes(ctx context.Context, f AttributeFilter) ([]AttributeRow, error) {
	if f.Limit < 1 || f.Limit > 100 {
		return nil, fmt.Errorf("%w: limit must be 1..100", jobs.ErrInvalidArgument)
	}
	if !corecontent.ValidVersion(f.PolicyVersion) {
		return nil, fmt.Errorf("%w: policy version is required", jobs.ErrInvalidArgument)
	}
	rows, err := s.pool.Query(ctx, `SELECT `+measurementColumns+`, c.policy_version, c.brightness_class, c.orientation_class, c.technical_tags
		FROM image_measurements m
		JOIN image_classifications c ON c.measurement_id = m.id AND c.policy_version = $1
		JOIN assets a ON a.id = m.asset_id AND a.lifecycle = 'active'
		JOIN asset_storage st ON st.asset_id = m.asset_id AND st.asset_revision = m.asset_revision
		     AND st.state = 'stored' AND st.stored_sha256 = m.source_sha256
		WHERE ($2 = '' OR c.orientation_class = $2) AND ($3 = '' OR c.brightness_class = $3)
		  AND ($4 = 0 OR m.aspect_ratio >= $4) AND ($5 = 0 OR m.aspect_ratio <= $5)
		  AND ($6::double precision IS NULL OR m.luma_mean >= $6) AND ($7::double precision IS NULL OR m.luma_mean <= $7)
		  AND ($8 = '' OR $8 = ANY (c.technical_tags))
		ORDER BY m.created_at DESC, m.id LIMIT $9`,
		f.PolicyVersion, string(f.Orientation), string(f.Brightness), f.MinAspect, f.MaxAspect, f.MinLumaMean, f.MaxLumaMean, f.Tag, f.Limit)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []AttributeRow
	for rows.Next() {
		var r AttributeRow
		var sum []byte
		var orient, alpha, color, extra, pv, bc, oc string
		var mean, median, p05, p95, sd *float64
		m := &r.Measurement
		if err := rows.Scan(&m.ID, &m.Source.AssetID, &m.Source.Revision, &m.Source.Generation, &sum, &m.AlgorithmVersion,
			&m.ExifOrientation, &m.OrientedWidth, &m.OrientedHeight, &m.AspectNum, &m.AspectDen, &m.AspectRatio, &orient,
			&alpha, &m.OpaqueFraction, &color, &mean, &median, &p05, &p95, &sd, &extra, &pv, &bc, &oc, &r.Classification.TechnicalTags); err != nil {
			return nil, mapErr(err)
		}
		copy(m.Source.StoredSHA256[:], sum)
		m.Orientation, m.AlphaMode, m.Color = coreattr.Orientation(orient), coreattr.AlphaMode(alpha), coreattr.ColorAssumption(color)
		if mean != nil {
			m.Brightness = &coreattr.Brightness{Mean: *mean, Median: *median, P05: *p05, P95: *p95, StdDev: *sd}
		}
		m.Extra = json.RawMessage(extra)
		r.Classification.MeasurementID, r.Classification.PolicyVersion = m.ID, pv
		r.Classification.Brightness, r.Classification.Orientation = coreattr.BrightnessClass(bc), coreattr.Orientation(oc)
		out = append(out, r)
	}
	return out, mapErr(rows.Err())
}

// Artifacts returns the active artifacts of a revision.
func (s *AttributesStore) Artifacts(ctx context.Context, assetID string, revision int) ([]corecontent.Artifact, error) {
	rows, err := s.pool.Query(ctx, `SELECT a.id::text, a.preprocess_profile_id, a.region_key, a.transform::text, a.synthetic,
		a.media_type, a.sha256, a.size_bytes, a.storage_ref, a.source_sha256, x.generation
		FROM artifacts a JOIN assets x ON x.id = a.asset_id
		WHERE a.asset_id = $1 AND a.asset_revision = $2 AND a.lifecycle = 'active'
		ORDER BY a.preprocess_profile_id, a.region_key`, assetID, revision)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	var out []corecontent.Artifact
	for rows.Next() {
		var a corecontent.Artifact
		var tr string
		var sum, src []byte
		if err := rows.Scan(&a.ID, &a.PreprocessProfile, &a.RegionKey, &tr, &a.Synthetic, &a.MediaType, &sum, &a.Size,
			&a.StorageRef, &src, &a.Source.Generation); err != nil {
			return nil, mapErr(err)
		}
		if err := json.Unmarshal([]byte(tr), &a.Transform); err != nil {
			return nil, fmt.Errorf("postgres: artifact transform: %w", err)
		}
		a.Source.AssetID, a.Source.Revision = assetID, revision
		copy(a.SHA256[:], sum)
		copy(a.Source.StoredSHA256[:], src)
		out = append(out, a)
	}
	return out, mapErr(rows.Err())
}
