// Package comparison is the ACG multi-image comparison workflow (S4):
//
//	bounded candidate set -> bounded pairs (fan-out) -> per pair: owner
//	approval check -> actual-image comparison through the budget gate ->
//	policy -> evidence records
//
// The selection step takes an existing retrieval candidate set for the
// origin image (CandidateSource), plans at most MaxPairs origin-candidate
// pairs (never all pairs, never candidate-candidate) and fans out one
// child per pair. Each child sends both images only when both assets carry
// an external transfer approval, validates the constrained output, applies
// comparison.ApplyPolicy and commits the result, its evidence items and
// two comparison observations (character, work) on the origin revision.
// Observations reference anonymous "depicted" entities per image, so the
// semantic layer can at most propose a human review for likely_same; no
// entity is merged here, and nothing is transitive.
//
// Both steps are optional plan steps and nothing in the whole-image path
// depends on them.
package comparison

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
	"github.com/sukanemoero/booeluo-backend/internal/modules/providerstep"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Step names (the plan constants are lead-owned; see Steps).
const (
	SelectStep = "compare_select"
	PairStep   = "compare_pair"
)

// Error codes.
const (
	CodeTransferNotApproved  = comparison.ReasonTransferNotApproved
	CodeProfileUnsupported   = "profile_unsupported"
	CodeStoreUnavailable     = "store_unavailable"
	CodeCandidateUnavailable = "candidate_unavailable"
	CodePairMissing          = "pair_missing"
	CodeRegionPairs          = "region_pairs_unsupported"
)

// CandidateSource returns a bounded retrieval candidate set for the
// origin revision ("" and no candidates when none can be built).
type CandidateSource interface {
	Candidates(ctx context.Context, ref content.RevisionRef, principal string) (setID string, cands []comparison.Candidate, err error)
}

// ClassificationReader returns the latest vision classification (nil
// when none). Optional.
type ClassificationReader interface {
	LatestClassification(ctx context.Context, ref content.RevisionRef) (*provider.Classification, error)
}

// SelectOptions configures the selection step.
type SelectOptions struct {
	Mode            regions.SelectionMode
	MaxPairs        int
	Revisions       content.RevisionReader
	Candidates      CandidateSource
	Classifications ClassificationReader
	Store           comparison.Store
	Log             *slog.Logger
}

// SelectHandler is the comparison selection (fan-out) step handler.
type SelectHandler struct{ o SelectOptions }

// NewSelectHandler validates o.
func NewSelectHandler(o SelectOptions) (*SelectHandler, error) {
	if !o.Mode.Valid() {
		return nil, fmt.Errorf("comparison: selection mode %q is unknown", o.Mode)
	}
	if o.MaxPairs < 1 || o.MaxPairs > comparison.MaxPairs {
		return nil, fmt.Errorf("comparison: max pairs must be 1..%d", comparison.MaxPairs)
	}
	if o.Revisions == nil || o.Candidates == nil || o.Store == nil {
		return nil, errors.New("comparison: revisions, candidate source and store are required")
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &SelectHandler{o: o}, nil
}

// Step implements worker.Handler.
func (h *SelectHandler) Step() string { return SelectStep }

// Handle implements worker.Handler.
func (h *SelectHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	if t.Step.ProfileID != "" {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeProfileUnsupported, "the selection step takes no profile", nil)
	}
	ref, err := h.o.Revisions.StoredRevision(ctx, t.Job.AssetID, t.Job.AssetRevision)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if ref.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, ref.Generation, t.Job.AssetGeneration)
	}
	plan := comparison.RunPlan{Origin: ref, MaxPairs: h.o.MaxPairs}
	var cls *provider.Classification
	if h.o.Classifications != nil {
		if cls, err = h.o.Classifications.LatestClassification(ctx, ref); err != nil {
			return nil, worker.Transient(CodeStoreUnavailable, "read classification failed", err)
		}
	}
	if ok, reason := regions.SelectedComparison(h.o.Mode, cls); !ok {
		plan.Outcome, plan.Reason = jobs.BranchNotSelected, reason
		return h.commit(t, plan), nil
	}
	setID, cands, err := h.o.Candidates.Candidates(ctx, ref, t.Job.Principal)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, knowledge.ErrIncompatibleSpace) || errors.Is(err, jobs.ErrNotFound) {
			// No compatible origin vector (embedding failed or not
			// indexed): nothing to compare, recorded, not retried.
			plan.Outcome, plan.Reason = jobs.BranchNotSelected, "no_candidate_set"
			return h.commit(t, plan), nil
		}
		return nil, worker.Transient(CodeStoreUnavailable, "candidate retrieval failed", err)
	}
	if setID == "" {
		plan.Outcome, plan.Reason = jobs.BranchNotSelected, "no_candidate_set"
		return h.commit(t, plan), nil
	}
	plan.CandidateSetID = setID
	origin := comparison.ImageRef{AssetID: ref.AssetID, Revision: ref.Revision}
	pairs, skipped, err := comparison.PlanPairs(origin, cands, h.o.MaxPairs)
	if err != nil {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, "invalid_candidates", "candidate pairs could not be planned", err)
	}
	plan.Pairs, plan.Skipped = pairs, skipped
	if len(pairs) > 0 {
		plan.Outcome, plan.Reason = jobs.BranchExpanded, "pairs_planned"
	} else {
		plan.Outcome, plan.Reason = jobs.BranchEmpty, "no_comparable_candidates"
	}
	return h.commit(t, plan), nil
}

func (h *SelectHandler) commit(t worker.Task, p comparison.RunPlan) worker.Commit {
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		run, err := h.o.Store.CommitPairs(ctx, l, p)
		if err != nil {
			return err
		}
		log.Info("comparison pairs committed", "comparison_run_id", run.ID, "outcome", p.Outcome, "reason", p.Reason, "pairs", len(p.Pairs))
		return nil
	}
}

// ImageSearcher is the retrieval facade's image search
// (knowledgesvc.Facade).
type ImageSearcher interface {
	SearchImage(ctx context.Context, v knowledge.Viewer, req knowledge.ImageSearch) (knowledge.SearchResult, error)
}

// SearchSource builds the candidate set with an image-origin retrieval
// (whole-image scope, self excluded by retrieval, owner-scoped to the job's
// principal).
type SearchSource struct {
	Search  ImageSearcher
	SpaceID string
	TopK    int
}

// Candidates implements CandidateSource.
func (s SearchSource) Candidates(ctx context.Context, ref content.RevisionRef, principal string) (string, []comparison.Candidate, error) {
	res, err := s.Search.SearchImage(ctx, knowledge.Viewer{Principal: principal}, knowledge.ImageSearch{SpaceID: s.SpaceID,
		AssetID: ref.AssetID, Revision: ref.Revision, TopK: s.TopK})
	if err != nil {
		return "", nil, err
	}
	out := make([]comparison.Candidate, 0, len(res.Set.Candidates))
	for _, c := range res.Set.Candidates {
		out = append(out, comparison.Candidate{CandidateID: c.ID, Image: comparison.ImageRef{AssetID: c.AssetID, Revision: c.Revision}})
	}
	return res.Set.ID, out, nil
}

// StoredSetSource reuses an existing candidate set chosen by the caller
// (tests, operator tools).
type StoredSetSource struct {
	SetID string
	Store comparison.Store
}

// Candidates implements CandidateSource.
func (s StoredSetSource) Candidates(ctx context.Context, _ content.RevisionRef, _ string) (string, []comparison.Candidate, error) {
	c, err := s.Store.CandidateSetCandidates(ctx, s.SetID)
	return s.SetID, c, err
}

// Comparer is the comparison adapter plus its estimate
// (providers.Compare).
type Comparer interface {
	comparison.Comparer
	Estimate(aw, ah, bw, bh int) string
}

// ProfileReader reads provider profiles.
type ProfileReader interface {
	Get(ctx context.Context, id string) (jobs.Profile, error)
}

// PairOptions configures the pair step.
type PairOptions struct {
	Profile     jobs.Profile
	Profiles    ProfileReader
	Revisions   content.RevisionReader
	Derivatives providerstep.DerivativeSource
	Transfer    transfer.Checker
	Comparer    Comparer
	Guard       providerstep.Guard
	Store       comparison.Store
	Routing     any
	Upstream    string
	Price       string
	Bounds      string
	Log         *slog.Logger
}

// PairHandler is the comparison pair child step handler.
type PairHandler struct{ o PairOptions }

// NewPairHandler validates o.
func NewPairHandler(o PairOptions) (*PairHandler, error) {
	if err := o.Profile.Validate(); err != nil {
		return nil, err
	}
	if o.Profile.Capability != jobs.CapabilityComparison {
		return nil, errors.New("comparison: profile capability must be comparison")
	}
	if o.Profiles == nil || o.Revisions == nil || o.Derivatives == nil || o.Transfer == nil || o.Comparer == nil || o.Store == nil {
		return nil, errors.New("comparison: profiles, revisions, derivatives, transfer checker, comparer and store are required")
	}
	if err := o.Guard.Validate(); err != nil {
		return nil, err
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &PairHandler{o: o}, nil
}

// Step implements worker.Handler.
func (h *PairHandler) Step() string { return PairStep }

// Handle implements worker.Handler.
func (h *PairHandler) Handle(ctx context.Context, t worker.Task) (worker.Commit, error) {
	p := h.o.Profile
	if t.Step.ProfileID != p.ID {
		return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeProfileUnsupported,
			fmt.Sprintf("step is bound to profile %q; this worker serves %q", t.Step.ProfileID, p.ID), nil)
	}
	if !t.Step.IsChild() || !content.ValidUUID(t.Step.BranchInputRef) {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, CodePairMissing, "step is not a comparison pair child step", nil)
	}
	if err := providerstep.VerifyProfile(ctx, h.o.Profiles.Get, p); err != nil {
		return nil, err
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	pair, err := h.o.Store.Pair(ctx, t.Step.BranchInputRef)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			return nil, providerstep.Classified(jobs.ClassDataIntegrity, CodePairMissing, "the pair of this step does not exist", err)
		}
		return nil, worker.Transient(CodeStoreUnavailable, "read pair failed", err)
	}
	if pair.A.AssetID != t.Job.AssetID || pair.A.Revision != t.Job.AssetRevision {
		return nil, providerstep.Classified(jobs.ClassDataIntegrity, CodePairMissing, "the pair does not start at the job's image", nil)
	}
	if pair.A.RegionID != "" || pair.B.RegionID != "" {
		return nil, providerstep.Classified(jobs.ClassUnsupportedCapability, CodeRegionPairs, "region-level pairs are not supported by this worker", nil)
	}
	// Checked before anything is read or sent: both owners approved.
	jobs.ReportPhase(ctx, jobs.PhaseTransferApproval)
	if err := transfer.Require(ctx, h.o.Transfer, pair.A.AssetID, pair.B.AssetID); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, transfer.ErrNotApproved) {
			return nil, providerstep.Classified(jobs.ClassBlockedAuthPaymentConfig, CodeTransferNotApproved,
				"an image of the pair is not approved for external transfer; nothing was sent", err)
		}
		return nil, worker.Transient(CodeStoreUnavailable, "transfer approval check failed", err)
	}
	jobs.ReportPhase(ctx, jobs.PhaseInputPreparation)
	a, err := h.o.Revisions.StoredRevision(ctx, pair.A.AssetID, pair.A.Revision)
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	if a.Generation != t.Job.AssetGeneration {
		return nil, fmt.Errorf("%w: asset generation %d, job bound to %d", jobs.ErrInputInvalidated, a.Generation, t.Job.AssetGeneration)
	}
	b, err := h.o.Revisions.StoredRevision(ctx, pair.B.AssetID, pair.B.Revision)
	if err != nil {
		// The candidate's state never invalidates the origin's job.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, jobs.ErrNotFound) || errors.Is(err, jobs.ErrInputInvalidated) {
			return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeCandidateUnavailable, "the candidate image is no longer stored", err)
		}
		return nil, worker.Transient(CodeStoreUnavailable, "read candidate revision failed", err)
	}
	da, err := h.derivative(ctx, a)
	if err != nil {
		return nil, err
	}
	db, err := h.derivative(ctx, b)
	if err != nil {
		if errors.Is(err, jobs.ErrInputInvalidated) {
			return nil, providerstep.Classified(jobs.ClassInvalidInput, CodeCandidateUnavailable, "the candidate image is no longer stored", err)
		}
		return nil, err
	}
	ia, err := da.Image()
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	ib, err := db.Image()
	if err != nil {
		return nil, providerstep.DerivativeFailure(ctx, err)
	}
	var res comparison.Result
	settle, err := h.o.Guard.Run(ctx, providerstep.CallSpec{
		Capability: jobs.CapabilityComparison, RequestClass: "comparison.two_images_json", Profile: p, Routing: h.o.Routing,
		Upstream: h.o.Upstream, EstimatedUSD: h.o.Comparer.Estimate(ia.Width, ia.Height, ib.Width, ib.Height),
		InputDigest:  providerstep.InputDigest(pair.ID, da.Artifact.ID, db.Artifact.ID),
		InputSummary: map[string]any{"images": 2, "bytes": len(ia.Data) + len(ib.Data)},
		Purpose:      "acg comparison step", Price: h.o.Price, Bounds: h.o.Bounds, Task: t, Transfer: h.o.Transfer, AssetIDs: []string{pair.A.AssetID, pair.B.AssetID},
	}, func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
		r, err := h.o.Comparer.Compare(ctx, comparison.Request{A: ia, B: ib})
		if err != nil {
			return r.Info, nil, err
		}
		res = r
		sum, _ := json.Marshal(map[string]any{"character": r.Character.Verdict, "work": r.Work.Verdict, "evidence": len(r.Evidence),
			"evidence_dropped": r.Dropped, "real_person": r.RealPersonDetected})
		return r.Info, sum, nil
	})
	if err != nil {
		return nil, providerstep.Failure(ctx, err)
	}
	if err := comparison.ValidateResult(res); err != nil {
		return nil, providerstep.Classified(jobs.ClassInvalidInput, "invalid_provider_output", "comparison output is invalid", err)
	}
	res = comparison.ApplyPolicy(res)
	requestRef := settle.RecordID
	if requestRef == "" {
		requestRef = settle.ReservationID
	}
	rc := comparison.ResultCommit{PairID: pair.ID, A: a, B: b, AArtifactID: da.Artifact.ID, BArtifactID: db.Artifact.ID,
		ProfileID: p.ID, RequestRef: requestRef, Result: res}
	if !res.RealPersonDetected {
		ch, wk, err := Observations(a, b, pair.ID, p.ID, requestRef, res)
		if err != nil {
			return nil, providerstep.Classified(jobs.ClassInvalidInput, "invalid_provider_output", "comparison could not be bound as observations", err)
		}
		rc.CharacterObs, rc.WorkObs = &ch, &wk
		rc.ObservationLinks = []evidence.Link{
			{Relation: evidence.Supporting, RefKind: evidence.RefArtifact, RefID: da.Artifact.ID, Note: "compared image a"},
			{Relation: evidence.Supporting, RefKind: evidence.RefArtifact, RefID: db.Artifact.ID, Note: "compared image b"},
			{Relation: evidence.Supporting, RefKind: evidence.RefAssetRevision, RefID: fmt.Sprintf("%s:%d", b.AssetID, b.Revision), Note: "compared revision b"},
		}
	}
	log := t.Logger
	if log == nil {
		log = h.o.Log
	}
	return func(ctx context.Context, l jobs.Lease) error {
		if err := h.o.Store.CompletePair(ctx, l, rc); err != nil {
			return err
		}
		log.Info("comparison committed", "pair_id", pair.ID, "character", res.Character.Verdict, "work", res.Work.Verdict,
			"real_person", res.RealPersonDetected, "provider_request", requestRef)
		return nil
	}, nil
}

func (h *PairHandler) derivative(ctx context.Context, ref content.RevisionRef) (providerstep.Derivative, error) {
	d, err := h.o.Derivatives.WholeImage(ctx, ref)
	if err != nil {
		return d, providerstep.DerivativeFailure(ctx, err)
	}
	if d.Artifact.ID == "" || d.Artifact.Source.AssetID != ref.AssetID || d.Artifact.Source.Revision != ref.Revision ||
		d.Artifact.Source.StoredSHA256 != ref.StoredSHA256 {
		return d, providerstep.Classified(jobs.ClassDataIntegrity, "derivative_mismatch", "derivative is not derived from the bound revision", nil)
	}
	return d, nil
}

// DepictedNamespace is the namespace of the anonymous per-image entity
// references comparison observations use.
const DepictedNamespace = "booeluo.depicted"

// Depicted is the anonymous entity "the <type> depicted in this image".
func Depicted(entityType string, ref content.RevisionRef) knowledge.EntityRef {
	return knowledge.EntityRef{EntityType: entityType, Namespace: DepictedNamespace,
		AnonymousKey: fmt.Sprintf("%s:%d", ref.AssetID, ref.Revision)}
}

// Observations binds a policy-applied comparison to two observations on
// the origin revision a (character and work). The image identities come
// from the application; the model only contributes vocabulary values.
func Observations(a, b content.RevisionRef, pairID, profileID, requestRef string, r comparison.Result) (evidence.Observation, evidence.Observation, error) {
	mk := func(j comparison.Judgment, entityType string) (evidence.Observation, error) {
		var ev []comparison.Evidence
		for _, e := range r.Evidence {
			if e.Dimension == j.Dimension {
				ev = append(ev, e)
			}
		}
		v, err := json.Marshal(map[string]any{"dimension": string(j.Dimension), "verdict": string(j.Verdict),
			"model_verdict": string(j.ModelVerdict), "adjustment": j.Adjustment, "a": Depicted(entityType, a), "b": Depicted(entityType, b),
			"pair_id": pairID, "contract": comparison.ContractVersion, "policy": comparison.PolicyVersion, "evidence": ev,
			"evidence_normalization": comparison.EvidenceNormalizationVersion, "evidence_dropped": r.Dropped, "untrusted_notes": true})
		if err != nil {
			return evidence.Observation{}, err
		}
		o := evidence.Observation{Subject: a, Kind: evidence.KindComparison, SourceKind: evidence.SourceModel, SourceRef: profileID,
			RequestRef: requestRef, Value: v, ScoreKind: evidence.ScoreNone}
		if j.Confidence != nil {
			c := *j.Confidence
			o.ScoreKind, o.RawScore = evidence.ScoreModelConfidence, &c
		}
		return o, o.Validate()
	}
	ch, err := mk(r.Character, "character")
	if err != nil {
		return ch, ch, err
	}
	wk, err := mk(r.Work, "work")
	return ch, wk, err
}

// Steps returns the proposed plan steps of the comparison branch for a
// lead-owned plan version: compare_select (optional, fan-out comparison,
// required dependency after, typically the index step) and compare_pair
// children bound to the comparison profile.
func Steps(after, vision, compareProfile string, maxPairs int) []jobs.StepSpec {
	s := jobs.StepSpec{Name: SelectStep, DependsOn: []string{after}, MaxAttempts: 4, Optional: true,
		FanOut: &jobs.FanOutSpec{Kind: jobs.BranchComparison, MaxChildren: maxPairs, ChildrenOptional: true,
			Child: jobs.ChildTemplate{Name: PairStep, ProfileID: compareProfile, MaxAttempts: 3}}}
	if vision != "" {
		s.OptionalDependsOn = []string{vision}
	}
	return []jobs.StepSpec{s}
}
