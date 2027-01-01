package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

// Store is the persistence the service needs (postgres.SemanticStore).
type Store interface {
	// StoredRevision returns the verified stored reference of a revision
	// visible to the viewer (revision 0: current).
	StoredRevision(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (content.RevisionRef, error)
	ActiveObservations(ctx context.Context, assetID string, revision int) ([]Obs, error)
	Observations(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]knowledge.ObservationView, error)
	PutHumanObservation(ctx context.Context, principal string, o evidence.Observation, links []evidence.Link) (string, error)
	CurrentSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.SnapshotView, error)
	// ResolveEntity finds the entity a reference names (following merges)
	// or creates a candidate node; several matches return ambiguous.
	ResolveEntity(ctx context.Context, ref knowledge.EntityRef, source evidence.SourceKind) (nodeID string, ambiguous []string, err error)
	ImageNode(ctx context.Context, assetID string) (string, error)
	ProposeReview(ctx context.Context, item knowledge.NewReviewItem) (string, bool, error)
	CommitSnapshot(ctx context.Context, lease *jobs.Lease, c knowledge.SnapshotCommit) (knowledge.RebuildResult, error)
	SnapshotRevisions(ctx context.Context, after knowledge.RevisionKey, limit int) ([]knowledge.RevisionKey, error)

	ReviewItem(ctx context.Context, id string) (knowledge.ReviewItem, error)
	ReviewItems(ctx context.Context, principal string, q knowledge.ReviewQuery) ([]knowledge.ReviewItem, error)
	DecideReview(ctx context.Context, principal, id string, decision knowledge.ReviewDecision) (knowledge.ReviewItem, *knowledge.EntityChange, error)
	MergeEntities(ctx context.Context, principal, from, into, reviewItemID, note string) (knowledge.EntityChange, error)
	SplitEntity(ctx context.Context, principal, nodeID string, req knowledge.SplitRequest) (knowledge.EntityChange, error)
}

// Service implements snapshots, observations and the review queue.
type Service struct {
	st     Store
	policy Policy
}

// New returns a Service applying policy.
func New(st Store, policy Policy) (*Service, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &Service{st: st, policy: policy}, nil
}

// Policy returns the active policy.
func (s *Service) Policy() Policy { return s.policy }

// Observations lists observations of a visible revision.
func (s *Service) Observations(ctx context.Context, v knowledge.Viewer, assetID string, revision, limit int) ([]knowledge.ObservationView, error) {
	if limit < 1 || limit > knowledge.MaxObservationsPage {
		limit = knowledge.MaxObservationsPage
	}
	return s.st.Observations(ctx, v, assetID, revision, limit)
}

var humanKinds = map[string]evidence.Kind{
	"tag": evidence.KindTag, "caption": evidence.KindCaption, "entity_candidate": evidence.KindEntityCandidate,
}

// AddHumanObservation records a human correction (admin only at the API)
// on the current stored revision and rebuilds its snapshot so the
// correction takes effect immediately.
func (s *Service) AddHumanObservation(ctx context.Context, v knowledge.Viewer, assetID string, revision int,
	h knowledge.HumanObservation) (string, knowledge.RebuildResult, error) {
	kind, ok := humanKinds[h.Kind]
	if !ok {
		return "", knowledge.RebuildResult{}, fmt.Errorf("%w: human observations are tag, caption or entity_candidate", jobs.ErrInvalidArgument)
	}
	if err := validateHumanValue(kind, h.Value); err != nil {
		return "", knowledge.RebuildResult{}, err
	}
	ref, err := s.st.StoredRevision(ctx, v, assetID, revision)
	if err != nil {
		return "", knowledge.RebuildResult{}, err
	}
	o := evidence.Observation{Subject: ref, Kind: kind, SourceKind: evidence.SourceHuman, SourceRef: "principal:" + v.Principal,
		Value: h.Value, ScoreKind: evidence.ScoreNone}
	if err := o.Validate(); err != nil {
		return "", knowledge.RebuildResult{}, err
	}
	id, err := s.st.PutHumanObservation(ctx, v.Principal, o, nil)
	if err != nil {
		return "", knowledge.RebuildResult{}, err
	}
	res, err := s.rebuild(ctx, v, ref, nil, nil)
	return id, res, err
}

func validateHumanValue(kind evidence.Kind, raw []byte) error {
	bad := fmt.Errorf("%w: human %s value is invalid", jobs.ErrInvalidArgument, kind)
	dec := func(dst any) error {
		if err := json.Unmarshal(raw, dst); err != nil {
			return bad
		}
		return nil
	}
	switch kind {
	case evidence.KindTag:
		var v tagValue
		if dec(&v) != nil || v.Tag == "" || len(v.Tag) > 256 || (v.Action != "assert" && v.Action != "reject") {
			return bad
		}
	case evidence.KindCaption:
		var v captionValue
		if dec(&v) != nil || v.Text == "" || len(v.Text) > 4096 {
			return bad
		}
	case evidence.KindEntityCandidate:
		var v entityValue
		if dec(&v) != nil || v.EntityRef.Validate() != nil || (v.Action != "assert" && v.Action != "reject") {
			return bad
		}
	}
	return nil
}

// CurrentSnapshot returns the latest snapshot of a visible revision.
func (s *Service) CurrentSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.SnapshotView, error) {
	return s.st.CurrentSnapshot(ctx, v, assetID, revision)
}

// RebuildSnapshot recomputes the snapshot of a visible revision from its
// stored observations under the current policy (no model call).
func (s *Service) RebuildSnapshot(ctx context.Context, v knowledge.Viewer, assetID string, revision int) (knowledge.RebuildResult, error) {
	ref, err := s.st.StoredRevision(ctx, v, assetID, revision)
	if err != nil {
		return knowledge.RebuildResult{}, err
	}
	return s.rebuild(ctx, v, ref, nil, nil)
}

// RebuildFenced is the worker path: the commit is fenced by the producing
// attempt's lease and the revision's generation.
func (s *Service) RebuildFenced(ctx context.Context, l jobs.Lease, ref content.RevisionRef) (knowledge.RebuildResult, error) {
	return s.rebuild(ctx, knowledge.Viewer{Admin: true, Principal: "system"}, ref, &l, nil)
}

func (s *Service) rebuild(ctx context.Context, v knowledge.Viewer, ref content.RevisionRef, lease *jobs.Lease, intent *knowledge.WritebackIntent) (knowledge.RebuildResult, error) {
	obs, err := s.st.ActiveObservations(ctx, ref.AssetID, ref.Revision)
	if err != nil {
		return knowledge.RebuildResult{}, err
	}
	f := Fuse(obs, s.policy)
	// Core-native analysis stays owner-local until Core-aware retrieval is
	// implemented. Avoid even creating globally discoverable entity nodes
	// or merge proposals before the snapshot commit.
	if source, ok := s.st.(interface {
		NativeAnalysisSource(context.Context, content.RevisionRef) (bool, error)
	}); ok {
		native, err := source.NativeAnalysisSource(ctx, ref)
		if err != nil {
			return knowledge.RebuildResult{}, err
		}
		if native {
			if lease == nil {
				return knowledge.RebuildResult{}, jobs.ErrInvalidArgument
			}
			entities := make([]Entity, 0, len(f.Mentions))
			for _, m := range f.Mentions {
				entities = append(entities, Entity{Ref: m.Ref, State: m.State, ObservationIDs: m.ObservationIDs})
			}
			raw, err := json.Marshal(BuildContent(f, entities))
			if err != nil {
				return knowledge.RebuildResult{}, err
			}
			if len(raw) > evidence.MaxSnapshotBytes {
				return knowledge.RebuildResult{}, jobs.ErrInvalidArgument
			}
			return s.st.CommitSnapshot(ctx, lease, knowledge.SnapshotCommit{Ref: ref, PolicyVersion: s.policy.Version, ObservationIDs: f.Adopted, Content: raw})
		}
	}
	imageNode, err := s.st.ImageNode(ctx, ref.AssetID)
	if err != nil {
		return knowledge.RebuildResult{}, err
	}
	var entities []Entity
	var edges []knowledge.DesiredEdge
	for _, m := range f.Mentions {
		e := Entity{Ref: m.Ref, State: m.State, ObservationIDs: m.ObservationIDs}
		if m.State != StateRejectedByHuman {
			src := evidence.SourceModel
			if m.State == StateBooruSource {
				src = evidence.SourceBooru
			} else if m.State == StateHumanConfirmed {
				src = evidence.SourceHuman
			}
			node, amb, err := s.st.ResolveEntity(ctx, m.Ref, src)
			if err != nil {
				return knowledge.RebuildResult{}, err
			}
			e.NodeID, e.Ambiguous = node, amb
			if node != "" {
				status := "candidate"
				if m.State == StateHumanConfirmed || m.State == StateBooruSource {
					status = "active"
				}
				edges = append(edges, knowledge.DesiredEdge{ToNode: node, Relation: RelationFor(m.Ref.EntityType), Status: status,
					ObservationIDs: m.ObservationIDs})
			}
		}
		entities = append(entities, e)
	}
	c := BuildContent(f, entities)
	raw, err := json.Marshal(c)
	if err != nil {
		return knowledge.RebuildResult{}, err
	}
	if len(raw) > evidence.MaxSnapshotBytes {
		return knowledge.RebuildResult{}, fmt.Errorf("%w: snapshot content exceeds %d bytes", jobs.ErrInvalidArgument, evidence.MaxSnapshotBytes)
	}
	res, err := s.st.CommitSnapshot(ctx, lease, knowledge.SnapshotCommit{Ref: ref, Writeback: intent, PolicyVersion: s.policy.Version,
		ObservationIDs: f.Adopted, Content: raw, ImageNodeID: imageNode, Edges: edges})
	if err != nil {
		return res, err
	}
	// Same-entity judgments only propose reviews; nothing merges here.
	for _, j := range f.Judgments {
		if j.Verdict != "likely_same" {
			continue
		}
		a, _, err := s.st.ResolveEntity(ctx, j.A, evidence.SourceModel)
		if err != nil {
			return res, err
		}
		b, _, err := s.st.ResolveEntity(ctx, j.B, evidence.SourceModel)
		if err != nil {
			return res, err
		}
		if a == "" || b == "" || a == b {
			continue
		}
		pair := []string{a, b}
		slices.Sort(pair)
		// The subject is the pair of references as judged (not the nodes
		// they resolve to now), so a rejected proposal stays suppressed
		// even after a later merge changes what the references resolve to.
		refs := []string{refKey(j.A), refKey(j.B)}
		slices.Sort(refs)
		payload, _ := json.Marshal(map[string]any{"dimension": j.Dimension, "observation_id": j.ObservationID,
			"a": j.A, "b": j.B, "verdict": j.Verdict})
		id, created, err := s.st.ProposeReview(ctx, knowledge.NewReviewItem{Kind: "entity_merge",
			SubjectKey: jobs.RequestHash("entity_merge.v1", refs[0], refs[1]), NodeA: pair[0], NodeB: pair[1],
			AssetID: ref.AssetID, Revision: ref.Revision, Payload: payload})
		if err != nil {
			return res, err
		}
		if created {
			res.ReviewItemsProposed = append(res.ReviewItemsProposed, id)
		}
	}
	return res, nil
}

// ReconcileResult summarizes a policy reconciliation.
type ReconcileResult struct {
	Examined    int
	Changed     []knowledge.RevisionKey
	Unchanged   int
	Failed      []knowledge.RevisionKey
	Invalidated []string
}

// Reconcile re-fuses every revision that has a snapshot under the current
// policy, in bounded batches, without any model call. Only revisions whose
// adopted result changes get a new snapshot; only their dependent outputs
// are invalidated.
func (s *Service) Reconcile(ctx context.Context, batch, maxRevisions int) (ReconcileResult, error) {
	var out ReconcileResult
	if batch < 1 || batch > 500 {
		batch = 100
	}
	var after knowledge.RevisionKey
	for out.Examined < maxRevisions {
		keys, err := s.st.SnapshotRevisions(ctx, after, min(batch, maxRevisions-out.Examined))
		if err != nil {
			return out, err
		}
		if len(keys) == 0 {
			break
		}
		for _, k := range keys {
			out.Examined++
			after = k
			res, err := s.RebuildSnapshot(ctx, knowledge.Viewer{Admin: true, Principal: "system"}, k.AssetID, k.Revision)
			switch {
			case errors.Is(err, jobs.ErrNotFound), errors.Is(err, jobs.ErrInputInvalidated):
				out.Failed = append(out.Failed, k)
			case err != nil:
				return out, err
			case res.Changed:
				out.Changed = append(out.Changed, k)
				out.Invalidated = append(out.Invalidated, res.InvalidatedEmbeddings...)
			default:
				out.Unchanged++
			}
		}
	}
	return out, nil
}

// ReviewItem returns an administrator's requested review item in any state.
func (s *Service) ReviewItem(ctx context.Context, v knowledge.Viewer, id string) (knowledge.ReviewItem, error) {
	if !v.Admin || !content.ValidUUID(id) {
		return knowledge.ReviewItem{}, fmt.Errorf("%w: review item", jobs.ErrNotFound)
	}
	return s.st.ReviewItem(ctx, id)
}

// ReviewItems fetches a bounded page and one extra item to detect a next page.
func (s *Service) ReviewItems(ctx context.Context, v knowledge.Viewer, q knowledge.ReviewQuery) ([]knowledge.ReviewItem, error) {
	if !v.Admin {
		return nil, jobs.ErrNotFound
	}
	if q.State != "open" && q.State != "approved" && q.State != "rejected" {
		return nil, fmt.Errorf("%w: state must be open, approved or rejected", jobs.ErrInvalidArgument)
	}
	if q.Kind != "" && q.Kind != "entity_merge" && q.Kind != "entity_link" {
		return nil, fmt.Errorf("%w: kind must be entity_merge or entity_link", jobs.ErrInvalidArgument)
	}
	if q.Limit < 1 || q.Limit > knowledge.MaxReviewPage {
		return nil, fmt.Errorf("%w: limit is out of range", jobs.ErrInvalidArgument)
	}
	return s.st.ReviewItems(ctx, v.Principal, q)
}

// DecideReview approves or rejects an open item. Approving an
// entity_merge merges node_b into node_a (a human decision, recorded in
// the entity history); rejecting keeps both entities and prevents the same
// proposal from being raised again.
func (s *Service) DecideReview(ctx context.Context, v knowledge.Viewer, id string, decision knowledge.ReviewDecision) (knowledge.ReviewItem, *knowledge.EntityChange, error) {
	if !v.Admin || !content.ValidUUID(id) {
		return knowledge.ReviewItem{}, nil, fmt.Errorf("%w: review item", jobs.ErrNotFound)
	}
	if len(decision.Note) > knowledge.MaxNoteLen {
		return knowledge.ReviewItem{}, nil, fmt.Errorf("%w: note too long", jobs.ErrInvalidArgument)
	}
	return s.st.DecideReview(ctx, v.Principal, id, decision)
}

// MergeEntities merges from into into (human action).
func (s *Service) MergeEntities(ctx context.Context, v knowledge.Viewer, from, into, note string) (knowledge.EntityChange, error) {
	if !content.ValidUUID(from) || !content.ValidUUID(into) || from == into {
		return knowledge.EntityChange{}, fmt.Errorf("%w: merge needs two distinct entity ids", jobs.ErrInvalidArgument)
	}
	if len(note) > knowledge.MaxNoteLen {
		return knowledge.EntityChange{}, fmt.Errorf("%w: note too long", jobs.ErrInvalidArgument)
	}
	return s.st.MergeEntities(ctx, v.Principal, from, into, "", note)
}

// SplitEntity moves aliases/edges of an entity to a new entity (human).
func (s *Service) SplitEntity(ctx context.Context, v knowledge.Viewer, nodeID string, req knowledge.SplitRequest) (knowledge.EntityChange, error) {
	if !content.ValidUUID(nodeID) {
		return knowledge.EntityChange{}, fmt.Errorf("%w: entity", jobs.ErrNotFound)
	}
	if len(req.Aliases)+len(req.EdgeIDs) == 0 || len(req.Aliases) > 100 || len(req.EdgeIDs) > 100 {
		return knowledge.EntityChange{}, fmt.Errorf("%w: a split moves 1..100 aliases and 0..100 edges", jobs.ErrInvalidArgument)
	}
	for _, e := range req.EdgeIDs {
		if !content.ValidUUID(e) {
			return knowledge.EntityChange{}, fmt.Errorf("%w: edge ids must be UUIDs", jobs.ErrInvalidArgument)
		}
	}
	if req.DisplayName == "" || len(req.DisplayName) > 256 || len(req.Note) > knowledge.MaxNoteLen {
		return knowledge.EntityChange{}, fmt.Errorf("%w: display name 1..256 bytes and note up to %d bytes", jobs.ErrInvalidArgument, knowledge.MaxNoteLen)
	}
	return s.st.SplitEntity(ctx, v.Principal, nodeID, req)
}

// RebuildSnapshotWithWriteback is only called by the explicit authenticated
// admin rebuild endpoint after admission. Background reconciliation calls the
// existing RebuildSnapshot method and never creates a writeback intent.
func (s *Service) RebuildSnapshotWithWriteback(ctx context.Context, v knowledge.Viewer, assetID string, revision int, intent *knowledge.WritebackIntent) (knowledge.RebuildResult, error) {
	if !v.Admin {
		return knowledge.RebuildResult{}, jobs.ErrInvalidArgument
	}
	ref, err := s.st.StoredRevision(ctx, v, assetID, revision)
	if err != nil {
		return knowledge.RebuildResult{}, err
	}
	return s.rebuild(ctx, v, ref, nil, intent)
}
