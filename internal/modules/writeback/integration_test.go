package writeback_test

// PostgreSQL integration tests of the writeback service with a simulated
// Booru (fakeBooru: Moebooru merge semantics, optional guard, faults).
// Skipped unless BOOELUO_TEST_POSTGRES_DSN is set.

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/pgstore"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/wbtest"
)

const inst = "wbtest"

const snapContent = `{"tags":[
 {"namespace":"general","tag":"blue_sky","state":"accepted_by_policy","evidence":[{"observation_id":"o1"}]},
 {"namespace":"general","tag":"Cloud","state":"human_confirmed","evidence":[]},
 {"namespace":"general","tag":"rating:e","state":"accepted_by_policy","evidence":[]},
 {"namespace":"general","tag":"-manual_a","state":"accepted_by_policy","evidence":[]},
 {"namespace":"general","tag":"maybe_tag","state":"candidate","evidence":[]},
 {"namespace":"general","tag":"from_booru","state":"booru_source","evidence":[]},
 {"namespace":"artist","tag":"someone","state":"human_confirmed","evidence":[]},
 {"namespace":"character","tag":"hero_x","state":"accepted_by_policy","evidence":[]}
],"tag_candidates":[],"suppressed_tags":[],"entities":[],"entity_judgments":[],"classifications":[]}`

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	store *pgstore.Store
	booru *fakeBooru
	asset wbtest.Asset
}

func newEnv(t *testing.T) *env {
	t.Parallel()
	pool := wbtest.Pool(t)
	e := &env{t: t, pool: pool, store: pgstore.New(pool), booru: newFakeBooru(inst)}
	ctx := wbtest.Ctx(t)
	e.asset = wbtest.SeedAsset(t, ctx, pool, inst, 7, nil)
	e.booru.add(7, "manual_a", "manual_b")
	wbtest.SeedSnapshot(t, ctx, pool, e.asset, snapContent)
	wbtest.SeedClassification(t, ctx, pool, e.asset, []string{"dark_image"})
	return e
}

func (e *env) svc(opts writeback.Options) *writeback.Service {
	e.t.Helper()
	s, err := writeback.New(e.store, e.booru, opts)
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

func tagsOf(ps []writeback.Proposal) []string {
	var out []string
	for _, p := range ps {
		out = append(out, string(p.Op)+":"+p.Tag)
	}
	slices.Sort(out)
	return out
}

func (e *env) approveAll(s *writeback.Service) {
	e.t.Helper()
	ctx := wbtest.Ctx(e.t)
	ps, err := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateProposed}})
	if err != nil {
		e.t.Fatal(err)
	}
	for _, p := range ps {
		if _, err := s.Decide(ctx, p.ID, true, "admin", ""); err != nil {
			e.t.Fatal(err)
		}
	}
}

func TestModesPlanningSanitizingAndExport(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)

	if _, err := e.svc(writeback.Options{}).PlanAsset(ctx, e.asset.ID); !errors.Is(err, writeback.ErrDisabled) {
		t.Fatalf("default mode must be off: %v", err)
	}
	dry, err := e.svc(writeback.Options{Mode: writeback.ModeDryRun}).PlanAsset(ctx, e.asset.ID)
	if err != nil {
		t.Fatal(err)
	}
	var planned []string
	for _, p := range dry.Planned {
		planned = append(planned, string(p.Domain)+":"+p.Tag)
	}
	slices.Sort(planned)
	// Metatags/operators refused, candidate/booru_source/artist skipped,
	// identity disabled by default, upper case lowered.
	if want := []string{"semantic:blue_sky", "semantic:cloud", "technical:dark_image"}; !slices.Equal(planned, want) {
		t.Fatalf("planned %v, want %v (skipped %+v)", planned, want, dry.Skipped)
	}
	reasons := map[string]string{}
	for _, s := range dry.Skipped {
		reasons[s.Tag] = s.Reason
	}
	if reasons["rating:e"] != writeback.SkipUnsafe || reasons["-manual_a"] != writeback.SkipUnsafe ||
		reasons["someone"] != writeback.SkipDeniedNamespace || reasons["hero_x"] != writeback.SkipDomainDisabled {
		t.Fatalf("skip reasons %v", reasons)
	}
	if dry.Persisted || len(dry.Proposals) != 0 {
		t.Fatal("dry_run persisted proposals")
	}
	st, _ := e.store.Stats(ctx)
	if len(st.ByState) != 0 {
		t.Fatalf("dry_run left rows: %v", st.ByState)
	}

	exp := e.svc(writeback.Options{Mode: writeback.ModeExport})
	out, err := exp.PlanAsset(ctx, e.asset.ID)
	if err != nil || len(out.Proposals) != 3 {
		t.Fatalf("export plan: %v %d", err, len(out.Proposals))
	}
	for _, p := range out.Proposals {
		if p.State != writeback.StateProposed || !slices.Equal(p.ExpectedTags, []string{"manual_a", "manual_b"}) || !p.HasChange {
			t.Fatalf("proposal %+v", p)
		}
	}
	// Re-planning does not duplicate open intents.
	again, err := exp.PlanAsset(ctx, e.asset.ID)
	if err != nil || len(again.Proposals) != 0 {
		t.Fatalf("replan: %v %d", err, len(again.Proposals))
	}
	if _, err := exp.Decide(ctx, out.Proposals[0].ID, true, "admin", ""); !errors.Is(err, writeback.ErrDisabled) {
		t.Fatalf("approve in export mode: %v", err)
	}
	var js bytes.Buffer
	if n, err := exp.Export(ctx, &js, writeback.FormatJSON, writeback.ProposalFilter{}); err != nil || n != 3 {
		t.Fatalf("export json: %v %d", err, n)
	}
	var doc struct {
		Proposals []writeback.ExportRow `json:"proposals"`
	}
	if err := json.Unmarshal(js.Bytes(), &doc); err != nil || len(doc.Proposals) != 3 || doc.Proposals[0].PostID != 7 {
		t.Fatalf("json doc %v %+v", err, doc)
	}
	var cs bytes.Buffer
	if _, err := exp.Export(ctx, &cs, writeback.FormatCSV, writeback.ProposalFilter{}); err != nil {
		t.Fatal(err)
	}
	recs, err := csv.NewReader(&cs).ReadAll()
	if err != nil || len(recs) != 4 || recs[0][7] != "tag" {
		t.Fatalf("csv %v %v", err, recs)
	}
	// Owner rejection in export mode suppresses the tag for this post.
	var cloud string
	for _, p := range out.Proposals {
		if p.Tag == "cloud" {
			cloud = p.ID
		}
	}
	if p, err := exp.Decide(ctx, cloud, false, "owner", "not a cloud"); err != nil || p.State != writeback.StateRejected {
		t.Fatalf("reject: %v %+v", err, p)
	}
	l, _ := e.store.Ledger(ctx, writeback.PostKey{Instance: inst, PostID: 7})
	if l.Suppressed["cloud"] != writeback.SuppressOwnerRejected {
		t.Fatalf("suppressions %v", l.Suppressed)
	}
	dry2, _ := e.svc(writeback.Options{Mode: writeback.ModeDryRun}).PlanAsset(ctx, e.asset.ID)
	for _, s := range dry2.Skipped {
		if s.Tag == "cloud" && s.Reason != writeback.SkipSuppressed {
			t.Fatalf("cloud skip %+v", s)
		}
	}
	// Export never wrote to the Booru.
	if e.booru.writeCount() != 0 {
		t.Fatal("export mode wrote to the booru")
	}
}

func TestReviewRequiresVerifiedCapabilityUnlessExplicitlyAllowed(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	rev := e.svc(writeback.Options{Mode: writeback.ModeReview})
	if _, err := rev.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(rev)
	rep, err := rev.Run(ctx, 0)
	if err != nil || rep.Attempts != 0 || e.booru.writeCount() != 0 {
		t.Fatalf("stock booru without allowance must not be written: %v %+v", err, rep)
	}
	c, err := e.store.Capability(ctx, inst)
	if err != nil || c.Verified || c.Detail != "no conditional-update capability advertised" {
		t.Fatalf("capability %+v %v", c, err)
	}

	// Explicit allowance (non-production): additive send, manual tags kept.
	un := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true})
	rep, err = un.Run(ctx, 0)
	if err != nil || rep.Attempts != 1 || rep.Outcomes[writeback.OutcomeApplied] != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	if got := e.booru.tags(7); !slices.Equal(got, []string{"blue_sky", "cloud", "dark_image", "manual_a", "manual_b"}) {
		t.Fatalf("tags %v", got)
	}
	w := e.booru.writes[0]
	if w.Old != nil || w.Expected != nil || len(w.Tags) != 3 {
		t.Fatalf("write %+v (must be additive, no precondition)", w)
	}
	l, _ := e.store.Ledger(ctx, writeback.PostKey{Instance: inst, PostID: 7})
	if len(l.Origins) != 3 || l.Origins["blue_sky"].State != writeback.OriginPresent {
		t.Fatalf("origins %+v", l.Origins)
	}
	applied, _ := un.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateApplied}})
	if len(applied) != 3 || applied[0].AppliedAt == nil || applied[0].Attempt != 1 {
		t.Fatalf("applied %+v", applied)
	}
	if _, err := writeback.New(e.store, e.booru, writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true, Production: true}); err == nil {
		t.Fatal("production must refuse unguarded sends")
	}
	if _, err := writeback.New(e.store, e.booru, writeback.Options{Mode: writeback.ModeGuardedAuto, Production: true}); err == nil {
		t.Fatal("production must refuse guarded_auto")
	}
	prod := e.svc(writeback.Options{Mode: writeback.ModeReview, Production: true})
	if _, err := prod.Run(ctx, 0); !errors.Is(err, writeback.ErrDisabled) {
		t.Fatalf("production run: %v", err)
	}
}

func TestUnguardedLostUpdateOpensIncidentAndFreezesPost(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	// The unlocked server merge erases the manual tag of a concurrent
	// writer while applying our additive update (HTTP 200).
	e.booru.loseOnWrite = []string{"manual_b"}
	rep, err := s.Run(ctx, 0)
	if err != nil || rep.Incidents != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	inc, _ := s.Incidents(ctx, true, 10)
	if len(inc) != 1 || inc[0].Kind != writeback.IncidentUnexpectedRemoval || !slices.Equal(inc[0].Tags, []string{"manual_b"}) {
		t.Fatalf("incidents %+v", inc)
	}
	// Never auto-restored.
	if slices.Contains(e.booru.tags(7), "manual_b") {
		t.Fatal("lost tag restored automatically")
	}
	// Frozen: a new approved proposal is not sent.
	e.booru.setTags(7, e.booru.tags(7)...)
	wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, strings.Replace(snapContent, `"blue_sky"`, `"new_tag"`, 1))
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	n := e.booru.writeCount()
	if rep, err := s.Run(ctx, 0); err != nil || rep.Attempts != 0 || e.booru.writeCount() != n {
		t.Fatalf("frozen post written: %v %+v", err, rep)
	}
	if _, err := s.ResolveIncident(ctx, inc[0].ID, "admin", "restored manual_b by hand"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResolveIncident(ctx, inc[0].ID, "admin", ""); !errors.Is(err, writeback.ErrConflict) {
		t.Fatalf("double resolve: %v", err)
	}
	if rep, err := s.Run(ctx, 0); err != nil || rep.Outcomes[writeback.OutcomeApplied] != 1 {
		t.Fatalf("after resolve: %v %+v", err, rep)
	}
}

func TestGuardedAutoUsesVerifiedPrecondition(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	pol := writeback.DefaultPolicy()
	pol.Semantic.Auto = true
	opts := writeback.Options{Mode: writeback.ModeGuardedAuto, Policy: pol}

	// Stock Booru: guarded_auto refuses to send.
	s := e.svc(opts)
	out, err := s.PlanAsset(ctx, e.asset.ID)
	if err != nil {
		t.Fatal(err)
	}
	auto := 0
	for _, p := range out.Proposals {
		if p.State == writeback.StateApproved {
			auto++
			if p.Domain != writeback.DomainSemantic || p.DecidedBy != "policy:guarded_auto" {
				t.Fatalf("auto-approved %+v", p)
			}
		}
	}
	if auto != 2 {
		t.Fatalf("auto-approved %d", auto)
	}
	if rep, err := s.Run(ctx, 0); err != nil || rep.Attempts != 0 || e.booru.writeCount() != 0 {
		t.Fatalf("unverified guarded_auto sent: %v %+v", err, rep)
	}
	// A guard that advertises but does not enforce is not verified either.
	e.booru.guard, e.booru.honorPrecondition = 1, false
	if _, err := s.VerifyCapability(ctx, 7); !errors.Is(err, writeback.ErrCapabilityUnverified) {
		t.Fatalf("broken guard verified: %v", err)
	}
	e.booru.honorPrecondition = true
	if c, err := s.VerifyCapability(ctx, 7); err != nil || !c.Verified || c.GuardVersion != 1 {
		t.Fatalf("verify %v %+v", err, c)
	}
	// A native edit commits between our read and our write: the
	// precondition refuses, nothing is applied, the proposals go stale.
	e.booru.beforeWrite = func(p *fakePost) { p.tags = norm(append(p.tags, "manual_c")) }
	rep, err := s.Run(ctx, 0)
	if err != nil || rep.Outcomes[writeback.OutcomePreconditionFailed] != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	if got := e.booru.tags(7); !slices.Equal(got, []string{"manual_a", "manual_b", "manual_c"}) {
		t.Fatalf("tags after refused write %v", got)
	}
	stale, _ := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateStale}})
	if len(stale) != 2 {
		t.Fatalf("stale %d", len(stale))
	}
	// Re-plan on the new expectation and send with the precondition.
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	rep, err = s.Run(ctx, 0)
	if err != nil || rep.Outcomes[writeback.OutcomeApplied] != 1 || rep.Incidents != 0 {
		t.Fatalf("run2 %v %+v", err, rep)
	}
	last := e.booru.writes[len(e.booru.writes)-1]
	if !slices.Equal(last.Expected, []string{"manual_a", "manual_b", "manual_c"}) {
		t.Fatalf("precondition sent %v", last.Expected)
	}
	// The technical proposal (not auto) still waits for review.
	waiting, _ := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateProposed}})
	if len(waiting) != 1 || waiting[0].Domain != writeback.DomainTechnical {
		t.Fatalf("waiting %+v", waiting)
	}
}

func TestStaleExpectationIsNeverSent(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	e.booru.setTags(7, "manual_a") // the owner removed manual_b after planning
	rep, err := s.Run(ctx, 0)
	if err != nil || rep.Stale != 3 || rep.Attempts != 0 || e.booru.writeCount() != 0 {
		t.Fatalf("stale run %v %+v", err, rep)
	}
}

func TestAmbiguousOutcomesAreReconciledNotResent(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true, MaxTagsPerSend: 1, MaxAttempts: 2})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	// First send applied but answered ambiguously: the run stops for the
	// post and nothing else is sent.
	e.booru.faults = []string{"ambiguous_applied"}
	rep, err := s.Run(ctx, 0)
	if err != nil || rep.Attempts != 1 || rep.Outcomes[writeback.OutcomeAmbiguous] != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	amb, _ := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateAmbiguous}})
	if len(amb) != 1 {
		t.Fatalf("ambiguous %d", len(amb))
	}
	// While an attempt is unsettled, nothing else is sent for the post and
	// the ambiguous proposal is never resent blindly.
	n := e.booru.writeCount()
	if rep, err := s.Run(ctx, 0); err != nil || rep.Attempts != 0 || e.booru.writeCount() != n {
		t.Fatalf("sent while unsettled: %v %+v", err, rep)
	}
	rrep, _, err := s.Reconcile(ctx, writeback.PostKey{}, 10)
	if err != nil || rrep.Settled != 1 {
		t.Fatalf("reconcile %v %+v", err, rrep)
	}
	got, _ := s.Proposal(ctx, amb[0].ID)
	if got.State != writeback.StateApplied {
		t.Fatalf("applied-but-ambiguous after reconcile: %s", got.State)
	}
	// Next send is answered ambiguously but was lost before the Booru.
	e.booru.faults = []string{"ambiguous_lost"}
	if rep, err := s.Run(ctx, 0); err != nil || rep.Outcomes[writeback.OutcomeAmbiguous] != 1 {
		t.Fatalf("run2 %v %+v", err, rep)
	}
	if rrep, _, err := s.Reconcile(ctx, writeback.PostKey{}, 10); err != nil || rrep.Settled != 1 {
		t.Fatalf("reconcile2 %v %+v", err, rrep)
	}
	// The lost one is back to approved (confirmed not applied), and is
	// sent again only by a gated run.
	again, _ := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateApproved}})
	reapproved := 0
	for _, p := range again {
		if p.ErrorCode == "reconciled_not_applied" {
			reapproved++
			if p.Attempt != 1 {
				t.Fatalf("re-approved attempt %d", p.Attempt)
			}
		}
	}
	if reapproved != 1 || len(again) != 2 {
		t.Fatalf("re-approved %+v", again)
	}
}

func TestGatesHeldFencedAndDeleted(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	e.booru.posts[7].held = true
	if rep, err := s.Run(ctx, 0); err != nil || rep.Blocked != 3 || e.booru.writeCount() != 0 {
		t.Fatalf("held: %v %+v", err, rep)
	}
	e.booru.posts[7].held = false
	// Generation fence.
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	if _, err := e.pool.Exec(ctx, `UPDATE assets SET generation = generation + 1 WHERE id = $1::uuid`, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	if rep, err := s.Run(ctx, 0); err != nil || rep.Blocked != 3 || e.booru.writeCount() != 0 {
		t.Fatalf("fenced: %v %+v", err, rep)
	}
	blocked, _ := s.Proposals(ctx, writeback.ProposalFilter{States: []writeback.State{writeback.StateBlocked}})
	codes := map[string]int{}
	for _, p := range blocked {
		codes[p.ErrorCode]++
	}
	if codes["post_held"] != 3 || codes["fenced"] != 3 {
		t.Fatalf("codes %v", codes)
	}
	// Integrity gate: a non-active watchdog status makes the subject
	// ineligible for planning.
	if _, err := e.pool.Exec(ctx, `INSERT INTO asset_integrity (asset_id, asset_revision, booru_instance_id, external_post_id, status)
		VALUES ($1::uuid, 1, $2, 7, 'missing')`, e.asset.ID, inst); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanAsset(ctx, e.asset.ID); !errors.Is(err, writeback.ErrNotEligible) {
		t.Fatalf("missing asset planned: %v", err)
	}
}

func TestUserRemovalSuppressesAndOwnTagRemoval(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	pol := writeback.DefaultPolicy()
	pol.Semantic.AllowRemove = true
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true, Policy: pol})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	if _, err := s.Run(ctx, 0); err != nil {
		t.Fatal(err)
	}
	// The owner removes dark_image in the Booru: reconciliation suppresses it.
	e.booru.setTags(7, "blue_sky", "cloud", "manual_a", "manual_b")
	rrep, _, err := s.Reconcile(ctx, writeback.PostKey{}, 10)
	if err != nil || rrep.ExternalRemovals != 1 {
		t.Fatalf("reconcile %v %+v", err, rrep)
	}
	l, _ := e.store.Ledger(ctx, writeback.PostKey{Instance: inst, PostID: 7})
	if l.Suppressed["dark_image"] != writeback.SuppressUserRemoved || l.Origins["dark_image"].State != writeback.OriginRemovedExternally {
		t.Fatalf("ledger %+v", l)
	}
	// A new snapshot no longer wants blue_sky: only booeluo's own tag may
	// be proposed for removal; manual tags never are; dark_image is not
	// proposed again.
	wbtest.SeedSnapshot(t, ctx, e.pool, e.asset, strings.Replace(snapContent, `"blue_sky"`, `"other_tag"`, 1))
	out, err := s.PlanAsset(ctx, e.asset.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(out.Proposals); !slices.Equal(got, []string{"add:other_tag", "remove:blue_sky"}) {
		t.Fatalf("plan %v", got)
	}
	e.approveAll(s)
	if _, err := s.Run(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if got := e.booru.tags(7); !slices.Equal(got, []string{"cloud", "manual_a", "manual_b", "other_tag"}) {
		t.Fatalf("tags %v", got)
	}
	var rm *fakeWrite
	for i := range e.booru.writes {
		if len(e.booru.writes[i].Old) > 0 {
			rm = &e.booru.writes[i]
		}
	}
	if rm == nil || !slices.Equal(rm.Old, []string{"blue_sky"}) || len(rm.Tags) != 0 {
		t.Fatalf("remove write %+v", rm)
	}
	l, _ = e.store.Ledger(ctx, writeback.PostKey{Instance: inst, PostID: 7})
	if l.Origins["blue_sky"].State != writeback.OriginRemovedByBooeluo {
		t.Fatalf("origin %+v", l.Origins["blue_sky"])
	}
}

func TestRejectedAndUnauthorizedSends(t *testing.T) {
	e := newEnv(t)
	ctx := wbtest.Ctx(t)
	s := e.svc(writeback.Options{Mode: writeback.ModeReview, AllowUnguardedReviewedSend: true, MaxTagsPerSend: 2})
	if _, err := s.PlanAsset(ctx, e.asset.ID); err != nil {
		t.Fatal(err)
	}
	e.approveAll(s)
	e.booru.faults = []string{"unauthorized"}
	rep, err := s.Run(ctx, 0)
	if err != nil || rep.Outcomes[writeback.OutcomeUnauthorized] != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	st, _ := s.Status(ctx)
	if st.Stats.ByState[writeback.StateBlocked] != 2 || st.Mode != writeback.ModeReview || !st.SendingAllowed || st.RequiresVerifiedCAS {
		t.Fatalf("status %+v", st)
	}
}
