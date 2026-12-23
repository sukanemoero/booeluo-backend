package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

const (
	v2Path = "/v1/uploads?plan=" + jobs.P2SemanticV2PlanVersion
	v3Path = "/v1/uploads?plan=" + jobs.P2SemanticV3PlanVersion
)

var customBindings = jobs.SemanticBindings{Vision: "local-vision-v1", Embedding: "local-embed-768-v1",
	Detect: "local-detect-v1", Compare: "local-compare-v1"}

// jobBindings returns the bindings of a stored job's own plan document.
func jobBindings(t *testing.T, j jobs.Job) jobs.SemanticBindings {
	t.Helper()
	p, err := jobs.ParseDocument(j.Plan)
	if err != nil {
		t.Fatal(err)
	}
	return jobs.BindingsOf(p)
}

func (h *harness) storedJob(id string) jobs.Job {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	return h.store.jobs[id]
}

// Options.PlanAvailable refuses a plan with 400 plan_unavailable and the
// reason, before anything is read or staged; other plans are unaffected.
func TestPlanAvailableRefusal(t *testing.T) {
	asked := []string{}
	h, _, _ := metadataHarness(t, func(o *Options) {
		o.PlanAvailable = func(v string) (bool, string) {
			asked = append(asked, v)
			if jobs.IsSemanticPlan(v) && v != jobs.P2SemanticPlanVersion {
				return false, "AI is disabled on this server"
			}
			return true, ""
		}
	})
	img := pngBytes(t, 2, 2)
	for _, path := range []string{v2Path, v3Path} {
		rec := h.uploadTo(path, clientToken, "k", "image/png", img)
		if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" ||
			!strings.Contains(rec.Body.String(), "AI is disabled on this server") {
			t.Fatalf("%s = %d %s", path, rec.Code, rec.Body)
		}
	}
	if len(h.store.jobs) != 0 {
		t.Fatal("job created under an unavailable plan")
	}
	if rec := h.uploadTo(p2Path, clientToken, "k", "image/png", img); rec.Code != http.StatusAccepted {
		t.Fatalf("available plan = %d %s", rec.Code, rec.Body)
	}
	if len(asked) != 3 || asked[0] != jobs.P2SemanticV2PlanVersion || asked[2] != jobs.P1StorageMetadataPlanVersion {
		t.Fatalf("PlanAvailable asked %v", asked)
	}
	// An unknown plan stays unknown_plan and is never asked about.
	if rec := h.uploadTo("/v1/uploads?plan=p9-unknown", clientToken, "u", "image/png", img); errCode(t, rec) != "unknown_plan" || len(asked) != 3 {
		t.Fatalf("unknown plan = %d %s (asked %v)", rec.Code, rec.Body, asked)
	}
	// A refusal without a reason keeps the plain message.
	h.srv.opts.PlanAvailable = func(string) (bool, string) { return false, "" }
	rec := h.uploadTo(p2Path, clientToken, "k2", "image/png", img)
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" ||
		!strings.Contains(rec.Body.String(), errPlanUnavailable.message+`"`) {
		t.Fatalf("no reason = %d %s", rec.Code, rec.Body)
	}
}

// Configured bindings reach the steps and the plan document of a new job;
// without configuration the pinned profiles are bound, as before.
func TestUploadBindsConfiguredProfiles(t *testing.T) {
	h, _, _ := metadataHarness(t, nil)
	def := uploadJob(t, h, v3Path, clientToken, "default")
	if b := jobBindings(t, def); b != jobs.DefaultSemanticBindings() {
		t.Fatalf("default bindings = %+v", b)
	}
	wantDoc, _ := jobs.P2SemanticV3Plan().Document()
	if string(def.Plan) != string(wantDoc) {
		t.Fatalf("default plan document changed: %s", def.Plan)
	}

	h.srv.opts.SemanticBindings = customBindings
	j := uploadJob(t, h, v3Path, clientToken, "custom")
	if b := jobBindings(t, j); b != customBindings {
		t.Fatalf("custom bindings = %+v", b)
	}
	profiles := map[string]string{}
	for _, st := range h.store.steps[j.ID] {
		profiles[st.Name] = st.ProfileID
	}
	if profiles[jobs.P2VisionStep] != customBindings.Vision || profiles[jobs.P2EmbedImageStep] != customBindings.Embedding ||
		profiles[jobs.P2RegionDetectStep] != customBindings.Detect || profiles[jobs.P2AttributesStep] != "" {
		t.Fatalf("step profiles = %v", profiles)
	}
	if j.RequestHash == def.RequestHash || j.PlanVersion != jobs.P2SemanticV3PlanVersion {
		t.Fatalf("custom job identity: %s", j.PlanVersion)
	}
	// Plans without provider steps do not depend on the bindings.
	p1 := uploadJob(t, h, p2Path, clientToken, "p1")
	p1Doc, _ := jobs.P1StorageMetadataPlan().Document()
	if string(p1.Plan) != string(p1Doc) {
		t.Fatalf("p1 plan document = %s", p1.Plan)
	}

	// Partly configured: only the capabilities a plan binds are needed.
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{Vision: customBindings.Vision, Embedding: customBindings.Embedding}
	if got := jobBindings(t, uploadJob(t, h, v2Path, clientToken, "partial-v2")); got != h.srv.opts.SemanticBindings {
		t.Fatalf("partial v2 bindings = %+v", got)
	}
	rec := h.uploadTo(v3Path, clientToken, "partial-v3", "image/png", pngBytes(t, 2, 2))
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" ||
		!strings.Contains(rec.Body.String(), "no provider profile is configured for regions, compare") {
		t.Fatalf("partial v3 = %d %s", rec.Code, rec.Body)
	}

	opts := testOptions()
	opts.SemanticBindings.Vision = "Not A Profile"
	if err := opts.Validate(); err == nil || !strings.Contains(err.Error(), "semantic bindings") {
		t.Fatalf("invalid binding id accepted: %v", err)
	}
}

// A replay is compared with the job's own persisted plan: changing the
// configured bindings neither turns a replay into a conflict nor rebinds
// the accepted job, and a different request is still a conflict.
func TestUploadReplayStableAcrossBindingChange(t *testing.T) {
	h, _, _ := metadataHarness(t, nil)
	img, other := pngBytes(t, 2, 2), pngBytes(t, 3, 2)
	first := uploadJob(t, h, v3Path, clientToken, "k")

	h.srv.opts.SemanticBindings = customBindings
	rec := h.uploadTo(v3Path, clientToken, "k", "image/png", img)
	var resp uploadResponse
	if decode(t, rec, &resp); rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" || resp.ID != first.ID {
		t.Fatalf("replay after binding change = %d %s", rec.Code, rec.Body)
	}
	if len(h.store.jobs) != 1 || jobBindings(t, h.storedJob(first.ID)) != jobs.DefaultSemanticBindings() {
		t.Fatalf("accepted job was rebound or duplicated (%d jobs)", len(h.store.jobs))
	}
	// Other content, or another plan, under the same key: a conflict.
	if rec := h.uploadTo(v3Path, clientToken, "k", "image/png", other); rec.Code != http.StatusConflict {
		t.Fatalf("other content = %d %s", rec.Code, rec.Body)
	}
	if rec := h.uploadTo(v2Path, clientToken, "k", "image/png", img); rec.Code != http.StatusConflict {
		t.Fatalf("other plan = %d %s", rec.Code, rec.Body)
	}
	if rec := h.uploadTo(p2Path, clientToken, "k", "image/png", img); rec.Code != http.StatusConflict {
		t.Fatalf("unbound plan = %d %s", rec.Code, rec.Body)
	}
	// A new key is a new job with the new bindings; it replays after the
	// configuration went back to the defaults.
	second := uploadJob(t, h, v3Path, clientToken, "k2")
	if jobBindings(t, second) != customBindings {
		t.Fatalf("new job bindings = %+v", jobBindings(t, second))
	}
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{}
	rec = h.uploadTo(v3Path, clientToken, "k2", "image/png", img)
	if decode(t, rec, &resp); rec.Code != http.StatusOK || resp.ID != second.ID {
		t.Fatalf("replay of the custom job under defaults = %d %s", rec.Code, rec.Body)
	}
	if rec := h.uploadTo(v3Path, clientToken, "k2", "image/png", other); rec.Code != http.StatusConflict {
		t.Fatalf("other content under defaults = %d %s", rec.Code, rec.Body)
	}
	if len(h.store.jobs) != 2 {
		t.Fatalf("jobs = %d", len(h.store.jobs))
	}
}

// The same-key job committed while this request streamed, under other
// bindings: the store reports a conflict (it compares stored hashes), and
// the handler recognizes the replay under the job's own plan.
func TestUploadConcurrentReplayAcrossBindingChange(t *testing.T) {
	h, _, _ := metadataHarness(t, func(o *Options) { o.SemanticBindings = customBindings })
	img := pngBytes(t, 2, 2)
	orig := h.srv.st.Uploads
	var winner jobs.Job
	content := img
	h.srv.st.Uploads = uploadStoreFunc(func(ctx context.Context, c jobs.AssetContent, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		if winner.ID == "" {
			// The winner: the same key and plan, admitted with the default
			// bindings.
			plan := jobs.P2SemanticV3Plan()
			hash, _ := plan.UploadHash(c.SHA256, int64(len(content)), "png")
			var err error
			winner, _, err = h.store.CreateStaged(ctx, jobs.AssetContent{SourceType: jobs.SourceStagedUpload,
				StorageRef: "ff/" + strings.Repeat("f", 32) + ".png", Size: int64(len(content)), SHA256: c.SHA256},
				func(id string, rev int) (jobs.NewJob, error) {
					return plan.NewStagedJob(jobs.Submission{Principal: "client", Scope: ScopeUpload, IdempotencyKey: "k",
						AssetID: id, AssetRevision: rev}, hash)
				})
			if err != nil {
				return jobs.Job{}, false, err
			}
		}
		return orig.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, build)
	})
	rec := h.uploadTo(v3Path, clientToken, "k", "image/png", img)
	var resp uploadResponse
	if decode(t, rec, &resp); rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" || resp.ID != winner.ID {
		t.Fatalf("loser = %d %s", rec.Code, rec.Body)
	}
	if len(h.store.jobs) != 1 || jobBindings(t, h.storedJob(winner.ID)) != jobs.DefaultSemanticBindings() {
		t.Fatalf("jobs = %d", len(h.store.jobs))
	}
	// A real conflict (the winner holds other content) stays a conflict.
	winner, content = jobs.Job{}, pngBytes(t, 3, 2)
	h.srv.st.Uploads = uploadStoreFunc(func(ctx context.Context, c jobs.AssetContent, build func(string, int) (jobs.NewJob, error)) (jobs.Job, bool, error) {
		plan := jobs.P2SemanticV3Plan()
		hash, _ := plan.UploadHash([32]byte{9}, int64(len(content)), "png")
		if _, _, err := h.store.CreateStaged(ctx, jobs.AssetContent{SourceType: jobs.SourceStagedUpload,
			StorageRef: "ee/" + strings.Repeat("e", 32) + ".png", Size: int64(len(content)), SHA256: [32]byte{9}},
			func(id string, rev int) (jobs.NewJob, error) {
				return plan.NewStagedJob(jobs.Submission{Principal: "client", Scope: ScopeUpload, IdempotencyKey: "k9",
					AssetID: id, AssetRevision: rev}, hash)
			}); err != nil {
			return jobs.Job{}, false, err
		}
		return orig.CreateStagedWithin(ctx, c, jobs.StagingQuota{}, build)
	})
	if rec := h.uploadTo(v3Path, clientToken, "k9", "image/png", img); rec.Code != http.StatusConflict {
		t.Fatalf("real conflict = %d %s", rec.Code, rec.Body)
	}
}

// POST /v1/jobs replays are hashed under the job's own plan document.
func TestJobRequestHashUsesOwnPlanDocument(t *testing.T) {
	plan, err := jobs.PlanWithBindings(jobs.P2SemanticV3RefreshPlanVersion, customBindings)
	if err != nil {
		t.Fatal(err)
	}
	nj, err := plan.NewJob(jobs.Submission{Principal: "client", Scope: "s", IdempotencyKey: "k", AssetID: assetID, AssetRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	job := jobs.Job{PlanVersion: nj.PlanVersion, Plan: nj.Plan, RequestHash: nj.RequestHash}
	got, err := jobRequestHash(job, assetID, 1)
	if err != nil || got != nj.RequestHash {
		t.Fatalf("own plan hash differs: %v", err)
	}
	def, err := requestHash(jobs.P2SemanticV3RefreshPlanVersion, assetID, 1)
	if err != nil || def == got {
		t.Fatalf("default-bound hash equals the custom one: %v", err)
	}
	// Without a document the default plan of the version is used.
	if got, err := jobRequestHash(jobs.Job{PlanVersion: nj.PlanVersion}, assetID, 1); err != nil || got != def {
		t.Fatalf("fallback: %v", err)
	}
}

// The analysis refresh binds the configured region and comparison
// profiles and honours PlanAvailable.
func TestAnalysisRefreshBindings(t *testing.T) {
	an := &fakeAnalysis{}
	h := newTransferHarness(t, nil, an)
	key := map[string]string{"Idempotency-Key": "k-1"}
	path := "/v1/assets/" + assetID + "/analysis/refresh"
	want := jobs.DefaultSemanticBindings()
	want.Vision, want.Embedding = "", ""
	if rec := h.do("POST", path, clientToken, "", key); rec.Code != http.StatusAccepted || an.bindings != want {
		t.Fatalf("default: %d %s %+v", rec.Code, rec.Body, an.bindings)
	}
	// The refresh plan needs neither vision nor embedding.
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{Detect: customBindings.Detect, Compare: customBindings.Compare}
	if rec := h.do("POST", path, clientToken, "", key); rec.Code != http.StatusAccepted || an.bindings != h.srv.opts.SemanticBindings {
		t.Fatalf("custom: %d %s %+v", rec.Code, rec.Body, an.bindings)
	}
	calls := an.calls
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{Vision: customBindings.Vision, Embedding: customBindings.Embedding}
	rec := h.do("POST", path, clientToken, "", key)
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" ||
		!strings.Contains(rec.Body.String(), "regions, compare") || an.calls != calls {
		t.Fatalf("unbound: %d %s", rec.Code, rec.Body)
	}
	h.srv.opts.SemanticBindings = jobs.SemanticBindings{}
	h.srv.opts.PlanAvailable = func(v string) (bool, string) {
		return v != jobs.P2SemanticV3RefreshPlanVersion, fmt.Sprintf("%s needs the regions capability", v)
	}
	rec = h.do("POST", path, clientToken, "", key)
	if rec.Code != http.StatusBadRequest || errCode(t, rec) != "plan_unavailable" ||
		!strings.Contains(rec.Body.String(), "needs the regions capability") || an.calls != calls {
		t.Fatalf("unavailable: %d %s", rec.Code, rec.Body)
	}
}
