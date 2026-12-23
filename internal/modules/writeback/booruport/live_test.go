package booruport_test

// Live tests against the PATCHED disposable Moebooru (r1-wb-moebooru, image
// fc5b4e28-b2-wb1 with deploy/moebooru/booeluo_writeback_guard.rb). Skipped
// unless BOOELUO_TEST_WB_MOEBOORU_URL, _USER and _API_KEY_FILE are set
// (deliberately not the shared BOOELUO_TEST_MOEBOORU_* variables). They
// upload synthetic 8x8 PNGs only. The concurrency test also needs
// BOOELUO_TEST_WB_MOEBOORU_ADMIN_PW_FILE (a second account simulating the
// native edit form); the service test also needs BOOELUO_TEST_POSTGRES_DSN.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/booruport"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/pgstore"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback/wbtest"
)

type live struct {
	t        *testing.T
	ctx      context.Context
	endpoint string
	client   *moebooru.Client
	port     booruport.Moebooru
	key      string
	prefix   string
}

func newLive(t *testing.T) *live {
	t.Helper()
	ep, user, kf := os.Getenv("BOOELUO_TEST_WB_MOEBOORU_URL"), os.Getenv("BOOELUO_TEST_WB_MOEBOORU_USER"), os.Getenv("BOOELUO_TEST_WB_MOEBOORU_API_KEY_FILE")
	if ep == "" || user == "" || kf == "" {
		t.Skip("set BOOELUO_TEST_WB_MOEBOORU_URL, _USER and _API_KEY_FILE (patched disposable Moebooru only)")
	}
	b, err := os.ReadFile(kf)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.TrimSpace(string(b))
	c, err := moebooru.New(config.BooruConfig{Enabled: true, Adapter: config.BooruAdapterMoebooru, InstanceID: "wb-live", Endpoint: ep,
		Auth: config.BooruAuthConfig{Username: user, APIKey: config.NewSecret(key)},
		HTTP: config.BooruHTTPConfig{ConnectTimeout: 5 * time.Second, RequestTimeout: 30 * time.Second, UploadTimeout: time.Minute,
			MaxUploadBytes: 1 << 20, MaxOriginalBytes: 1 << 20, MaxResponseBytes: 4 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	var r [4]byte
	_, _ = rand.Read(r[:])
	return &live{t: t, ctx: ctx, endpoint: strings.TrimRight(ep, "/"), client: c,
		port: booruport.Moebooru{W: moebooru.NewTagWriter(c)}, key: key, prefix: "wblive_" + hex.EncodeToString(r[:])}
}

func (l *live) upload(tags ...string) int64 {
	l.t.Helper()
	var seed [16]byte
	_, _ = rand.Read(seed[:])
	img := image.NewRGBA(image.Rect(0, 0, 8, 8))
	for i := 0; i < 64; i++ {
		img.Set(i%8, i/8, color.RGBA{seed[i%16], seed[(i+5)%16], uint8(i), 255})
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		l.t.Fatal(err)
	}
	res, err := l.client.Upload(l.ctx, booru.UploadRequest{Body: bytes.NewReader(buf.Bytes()), Size: int64(buf.Len()),
		Filename: "wb.png", Tags: append([]string{l.prefix}, tags...), Rating: booru.RatingSafe})
	if err != nil {
		l.t.Fatal(err)
	}
	return res.PostID
}

func (l *live) tags(id int64) []string {
	l.t.Helper()
	p, err := l.port.ReadPost(l.ctx, id)
	if err != nil {
		l.t.Fatal(err)
	}
	return p.Tags
}

func noKey(t *testing.T, err error, key string) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), key) {
		t.Fatal("error leaks the API key")
	}
}

func TestLiveTagWriterOnPatchedBooru(t *testing.T) {
	l := newLive(t)
	v, err := l.port.GuardCapability(l.ctx)
	if err != nil || v < 1 {
		t.Fatalf("guard version %d %v (is this the patched instance?)", v, err)
	}
	id := l.upload("manual_a", "manual_b")
	base := l.tags(id)
	if err := l.port.AddTags(l.ctx, id, []string{"ai_one"}, nil); err != nil {
		t.Fatal(err)
	}
	cur := l.tags(id)
	if want := append(slices.Clone(base), "ai_one"); !sameSet(cur, want) {
		t.Fatalf("additive: %v, want %v", cur, want)
	}
	// Precondition honoured: equal -> applied, stale -> 409, nothing changed.
	if err := l.port.AddTags(l.ctx, id, []string{"ai_two"}, cur); err != nil {
		t.Fatal(err)
	}
	err = l.port.AddTags(l.ctx, id, []string{"ai_three"}, cur)
	noKey(t, err, l.key)
	if !errors.Is(err, writeback.ErrPreconditionFailed) {
		t.Fatalf("stale precondition: %v", err)
	}
	cur = l.tags(id)
	if slices.Contains(cur, "ai_three") || !slices.Contains(cur, "ai_two") {
		t.Fatalf("after refused write %v", cur)
	}
	// Targeted removal of one own tag only.
	if err := l.port.RemoveTags(l.ctx, id, []string{"ai_one"}, cur); err != nil {
		t.Fatal(err)
	}
	if got := l.tags(id); slices.Contains(got, "ai_one") || !slices.Contains(got, "manual_a") || !slices.Contains(got, "ai_two") {
		t.Fatalf("after removal %v", got)
	}
	// Metatags never leave the client.
	before, _ := l.client.GetPosts(l.ctx, []int64{id})
	if err := l.port.AddTags(l.ctx, id, []string{"rating:e"}, nil); !errors.Is(err, writeback.ErrRejected) {
		t.Fatalf("metatag: %v", err)
	}
	after, _ := l.client.GetPosts(l.ctx, []int64{id})
	if before[0].Rating != after[0].Rating || before[0].Change != after[0].Change {
		t.Fatal("metatag reached the booru")
	}
	// Active capability verification changes nothing.
	snap := l.tags(id)
	if err := l.port.VerifyPrecondition(l.ctx, id); err != nil {
		t.Fatal(err)
	}
	if !sameSet(l.tags(id), snap) {
		t.Fatal("probe changed tags")
	}
	if _, err := l.port.ReadPost(l.ctx, 1<<40); !errors.Is(err, writeback.ErrPostNotFound) {
		t.Fatalf("missing post: %v", err)
	}
}

func sameSet(a, b []string) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(slices.Compact(x), slices.Compact(y))
}

// nativeEdit posts the native edit form's request as a second account:
// old_tags = the snapshot it saw, tags = snapshot + one manual tag.
func (l *live) nativeEdit(user, pw string, id int64, snapshot []string, add string) int {
	form := url.Values{"user[name]": {user}, "user[password]": {pw}, "id": {fmtInt(id)},
		"post[old_tags]": {strings.Join(snapshot, " ")}, "post[tags]": {strings.Join(append(slices.Clone(snapshot), add), " ")}}
	req, _ := http.NewRequestWithContext(l.ctx, http.MethodPost, l.endpoint+"/post/update.json", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func fmtInt(n int64) string { return strconv.FormatInt(n, 10) }

// TestLiveGuardedWritesNeverEraseNativeEdits races a native full-form edit
// against a guarded additive write (precondition = the same snapshot) with
// small staggers: the manual tag must always survive; the AI tag is either
// applied (nil) or refused (precondition failed), never silently lost.
func TestLiveGuardedWritesNeverEraseNativeEdits(t *testing.T) {
	l := newLive(t)
	pwf := os.Getenv("BOOELUO_TEST_WB_MOEBOORU_ADMIN_PW_FILE")
	if pwf == "" {
		t.Skip("set BOOELUO_TEST_WB_MOEBOORU_ADMIN_PW_FILE")
	}
	b, err := os.ReadFile(pwf)
	if err != nil {
		t.Fatal(err)
	}
	pw := strings.TrimSpace(string(b))
	admin := os.Getenv("BOOELUO_TEST_WB_MOEBOORU_ADMIN_USER")
	if admin == "" {
		admin = "booeluo_admin"
	}
	id := l.upload("base_a", "base_b")
	stats := map[string]int{}
	for r := 0; r < 24; r++ {
		snap := l.tags(id)
		manual, ai := "manual_r"+fmtInt(int64(r)), "ai_r"+fmtInt(int64(r))
		var wg sync.WaitGroup
		var nativeStatus int
		var aiErr error
		wg.Add(2)
		go func() { defer wg.Done(); nativeStatus = l.nativeEdit(admin, pw, id, snap, manual) }()
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(r%8) * 2 * time.Millisecond)
			aiErr = l.port.AddTags(l.ctx, id, []string{ai}, snap)
		}()
		wg.Wait()
		now := l.tags(id)
		if nativeStatus != http.StatusOK {
			t.Fatalf("round %d: native edit HTTP %d", r, nativeStatus)
		}
		if !slices.Contains(now, manual) {
			t.Fatalf("round %d: manual edit erased (ai err %v): %v", r, aiErr, now)
		}
		switch {
		case aiErr == nil && slices.Contains(now, ai):
			stats["ai_applied"]++
		case errors.Is(aiErr, writeback.ErrPreconditionFailed) && !slices.Contains(now, ai):
			stats["ai_refused_precondition"]++
		default:
			t.Fatalf("round %d: ai outcome err=%v present=%t", r, aiErr, slices.Contains(now, ai))
		}
	}
	t.Logf("24 races: %v (manual edits lost: 0)", stats)
}

// TestLiveServiceGuardedAuto runs the whole service (PostgreSQL ledger +
// patched Booru) in guarded_auto.
func TestLiveServiceGuardedAuto(t *testing.T) {
	l := newLive(t)
	pool := wbtest.Pool(t)
	id := l.upload("manual_a")
	a := wbtest.SeedAsset(t, l.ctx, pool, "wb-live", id, nil)
	wbtest.SeedSnapshot(t, l.ctx, pool, a, `{"tags":[{"namespace":"general","tag":"`+l.prefix+`_sky","state":"accepted_by_policy","evidence":[]},
		{"namespace":"general","tag":"source:http://x","state":"accepted_by_policy","evidence":[]}],"entities":[]}`)
	pol := writeback.DefaultPolicy()
	pol.Semantic.Auto = true
	s, err := writeback.New(pgstore.New(pool), l.port, writeback.Options{Mode: writeback.ModeGuardedAuto, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	out, err := s.PlanAsset(l.ctx, a.ID)
	if err != nil || len(out.Proposals) != 1 || out.Proposals[0].State != writeback.StateApproved {
		t.Fatalf("plan %v %+v", err, out)
	}
	rep, err := s.Run(l.ctx, 0)
	if err != nil || rep.Outcomes[writeback.OutcomeApplied] != 1 {
		t.Fatalf("run %v %+v", err, rep)
	}
	got := l.tags(id)
	if !slices.Contains(got, l.prefix+"_sky") || !slices.Contains(got, "manual_a") {
		t.Fatalf("tags %v", got)
	}
	posts, _ := l.client.GetPosts(l.ctx, []int64{id})
	if posts[0].Source != "" {
		t.Fatalf("source changed: %q", posts[0].Source)
	}
	st, err := s.Status(l.ctx)
	if err != nil || st.Capability == nil || !st.Capability.Verified {
		t.Fatalf("status %v %+v", err, st.Capability)
	}
	// Owner removes the AI tag in the Booru: reconciliation suppresses it.
	l.nativeRemove(t, id, l.prefix+"_sky")
	rrep, _, err := s.Reconcile(l.ctx, writeback.PostKey{}, 10)
	if err != nil || rrep.ExternalRemovals != 1 {
		t.Fatalf("reconcile %v %+v", err, rrep)
	}
	again, err := s.PlanAsset(l.ctx, a.ID)
	if err != nil || len(again.Proposals) != 0 {
		t.Fatalf("re-proposed a user-removed tag: %v %+v", err, again)
	}
}

func (l *live) nativeRemove(t *testing.T, id int64, tag string) {
	t.Helper()
	pwf := os.Getenv("BOOELUO_TEST_WB_MOEBOORU_ADMIN_PW_FILE")
	if pwf == "" {
		// Fall back to the service account (still an external edit).
		if err := l.port.RemoveTags(l.ctx, id, []string{tag}, nil); err != nil {
			t.Fatal(err)
		}
		return
	}
	b, _ := os.ReadFile(pwf)
	snap := l.tags(id)
	var keep []string
	for _, x := range snap {
		if x != tag {
			keep = append(keep, x)
		}
	}
	form := url.Values{"user[name]": {"booeluo_admin"}, "user[password]": {strings.TrimSpace(string(b))}, "id": {fmtInt(id)},
		"post[old_tags]": {strings.Join(snap, " ")}, "post[tags]": {strings.Join(keep, " ")}}
	req, _ := http.NewRequestWithContext(l.ctx, http.MethodPost, l.endpoint+"/post/update.json", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("native remove: %v", err)
	}
	resp.Body.Close()
}

// TestLiveAutomaticWriterV2 exercises the actual additive-only route.
func TestLiveAutomaticWriterV2(t *testing.T) {
	l := newLive(t)
	port := booruport.Moebooru{W: moebooru.NewAutomaticTagWriter(l.client)}
	version, err := port.GuardCapability(l.ctx)
	if err != nil || version < 2 {
		t.Fatalf("guard v2 required: %d %v", version, err)
	}
	id := l.upload("manual_a", "manual_b")
	before := l.tags(id)
	if err := port.VerifyPrecondition(l.ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := port.AddTags(l.ctx, id, []string{l.prefix + "_sky"}, before); err != nil {
		t.Fatal(err)
	}
	after := l.tags(id)
	if !sameSet(after, append(slices.Clone(before), l.prefix+"_sky")) {
		t.Fatalf("not an additive union: %v", after)
	}
	if err := port.AddTags(l.ctx, id, []string{l.prefix + "_stale"}, before); !errors.Is(err, writeback.ErrPreconditionFailed) {
		t.Fatalf("stale guard: %v", err)
	}
	if !sameSet(l.tags(id), after) {
		t.Fatal("refused write changed tags")
	}
	if err := port.RemoveTags(l.ctx, id, []string{l.prefix + "_sky"}, after); err == nil {
		t.Fatal("automatic removal accepted")
	}
	if !sameSet(l.tags(id), after) {
		t.Fatal("removal changed tags")
	}
}
