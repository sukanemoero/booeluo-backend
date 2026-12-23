package cleanup

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// stagedUploadFixture: a P0 mock input and staged_upload inputs in every
// release-relevant situation. Per the Store contract a staged_upload
// revision is reported Active until its staging is released.
func stagedUploadFixture() (*fakeFiles, *fakeStore) {
	names := []string{"cc/mock-idle", "cc/up-stored", "cc/up-transformed", "cc/up-unresolved", "cc/up-failed-old", "cc/up-referenced"}
	files := &fakeFiles{files: map[string]File{}}
	for _, n := range names {
		files.files[n] = file(n, 48*time.Hour)
	}
	store := &fakeStore{
		revs: map[string]jobs.StagedRevision{
			"cc/mock-idle":      rev("m1", "cc/mock-idle", true, false),
			"cc/up-stored":      rev("u1", "cc/up-stored", true, false),
			"cc/up-transformed": rev("u2", "cc/up-transformed", true, false),
			"cc/up-unresolved":  rev("u3", "cc/up-unresolved", true, false),
			"cc/up-failed-old":  rev("u4", "cc/up-failed-old", true, false),
			"cc/up-referenced":  rev("u5", "cc/up-referenced", true, true),
		},
		idle: map[string]bool{"cc/mock-idle": true, "cc/up-stored": true, "cc/up-transformed": true,
			"cc/up-unresolved": true, "cc/up-failed-old": true, "cc/up-referenced": true},
		unstored:    map[string]bool{"cc/up-unresolved": true, "cc/up-failed-old": true},
		transformed: map[string]bool{"cc/up-transformed": true},
	}
	return files, store
}

func newPolicyRec(t *testing.T, files *fakeFiles, store *fakeStore, releaseTransformed bool) *Reconciler {
	t.Helper()
	r, err := New(files, store, Options{Interval: time.Minute, OrphanGrace: grace, Retention: 24 * time.Hour, FailedUnsentRetention: 24 * time.Hour,
		BatchSize: 100, ReleaseTransformed: releaseTransformed, Now: func() time.Time { return t0 }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestStagedUploadReleaseRules(t *testing.T) {
	for _, rt := range []bool{false, true} {
		files, store := stagedUploadFixture()
		res, err := newPolicyRec(t, files, store, rt).Tick(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"cc/mock-idle", "cc/up-stored"}
		if rt {
			want = append(want, "cc/up-transformed")
		}
		sort.Strings(files.removed)
		if got := strings.Join(files.removed, " "); got != strings.Join(want, " ") {
			t.Fatalf("release_transformed=%v: removed %s, want %s", rt, got, strings.Join(want, " "))
		}
		if res.Released != len(want) || res.ReleasedRemoved != len(want) || res.OrphansRemoved != 0 || res.InactiveRemoved != 0 {
			t.Fatalf("release_transformed=%v: result %+v", rt, res)
		}
		// Unresolved, failed and referenced uploads keep their file.
		for _, keep := range []string{"cc/up-unresolved", "cc/up-failed-old", "cc/up-referenced"} {
			if _, ok := files.files[keep]; !ok {
				t.Errorf("release_transformed=%v: %s was removed", rt, keep)
			}
		}
		if len(store.policies) == 0 {
			t.Fatal("store never received the release policy")
		}
		for _, p := range store.policies {
			if p != rt {
				t.Fatalf("store got release_transformed=%v, configured %v", p, rt)
			}
		}
	}
}

// A second tick never removes a retained staged_upload file: it is
// registered (so not an orphan) and active (so not a leftover).
func TestStagedUploadNeverOrphan(t *testing.T) {
	files, store := stagedUploadFixture()
	r := newPolicyRec(t, files, store, false)
	for range 3 {
		if _, err := r.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for _, keep := range []string{"cc/up-transformed", "cc/up-unresolved", "cc/up-failed-old", "cc/up-referenced"} {
		if _, ok := files.files[keep]; !ok {
			t.Errorf("%s was removed", keep)
		}
	}
	if s := r.Stats(); s.OrphansRemoved != 0 || s.InactiveRemoved != 0 {
		t.Fatalf("stats %+v", s)
	}
	// Decide on a registered active revision is Keep at any age.
	if Decide(file("cc/up-unresolved", 1000*time.Hour), &jobs.StagedRevision{Active: true}, t0, grace) != Keep {
		t.Fatal("registered active staged_upload not kept")
	}
}

func TestReleaseTransformedMetric(t *testing.T) {
	for _, rt := range []bool{false, true} {
		files, store := stagedUploadFixture()
		var b bytes.Buffer
		if err := newPolicyRec(t, files, store, rt).WriteMetrics(&b); err != nil {
			t.Fatal(err)
		}
		want := "booeluo_staging_cleanup_release_transformed 0\n"
		if rt {
			want = "booeluo_staging_cleanup_release_transformed 1\n"
		}
		if !strings.Contains(b.String(), want) {
			t.Fatalf("metrics lack %q:\n%s", want, b.String())
		}
	}
}
