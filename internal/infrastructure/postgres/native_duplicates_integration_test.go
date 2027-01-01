package postgres

import (
	"slices"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

func TestIntegrationNativeDuplicateGroups(t *testing.T) {
	f := newFixture(t)
	ctx := testCtx(t)
	owner, a, binding, artifact := seedNativeWholeImage(t, f, false)
	_, b, _, _ := seedNativeWholeImage(t, f, true)
	st := NewViewStore(f.pool)
	local, err := st.NativeDuplicateSources(ctx, owner)
	if err != nil || len(local) != 2 || !local[a.Source.PostID].Source.Same(a.Source) {
		t.Fatalf("native inputs = %v, %v", local, err)
	}
	ids := []string{a.AssetID, b.AssetID}
	pins, err := st.DuplicateProfilePins(ctx, owner, ids)
	if err != nil || !slices.Equal(pins, [][2]int64{{3, 30}}) {
		t.Fatalf("native pins = %v, %v", pins, err)
	}
	spaces := []string{binding.Space.ID}
	list := func(who string, visible, profiles []string, want int) []views.DuplicateGroup {
		t.Helper()
		groups, err := st.NativeDuplicateGroups(ctx, who, visible, profiles, "", 21)
		if err != nil || len(groups) != want {
			t.Fatalf("native groups = %+v, %v, want %d", groups, err, want)
		}
		return groups
	}
	list("oidc:"+strings.Repeat("b", 64), ids, spaces, 0)
	list(owner, ids, nil, 0)
	list(owner, ids[:1], spaces, 0)
	g := list(owner, ids, spaces, 1)[0]
	if g.Reason != "similar" {
		t.Fatal("distinct originals must not be marked identical")
	}
	assertDuplicateMembers(t, g, a.AssetID, b.AssetID)
	resolve := func(visible []string, decision views.DuplicateResolution) error {
		return st.ResolveNativeDuplicateGroup(ctx, owner, visible, spaces, g.ID, g.Version, decision)
	}
	wantErr(t, resolve(ids[:1], "versions"), jobs.ErrNotFound)
	for range 2 {
		if err := resolve(ids, "versions"); err != nil {
			t.Fatal(err)
		}
	}
	wantErr(t, resolve(ids, "dismiss"), jobs.ErrConflict)
	list(owner, ids, spaces, 0)
	if _, err := f.pool.Exec(ctx, `UPDATE artifacts SET lifecycle='invalidated' WHERE id=$1`, artifact); err != nil {
		t.Fatal(err)
	}
	wantErr(t, resolve(ids, "versions"), jobs.ErrNotFound)
}
