package api

import (
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestAssetScopedJobHistory(t *testing.T) {
	h := newHarness(t, nil)
	old := h.create(clientToken, "old")
	current := h.create(clientToken, "current")
	other := h.create(client2Token, "other")
	h.store.setJob(old, func(j *jobs.Job) { j.AssetRevision = 2 })

	target := "/v1/jobs?asset_id=" + assetID + "&revision=1"
	for _, tc := range []struct {
		token string
		want  []string
	}{
		{clientToken, []string{current}},
		{client2Token, []string{other}},
		{adminToken, []string{other, current}},
	} {
		rec := h.do("GET", target, tc.token, "", nil)
		if rec.Code != 200 {
			t.Fatalf("history = %d %s", rec.Code, rec.Body)
		}
		var page jobList
		decode(t, rec, &page)
		if len(page.Items) != len(tc.want) {
			t.Fatalf("history size = %d, want %d", len(page.Items), len(tc.want))
		}
		for i, item := range page.Items {
			if item.ID != tc.want[i] || item.Asset.Revision != 1 {
				t.Fatalf("unexpected job: %+v", item)
			}
		}
	}

	for _, query := range []string{
		"asset_id=invalid", "revision=1", "asset_id=" + assetID + "&revision=0",
		"asset_id=" + assetID + "&revision=2147483648",
		"asset_id=" + assetID + "&asset_id=" + assetID,
	} {
		if rec := h.do("GET", "/v1/jobs?"+query, clientToken, "", nil); rec.Code != 400 {
			t.Fatalf("%s: %d %s", query, rec.Code, rec.Body)
		}
	}
}
