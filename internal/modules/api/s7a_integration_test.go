package api_test

// S7a against PostgreSQL: uploads with ?batch=, receipt lookup by key and
// batch scoped per owner, and the asset detail of an accepted upload.

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/media"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/staging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding/mock"
)

func TestIntegrationUploadBatchReceipts(t *testing.T) {
	pool, _ := schemaPool(t)
	t.Parallel()
	migrate(t, pool)
	if _, err := postgres.NewProfileStore(pool).Register(testCtx(t), mock.Profile()); err != nil {
		t.Fatal(err)
	}
	st, err := staging.Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	vs := postgres.NewViewStore(pool)
	_, hs := newServerWith(t, pool, func(s *api.Stores) {
		s.Uploads, s.Staging = postgres.NewJobStore(pool), st
		s.Receipts, s.AssetDetails, s.System = vs, vs, vs
	}, func(o *api.Options) {
		o.Uploads = api.UploadOptions{Enabled: true, MaxBytes: 64 << 10, MaxPixels: 10000,
			AllowedFormats: []media.Format{media.PNG}}
	})
	do := func(method, path, token, key string, body []byte) (int, []byte) {
		t.Helper()
		req, _ := http.NewRequestWithContext(testCtx(t), method, hs.URL+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
			req.Header.Set("Content-Type", "image/png")
		}
		resp, err := hs.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	for i, key := range []string{"f1", "f2"} {
		if code, b := do("POST", "/v1/uploads?batch=album-1", itClient, key, genPNG(t, 4, 4, uint8(i+1))); code != 202 {
			t.Fatalf("upload %s = %d %s", key, code, b)
		}
	}
	if code, b := do("POST", "/v1/uploads", itOther, "f1", genPNG(t, 4, 4, 9)); code != 202 {
		t.Fatalf("other upload = %d %s", code, b)
	}
	if code, _ := do("POST", "/v1/uploads?batch=-bad", itClient, "f3", genPNG(t, 4, 4, 3)); code != 400 {
		t.Fatalf("bad batch = %d", code)
	}
	// A replay with another batch returns the original job.
	if code, _ := do("POST", "/v1/uploads?batch=other", itClient, "f1", genPNG(t, 4, 4, 1)); code != 202 && code != 200 {
		t.Fatalf("replay = %d", code)
	}
	var list struct {
		Receipts []struct {
			IdempotencyKey string            `json:"idempotency_key"`
			Batch          *string           `json:"batch"`
			AssetID        string            `json:"asset_id"`
			Links          map[string]string `json:"links"`
		} `json:"receipts"`
		NextCursor string `json:"next_cursor"`
	}
	code, b := do("GET", "/v1/uploads?batch=album-1", itClient, "", nil)
	if err := json.Unmarshal(b, &list); err != nil || code != 200 || len(list.Receipts) != 2 ||
		*list.Receipts[0].Batch != "album-1" || list.Receipts[0].IdempotencyKey != "f2" {
		t.Fatalf("batch receipts = %d %s", code, b)
	}
	code, b = do("GET", "/v1/uploads?idempotency_key=f1", itOther, "", nil)
	if err := json.Unmarshal(b, &list); err != nil || code != 200 || len(list.Receipts) != 1 || list.Receipts[0].Batch != nil {
		t.Fatalf("other receipts = %d %s", code, b)
	}
	otherAsset := list.Receipts[0].AssetID
	code, b = do("GET", "/v1/uploads?limit=1", itClient, "", nil)
	if err := json.Unmarshal(b, &list); err != nil || len(list.Receipts) != 1 || list.NextCursor == "" {
		t.Fatalf("page = %d %s", code, b)
	}
	if code, b = do("GET", "/v1/uploads?limit=1&after="+list.NextCursor, itClient, "", nil); code != 200 {
		t.Fatalf("page 2 = %d %s", code, b)
	}
	// Asset detail: own asset readable, another owner's is 404.
	code, b = do("GET", list.Receipts[0].Links["asset"], itClient, "", nil)
	if code != 200 || !bytes.Contains(b, []byte(`"source_type":"staged_mock"`)) {
		t.Fatalf("detail = %d %s", code, b)
	}
	if code, _ = do("GET", "/v1/assets/"+otherAsset, itClient, "", nil); code != 404 {
		t.Fatalf("other detail = %d", code)
	}
	if code, _ = do("GET", "/v1/assets/"+otherAsset, itAdmin, "", nil); code != 200 {
		t.Fatalf("admin detail = %d", code)
	}
	for _, p := range []string{"/v1/system/providers", "/v1/system/messaging", "/v1/system/storage", "/v1/system/events"} {
		if code, b := do("GET", p, itAdmin, "", nil); code != 200 {
			t.Fatalf("%s = %d %s", p, code, b)
		}
	}
	if code, b = do("GET", "/v1/system/storage", itAdmin, "", nil); !bytes.Contains(b, []byte(`"retained_inputs":3`)) {
		t.Fatalf("storage = %s", b)
	}
}
