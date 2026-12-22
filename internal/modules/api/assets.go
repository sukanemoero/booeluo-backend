package api

// S7a asset detail (GET /v1/assets/{id}) and upload receipts
// (GET /v1/uploads).

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// AssetDetailStore reads the asset detail under the caller's scope
// (postgres.ViewStore). Another principal's or a quarantined asset is
// jobs.ErrNotFound.
type AssetDetailStore interface {
	AssetDetail(ctx context.Context, v knowledge.Viewer, assetID string) (views.AssetDetail, error)
}

// ReceiptStore lists the caller's upload receipts (postgres.ViewStore).
type ReceiptStore interface {
	Receipts(ctx context.Context, q views.ReceiptQuery) ([]views.Receipt, error)
}

func (s *Server) getAsset(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.AssetDetails == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id := strings.ToLower(r.PathValue("id"))
	if !uuidRe.MatchString(id) {
		s.writeError(w, r, errNotFound)
		return
	}
	d, err := s.st.AssetDetails.AssetDetail(r.Context(), viewer(p), id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.storeError(w, r, "asset detail", err)
		return
	}
	base := "/v1/assets/" + d.ID
	links := map[string]string{"self": base, "regions": base + "/regions", "comparisons": base + "/comparisons",
		"processing": base + "/processing", "relationships":base+"/relationships",
		"snapshot": base + "/snapshot", "observations": base + "/observations", "transfer_approval": base + "/transfer-approval"}
	if p.admin {
		links["lifecycle"] = base + "/lifecycle"
	}
	if d.GraphNodeID != nil && uuidRe.MatchString(*d.GraphNodeID) {
		links["graph"] = "/v1/graph/nodes/" + *d.GraphNodeID + "/neighborhood"
	}
	var cur *views.Revision
	for i := range d.Revisions {
		if d.Revisions[i].Revision == d.CurrentRevision {
			cur = &d.Revisions[i]
		}
	}
	if cur != nil && cur.Storage != nil && cur.Storage.State == "stored" {
		if s.st.Booru != nil && string(s.st.Booru.Instance()) == cur.Storage.BooruInstance {
			// The post itself only when visible (own created post or admin).
			if cur.Storage.ExternalPostID != nil {
				links["booru_post"] = "/v1/booru/posts/" + strconv.FormatInt(*cur.Storage.ExternalPostID, 10)
			}
			links["media_original"] = base + "/media/original"
			links["media_preview"] = base + "/media/preview"
		}
		if s.st.Artifacts != nil {
			links["media_sample"] = base + "/media/sample"
		}
	}
	d.Links = links
	for i := range d.Jobs {
		d.Jobs[i].Path = jobPath(d.Jobs[i].ID)
	}
	s.writeJSON(w, r, http.StatusOK, d)
}

var assetRouteTable = []routeSpec{
	{http.MethodGet, "/v1/assets/{id}/relationships",authClient,false,(*Server).getRelationships},
	{http.MethodGet, "/v1/assets/{id}", authClient, false, (*Server).getAsset},
}

// --- GET /v1/uploads ---------------------------------------------------------------------------

type receiptListBody struct {
	Receipts   []views.Receipt `json:"receipts"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

func encodeReceiptCursor(t time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(t.UTC().Format(time.RFC3339Nano) + "|" + id))
}

func decodeReceiptCursor(c string) (time.Time, string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil {
		return time.Time{}, "", false
	}
	ts, id, ok := strings.Cut(string(b), "|")
	if !ok || !uuidRe.MatchString(id) {
		return time.Time{}, "", false
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	return t, id, err == nil
}

func (s *Server) listReceipts(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Receipts == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q, "idempotency_key", "batch", "after", "limit")
	}
	var limit int
	if e == nil {
		limit, e = intParam(q, "limit", s.opts.DefaultPageSize, 1, min(s.opts.MaxPageSize, 100))
	}
	rq := views.ReceiptQuery{Principal: p.name, Scope: ScopeUpload, Limit: limit + 1}
	if e == nil && q.Has("idempotency_key") {
		rq.IdempotencyKey = q.Get("idempotency_key")
		if !idempotencyKeyRe.MatchString(rq.IdempotencyKey) {
			e = badRequest("invalid_parameter", "idempotency_key must be 1..128 printable ASCII characters without spaces")
		}
	}
	if e == nil && q.Has("batch") {
		rq.Batch, e = uploadBatchParam(q)
	}
	if e == nil && q.Has("after") {
		t, id, ok := decodeReceiptCursor(q.Get("after"))
		if !ok {
			e = badRequest("invalid_cursor", "the cursor is malformed")
		}
		rq.AfterAt, rq.AfterID = t, id
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	list, err := s.st.Receipts.Receipts(r.Context(), rq)
	if err != nil {
		s.storeError(w, r, "upload receipts", err)
		return
	}
	out := receiptListBody{Receipts: list}
	if len(list) > limit {
		out.Receipts = list[:limit]
		last := out.Receipts[limit-1]
		out.NextCursor = encodeReceiptCursor(last.CreatedAt, last.JobID)
	}
	for i := range out.Receipts {
		rc := &out.Receipts[i]
		rc.Links = map[string]string{"job": jobPath(rc.JobID)}
		if rc.ResolvedAssetID!=""{rc.Links["asset"]="/v1/assets/"+rc.ResolvedAssetID}else if !rc.ExactReused{rc.Links["asset"]="/v1/assets/"+rc.AssetID}
	}
	if out.Receipts == nil {
		out.Receipts = []views.Receipt{}
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

var receiptRouteTable = []routeSpec{
	{http.MethodGet, "/v1/uploads", authClient, false, (*Server).listReceipts},
}
