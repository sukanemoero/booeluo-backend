package api_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

const reviewPath = "/v1/review/items"

type httpReviewItem struct {
	ID              string         `json:"id"`
	Kind            string         `json:"kind"`
	State           string         `json:"state"`
	EvidenceVersion string         `json:"evidence_version"`
	Unread          bool           `json:"has_unread_evidence"`
	DecidedAt       string         `json:"decided_at"`
	Payload         map[string]any `json:"payload"`
}

type httpReviewResult struct {
	Item  httpReviewItem   `json:"item"`
	Items []httpReviewItem `json:"items"`
	Next  *string          `json:"next"`
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
}

func parseReview(t *testing.T, r response, status int, code string) httpReviewResult {
	t.Helper()
	var out httpReviewResult
	if err := json.Unmarshal(r.body, &out); err != nil {
		t.Fatalf("review response: %v", err)
	}
	if r.code != status || out.Error.Code != code {
		t.Fatalf("expected %d %q, got %d %s", status, code, r.code, r.body)
	}
	return out
}

func newReviewEnv(t *testing.T) (*env, *postgres.SemanticStore) {
	t.Helper()
	pool, _ := schemaPool(t)
	migrate(t, pool)
	store := postgres.NewSemanticStore(pool)
	service, err := semantic.New(store, semantic.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	srv, server := newServerWith(t, pool, func(st *api.Stores) {
		st.Knowledge = knowledgesvc.New(nil, service, nil)
	}, func(opts *api.Options) {
		opts.Principals[2].Admin = true
	})
	return &env{t: t, pool: pool, srv: srv, http: server}, store
}

func reviewNodeID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
}

func TestIntegrationReviewLookupAfterLostDecision(t *testing.T) {
	e, _ := newReviewEnv(t)
	ctx := testCtx(t)
	// Use identical timestamps to exercise the UUID tie-break in both directions.
	if _, err := e.pool.Exec(ctx, `
		INSERT INTO graph_nodes (id, node_type, status, origin)
		VALUES ('00000000-0000-4000-8000-000000000100', 'character', 'candidate', 'pipeline'),
		       ('00000000-0000-4000-8000-000000000101', 'character', 'candidate', 'pipeline');
		INSERT INTO review_items (id, kind, subject_key, node_a, node_b, payload, created_at)
		SELECT format('00000000-0000-4000-8000-%s', lpad(n::text, 12, '0'))::uuid,
		       CASE WHEN n = 0 THEN 'entity_link' ELSE 'entity_merge' END,
		       decode(lpad(n::text, 64, '0'), 'hex'),
		       '00000000-0000-4000-8000-000000000100',
		       '00000000-0000-4000-8000-000000000101', '{}', '2026-12-31 00:00:00.123456+00'
		FROM generate_series(0, 51) AS s(n);
	`); err != nil {
		t.Fatal(err)
	}
	target := reviewPath + "/" + reviewNodeID(51)
	list := reviewPath + "?state=open&kind=entity_merge&unread=true&order=oldest"
	first := parseReview(t, e.do("GET", list+"&limit=50", itAdmin, "", nil), 200, "")
	if len(first.Items) != 50 || first.Next == nil {
		t.Fatalf("first page: %d items, next=%v", len(first.Items), first.Next)
	}
	for i, it := range first.Items {
		if it.ID != reviewNodeID(i+1) || it.Kind != "entity_merge" || !it.Unread {
			t.Fatalf("unexpected item on first page: %+v", it)
		}
	}
	nextPage := list + "&limit=50&cursor=" + *first.Next
	second := parseReview(t, e.do("GET", nextPage, itAdmin, "", nil), 200, "")
	if len(second.Items) != 1 || second.Items[0].ID != reviewNodeID(51) || second.Next != nil {
		t.Fatalf("second page: %+v", second)
	}
	item := second.Items[0]
	parseReview(t, e.do("GET", nextPage, itOther, "", nil), 400, "invalid_parameter")
	parseReview(t, e.do("GET", strings.Replace(nextPage, "unread=true", "unread=false", 1), itAdmin, "", nil), 400, "invalid_parameter")
	parseReview(t, e.do("GET", strings.Replace(nextPage, "order=oldest", "order=newest", 1), itAdmin, "", nil), 400, "invalid_parameter")
	reverse := reviewPath + "?kind=entity_merge&order=newest&limit=1"
	newest := parseReview(t, e.do("GET", reverse, itAdmin, "", nil), 200, "")
	if len(newest.Items) != 1 || newest.Items[0].ID != item.ID || newest.Next == nil {
		t.Fatalf("newest page: %+v", newest)
	}
	nextNewest := parseReview(t, e.do("GET", reverse+"&cursor="+*newest.Next, itAdmin, "", nil), 200, "")
	if len(nextNewest.Items) != 1 || nextNewest.Items[0].ID != reviewNodeID(50) {
		t.Fatalf("next newest page: %+v", nextNewest)
	}
	def := parseReview(t, e.do("GET", reviewPath, itAdmin, "", nil), 200, "")
	if len(def.Items) != 20 || def.Items[0].Kind != "entity_link" {
		t.Fatalf("default page: %+v", def)
	}
	for _, query := range []string{"state=accepted", "kind=unknown", "order=random", "unread=0", "limit=101", "limit=0", "cursor="} {
		r := e.do("GET", reviewPath+"?"+query, itAdmin, "", nil)
		if r.code != http.StatusBadRequest {
			t.Fatalf("invalid filter %s: %d %s", query, r.code, r.body)
		}
	}

	// Send one actual HTTP decision. After the real handler commits, abort the
	// response connection; the caller only has the original item ID.
	var submissions, committedStatus atomic.Int32
	loss := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		submissions.Add(1)
		w := httptest.NewRecorder()
		e.srv.Handler().ServeHTTP(w, r)
		committedStatus.Store(int32(w.Code))
		panic(http.ErrAbortHandler)
	}))
	defer loss.Close()
	body := fmt.Sprintf(`{"expected_evidence_version":%q,"note":"different characters"}`, item.EvidenceVersion)
	req, err := http.NewRequestWithContext(ctx, "POST", loss.URL+target+"/reject", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+itAdmin)
	if resp, err := loss.Client().Do(req); err == nil {
		resp.Body.Close()
		t.Fatalf("expected interrupted response, got %d", resp.StatusCode)
	}
	if submissions.Load() != 1 || committedStatus.Load() != http.StatusOK {
		t.Fatalf("decision sends=%d, backend status=%d", submissions.Load(), committedStatus.Load())
	}
	r := e.do("GET", target, itAdmin, "", nil)
	got := parseReview(t, r, 200, "").Item
	if got.State != "rejected" || got.DecidedAt == "" || got.EvidenceVersion != item.EvidenceVersion || got.Unread ||
		r.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("confirmed item: %+v", got)
	}
	if n := e.count(`SELECT count(*) FROM entity_history WHERE review_item_id = $1`, item.ID); n != 1 {
		t.Fatalf("decision writes: %d", n)
	}
	empty := parseReview(t, e.do("GET", nextPage, itAdmin, "", nil), 200, "")
	if empty.Items == nil || len(empty.Items) != 0 || empty.Next != nil {
		t.Fatalf("empty page after deciding: %+v", empty)
	}
	read := reviewPath + "?state=rejected&kind=entity_merge&unread=false"
	if got := parseReview(t, e.do("GET", read, itAdmin, "", nil), 200, ""); len(got.Items) != 1 || got.Items[0].ID != item.ID {
		t.Fatalf("deciding admin's read evidence: %+v", got)
	}
	if got := parseReview(t, e.do("GET", read, itOther, "", nil), 200, ""); len(got.Items) != 0 {
		t.Fatalf("other admin's read evidence: %+v", got)
	}
	if got := parseReview(t, e.do("GET", target, itOther, "", nil), 200, "").Item; !got.Unread {
		t.Fatalf("other admin's unread evidence: %+v", got)
	}
	parseReview(t, e.do("GET", target, itClient, "", nil), 403, "forbidden")
	parseReview(t, e.do("GET", target, "", "", nil), 401, "unauthorized")
	parseReview(t, e.do("GET", reviewPath+"/"+reviewNodeID(99), itAdmin, "", nil), 404, "not_found")

	// Keep the same oldest-first merge filter while taking decisions from
	// successive pages. A decided row no longer matches, but its cursor
	// must still resume at the next matching item.
	page := list + "&limit=1"
	for n := 1; n <= 3; n++ {
		out := parseReview(t, e.do("GET", page, itAdmin, "", nil), 200, "")
		if len(out.Items) != 1 || out.Items[0].ID != reviewNodeID(n) || out.Next == nil {
			t.Fatalf("filtered item %d: %+v", n, out)
		}
		curr := out.Items[0]
		body := fmt.Sprintf(`{"expected_evidence_version":%q}`, curr.EvidenceVersion)
		parseReview(t, e.do("POST", reviewPath+"/"+curr.ID+"/reject", itAdmin, body, nil), 200, "")
		page = list + "&limit=1&cursor=" + *out.Next
	}
}

func TestIntegrationReviewDecisionTransaction(t *testing.T) {
	e, store := newReviewEnv(t)
	ctx := testCtx(t)
	from, into := reviewNodeID(101), reviewNodeID(100)
	if _, err := e.pool.Exec(ctx, `INSERT INTO graph_nodes (id, node_type, status, origin)
		VALUES ($1, 'character', 'candidate', 'pipeline'), ($2, 'character', 'candidate', 'pipeline')`, from, into); err != nil {
		t.Fatal(err)
	}
	proposal := knowledge.NewReviewItem{
		Kind: "entity_merge", SubjectKey: jobs.RequestHash("merge", from, into), NodeA: into, NodeB: from,
		Payload: []byte(`{"summary":"original evidence"}`),
	}
	id, created, err := store.ProposeReview(ctx, proposal)
	if err != nil || !created {
		t.Fatalf("propose: %q, %v, %v", id, created, err)
	}
	target := reviewPath + "/" + id
	read := func() httpReviewItem {
		return parseReview(t, e.do("GET", target, itAdmin, "", nil), 200, "").Item
	}
	old := read()
	if repeated, created, err := store.ProposeReview(ctx, proposal); err != nil || created || repeated != id || read().EvidenceVersion != old.EvidenceVersion {
		t.Fatalf("identical proposal: %q, %v, %v", repeated, created, err)
	}
	proposal.Payload = []byte(`{"summary":"new evidence"}`)
	if updated, created, err := store.ProposeReview(ctx, proposal); err != nil || created || updated != id {
		t.Fatalf("refresh proposal: %q, %v, %v", updated, created, err)
	}
	newItem := read()
	if newItem.EvidenceVersion == "" || newItem.EvidenceVersion == old.EvidenceVersion || newItem.Payload["summary"] != "new evidence" {
		t.Fatalf("refreshed evidence: %+v", newItem)
	}
	decision := func(version string) string { return fmt.Sprintf(`{"expected_evidence_version":%q}`, version) }
	for _, action := range []string{"approve", "reject"} {
		parseReview(t, e.do("POST", target+"/"+action, itAdmin, decision(old.EvidenceVersion), nil), 409, "evidence_changed")
	}
	if read().State != "open" || e.count(`SELECT count(*) FROM entity_history WHERE review_item_id = $1`, id) != 0 {
		t.Fatal("a stale decision changed durable state")
	}

	// Make the last write in the merge fail, after both the item and graph
	// updates. The whole transaction must roll back before returning 500.
	if _, err := e.pool.Exec(ctx, `
		CREATE FUNCTION fail_review_history() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected history failure'; END; $$;
		CREATE TRIGGER fail_review_history BEFORE INSERT ON entity_history
		    FOR EACH ROW EXECUTE FUNCTION fail_review_history();
	`); err != nil {
		t.Fatal(err)
	}
	body := decision(newItem.EvidenceVersion)
	parseReview(t, e.do("POST", target+"/approve", itAdmin, body, nil), 500, "internal_error")
	if read().State != "open" || e.count(`SELECT count(*) FROM graph_nodes WHERE status = 'merged'`) != 0 {
		t.Fatal("failed transaction left a decided item or a graph merge")
	}
	if _, err := e.pool.Exec(ctx, `DROP TRIGGER fail_review_history ON entity_history`); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan response, 2)
	for _, token := range []string{itAdmin, itOther} {
		go func() {
			req := httptest.NewRequest("POST", target+"/approve", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/json")
			<-start
			w := httptest.NewRecorder()
			e.srv.Handler().ServeHTTP(w, req)
			results <- response{w.Code, w.Header(), w.Body.Bytes()}
		}()
	}
	close(start)
	var successes, conflicts int
	for range 2 {
		r := <-results
		switch r.code {
		case http.StatusOK:
			parseReview(t, r, 200, "")
			successes++
		case http.StatusConflict:
			parseReview(t, r, 409, "conflict")
			conflicts++
		default:
			t.Fatalf("concurrent decision: %d %s", r.code, r.body)
		}
	}
	if successes != 1 || conflicts != 1 || read().State != "approved" ||
		e.count(`SELECT count(*) FROM entity_history WHERE review_item_id = $1 AND action = 'merge'`, id) != 1 ||
		e.count(`SELECT count(*) FROM graph_nodes WHERE id = $1 AND merged_into = $2`, from, into) != 1 {
		t.Fatal("concurrent decisions did not commit exactly one merge")
	}
	parseReview(t, e.do("POST", target+"/approve", itAdmin, body, nil), 409, "conflict")
	parseReview(t, e.do("POST", reviewPath+"/"+reviewNodeID(99)+"/reject", itAdmin, body, nil), 404, "not_found")

	proposal.Payload = []byte(`{"summary":"later proposal after decision"}`)
	if reopened, created, err := store.ProposeReview(ctx, proposal); err != nil || created || reopened != id || read().EvidenceVersion != newItem.EvidenceVersion {
		t.Fatalf("decided evidence changed: %q, %v, %v", reopened, created, err)
	}
}
