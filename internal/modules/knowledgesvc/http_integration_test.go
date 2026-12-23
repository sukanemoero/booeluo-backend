package knowledgesvc_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/evidence"
	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
)

type ready struct{}

func (ready) Report(context.Context) health.Report { return health.Report{} }

const (
	adminTok  = "admin-token-0123456789abcdefghijklmnopqrstuv"
	clientTok = "client-token-0123456789abcdefghijklmnopqrstu"
)

// The knowledge routes over the real facade and database: wire format,
// rerank fallback visibility, snapshot rebuild and Atlas small-N.
func TestHTTPKnowledgeRoutes(t *testing.T) {
	e := newEnv(t)
	a1, a2 := e.seedAsset("client"), e.seedAsset("client")
	e.vector("s4", "emb-both", a1, vectors.ScopeFull, "", 1, 0, 0, 0)
	e.vector("s4", "emb-both", a2, vectors.ScopeFull, "", 0.8, 0.3, 0, 0)
	e.observe(a2, evidence.KindCaption, evidence.SourceModel, map[string]string{"text": "a cat"}, evidence.ScoreNone, nil)
	e.rr.Err = context.DeadlineExceeded // optional rerank must fall back visibly

	srv, err := api.New(api.Stores{Jobs: postgres.NewJobStore(e.pool), Assets: postgres.NewAssetStore(e.pool),
		Results: postgres.NewResultStore(e.pool), Status: postgres.NewStatusStore(e.pool), Readiness: ready{},
		Heartbeats: postgres.NewHeartbeatStore(e.pool), Knowledge: e.facade}, api.Options{
		Principals:   []api.PrincipalConfig{{Name: "admin", Admin: true, Token: adminTok}, {Name: "client", Token: clientTok}},
		MaxBodyBytes: 16384, RequestTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, DefaultPageSize: 10, MaxPageSize: 50,
		SSE:    api.SSEOptions{PollInterval: time.Second, KeepaliveInterval: 15 * time.Second, MaxDuration: time.Minute, MaxConnections: 2, BatchSize: 10},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	do := func(method, path, tok, body string) (int, map[string]any) {
		t.Helper()
		var rd io.Reader
		if body != "" {
			rd = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, rd)
		req.Header.Set("Authorization", "Bearer "+tok)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}
	code, out := do("POST", "/v1/assets/"+a2.AssetID+"/snapshot/rebuild", adminTok, "")
	if code != 200 || out["changed"] != true {
		t.Fatalf("rebuild %d %v", code, out)
	}
	code, out = do("POST", "/v1/search/image", clientTok, `{"space_id":"s4","asset_id":"`+a1.AssetID+`","top_k":5,
		"rerank":{"strategy":"text_query","profile_id":"rr-mock","query":"cat"}}`)
	if code != 200 {
		t.Fatalf("search %d %v", code, out)
	}
	rr := out["rerank"].(map[string]any)
	set := out["candidate_set"].(map[string]any)
	if rr["status"] != "fallback" || rr["degraded"] != true || rr["error_code"] != "timeout" || set["ranking_source"] != "retrieval" {
		t.Fatalf("fallback not reported: %v", out)
	}
	code, out = do("GET", "/v1/search/sets/"+set["id"].(string), clientTok, "")
	if code != 200 || len(out["candidates"].([]any)) != 1 || len(out["reranks"].([]any)) != 1 {
		t.Fatalf("get set %d %v", code, out)
	}
	code, out = do("GET", "/v1/assets/"+a2.AssetID+"/snapshot", clientTok, "")
	if code != 200 || out["content"].(map[string]any)["caption"].(map[string]any)["text"] != "a cat" {
		t.Fatalf("snapshot %d %v", code, out)
	}
	code, out = do("POST", "/v1/atlas/projections", adminTok, `{"space_id":"s4"}`)
	if code != 200 || out["status"] != "insufficient_data" || len(out["points"].([]any)) != 0 {
		t.Fatalf("atlas %d %v", code, out)
	}
	code, out = do("POST", "/v1/search/text", clientTok, `{"space_id":"s4","query_profile_id":"emb-doc","text":"cat"}`)
	if code != 422 || out["error"].(map[string]any)["code"] != "incompatible_space" {
		t.Fatalf("incompatible %d %v", code, out)
	}
	if code, _ = do("POST", "/v1/review/entities/merge", clientTok, `{"from":"`+a1.AssetID+`","into":"`+a2.AssetID+`"}`); code != http.StatusForbidden {
		t.Fatalf("client merge %d", code)
	}
}
