package providers

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

const testKey = "sk-test-SECRETVALUE-0123456789"

// mock is a scripted provider endpoint that records request bodies.
type mock struct {
	t       *testing.T
	mu      sync.Mutex
	bodies  []map[string]any
	headers []http.Header
	paths   []string
	handle  func(w http.ResponseWriter, r *http.Request, body map[string]any)
}

func (m *mock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(raw, &body)
	m.mu.Lock()
	m.bodies = append(m.bodies, body)
	m.headers = append(m.headers, r.Header.Clone())
	m.paths = append(m.paths, r.URL.Path)
	m.mu.Unlock()
	m.handle(w, r, body)
}

func (m *mock) last() (map[string]any, http.Header, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := len(m.bodies) - 1
	return m.bodies[n], m.headers[n], m.paths[n]
}

func keyFile(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(p, []byte(testKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func newMock(t *testing.T, h func(w http.ResponseWriter, r *http.Request, body map[string]any)) (*mock, Config) {
	t.Helper()
	m := &mock{t: t, handle: h}
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	c := OpenRouterDefaults(keyFile(t))
	c.Connection.BaseURL = srv.URL + "/api/v1"
	c.Connection.AllowLoopbackHTTP = true
	c.Connection.RequestTimeout = 5 * time.Second
	return m, c
}

func build(t *testing.T, c Config) Adapters {
	t.Helper()
	a, err := Build(c)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func testImage(w, h int) provider.Image {
	data := []byte("\x89PNG fake image bytes for transport tests")
	return provider.Image{MediaType: provider.MediaPNG, Data: data, SHA256: sha256.Sum256(data), Width: w, Height: h}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func chatOK(content, finish string) map[string]any {
	return map[string]any{
		"id": "gen-123", "provider": "Featherless", "model": "qwen/qwen4-35b-a3b-20261203",
		"choices": []any{map[string]any{"finish_reason": finish, "message": map[string]any{"role": "assistant", "content": content}}},
		"usage": map[string]any{"prompt_tokens": 1800, "completion_tokens": 120, "total_tokens": 1920, "cost": 0.0001512,
			"completion_tokens_details": map[string]any{"reasoning_tokens": 0}},
	}
}

const goodVision = `{"domain":"acg","medium":"illustration","subjects":["character","landscape"],"composition":"single_scene","caption":"A girl with a red umbrella stands on a hill.","tags":["Red Umbrella","hill ","1girl","https://evil.example/x","rating:explicit","red_umbrella"]}`

func wantClass(t *testing.T, err error, class jobs.FailureClass, code string) *provider.Error {
	t.Helper()
	pe, ok := provider.AsError(err)
	if !ok {
		t.Fatalf("error %v is not a provider error", err)
	}
	if pe.Class != class || (code != "" && pe.Code != code) {
		t.Fatalf("got class %s code %s, want %s %s (%v)", pe.Class, pe.Code, class, code, err)
	}
	if strings.Contains(pe.Error(), testKey) || strings.Contains(pe.Message, testKey) {
		t.Fatal("key leaked into error")
	}
	return pe
}

func TestVisionRequestShapeAndValidation(t *testing.T) {
	m, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		writeJSON(w, 200, chatOK(goodVision, "stop"))
	})
	a := build(t, c)
	res, err := a.Vision.Recognize(context.Background(), provider.VisionRequest{Image: testImage(1536, 1086)})
	if err != nil {
		t.Fatal(err)
	}
	body, hdr, path := m.last()
	if path != "/api/v1/chat/completions" {
		t.Fatalf("path %s", path)
	}
	if hdr.Get("Authorization") != "Bearer "+testKey || hdr.Get("Content-Type") != "application/json" {
		t.Fatal("auth/content-type headers missing")
	}
	if body["model"] != "qwen/qwen4-35b-a3b" || body["stream"] != false || body["max_tokens"] != float64(768) {
		t.Fatalf("body %v", body)
	}
	if r := body["reasoning"].(map[string]any); r["effort"] != "none" {
		t.Fatalf("reasoning %v", r)
	}
	prov := body["provider"].(map[string]any)
	if prov["allow_fallbacks"] != false || prov["zdr"] != true || prov["data_collection"] != "deny" ||
		prov["require_parameters"] != true || len(prov["only"].([]any)) != 1 || prov["only"].([]any)[0] != "featherless" {
		t.Fatalf("routing %v", prov)
	}
	rf := body["response_format"].(map[string]any)
	if rf["type"] != "json_schema" || rf["json_schema"].(map[string]any)["strict"] != true {
		t.Fatalf("response_format %v", rf)
	}
	msgs := body["messages"].([]any)
	parts := msgs[1].(map[string]any)["content"].([]any)
	url := parts[1].(map[string]any)["image_url"].(map[string]any)["url"].(string)
	if !strings.HasPrefix(url, "data:image/png;base64,") {
		t.Fatal("image is not sent as a data URL")
	}
	if res.Classification.Domain != "acg" || res.Caption == "" || res.Info.RequestID != "gen-123" || res.Info.Upstream != "Featherless" {
		t.Fatalf("result %+v", res)
	}
	if res.Info.Usage.Cost != "0.0001512" || res.Info.Usage.PromptTokens != 1800 {
		t.Fatalf("usage %+v", res.Info.Usage)
	}
	// Tags normalized, deduplicated; URL and metatag candidates dropped.
	if strings.Join(res.Tags, ",") != "red_umbrella,hill,1girl" {
		t.Fatalf("tags %v", res.Tags)
	}
}

func TestVisionRejectsInvalidOutput(t *testing.T) {
	cases := map[string]struct {
		content, finish, code string
	}{
		"truncated":     {goodVision, "length", "output_truncated"},
		"refused":       {goodVision, "content_filter", "output_refused"},
		"not json":      {"Sure! here is", "stop", "output_schema_invalid"},
		"extra field":   {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"x","tags":[],"asset_id":"other"}`, "stop", "output_schema_invalid"},
		"missing field": {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"x"}`, "stop", "output_schema_invalid"},
		"wrong type":    {`{"domain":7,"medium":"illustration","subjects":[],"composition":"single_scene","caption":"x","tags":[]}`, "stop", "output_schema_invalid"},
		"null field":    {`{"domain":null,"medium":"illustration","subjects":[],"composition":"single_scene","caption":"x","tags":[]}`, "stop", "output_schema_invalid"},
		"long caption":  {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"` + strings.Repeat("a", 401) + `","tags":[]}`, "stop", "output_schema_invalid"},
		"caption ctrl":  {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"a\u0007b","tags":[]}`, "stop", "output_schema_invalid"},
		"model url":     {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"x","tags":[],"url":"https://evil.example/"}`, "stop", "output_schema_invalid"},
		"empty caption": {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"  ","tags":[]}`, "stop", "output_schema_invalid"},
		"trailing":      {goodVision + `{}`, "stop", "output_schema_invalid"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
				writeJSON(w, 200, chatOK(tc.content, tc.finish))
			})
			_, err := build(t, c).Vision.Recognize(context.Background(), provider.VisionRequest{Image: testImage(800, 600)})
			pe := wantClass(t, err, jobs.ClassInvalidInput, tc.code)
			if pe.Outcome != provider.OutcomeCompleted || pe.Info.Usage.Cost == "" {
				t.Fatalf("billed invalid output must keep usage: %+v", pe)
			}
		})
	}
}

// TestVisionNormalizesDeviantClassification covers realistic outputs of
// upstreams that do not enforce the schema enums (C1 live run 1): the
// classification is normalized with provenance instead of failing the
// paid call.
func TestVisionNormalizesDeviantClassification(t *testing.T) {
	tags := make([]string, 30)
	for i := range tags {
		tags[i] = fmt.Sprintf("tag %d", i)
	}
	tj, _ := json.Marshal(tags)
	cases := map[string]struct {
		content  string
		want     provider.Classification
		fields   []string
		rawField string
		rawValue any
		tags     int
	}{
		"capitalized medium": {`{"domain":"ACG","medium":"Illustration","subjects":["Character"],"composition":"single scene","caption":"A girl.","tags":["hat"]}`,
			provider.Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene"},
			[]string{"composition", "domain", "medium", "subjects"}, "medium", "Illustration", 1},
		"anime domain": {`{"domain":"anime","medium":"illustration","subjects":["character"],"composition":"single_scene","caption":"A girl.","tags":[]}`,
			provider.Classification{Domain: "unknown", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene"},
			[]string{"domain"}, "domain", "anime", 0},
		"human and duplicates": {`{"domain":"acg","medium":"illustration","subjects":["human","character","character","girl"],"composition":"portrait","caption":"A girl.","tags":[]}`,
			provider.Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"other", "character"}, Composition: "unknown"},
			[]string{"composition", "subjects"}, "composition", "portrait", 0},
		"too many tags": {`{"domain":"acg","medium":"illustration","subjects":[],"composition":"single_scene","caption":"A girl.","tags":` + string(tj) + `}`,
			provider.Classification{Domain: "acg", Medium: "illustration", Subjects: []string{}, Composition: "single_scene"},
			[]string{"tags"}, "tags_count", 30, provider.MaxTags},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
				writeJSON(w, 200, chatOK(tc.content, "stop"))
			})
			res, err := build(t, c).Vision.Recognize(context.Background(), provider.VisionRequest{Image: testImage(800, 600)})
			if err != nil {
				t.Fatal(err)
			}
			got := res.Classification
			if got.Domain != tc.want.Domain || got.Medium != tc.want.Medium || got.Composition != tc.want.Composition ||
				!slices.Equal(got.Subjects, tc.want.Subjects) {
				t.Fatalf("classification %+v want %+v", got, tc.want)
			}
			n := res.Normalization
			if n == nil || !slices.Equal(n.Fields, tc.fields) || n.Raw[tc.rawField] != tc.rawValue {
				t.Fatalf("normalization %+v", n)
			}
			if len(res.Tags) != tc.tags {
				t.Fatalf("tags %v", res.Tags)
			}
		})
	}
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		writeJSON(w, 200, chatOK(goodVision, "stop"))
	})
	if res, err := build(t, c).Vision.Recognize(context.Background(), provider.VisionRequest{Image: testImage(800, 600)}); err != nil || res.Normalization != nil {
		t.Fatalf("exact output must carry no normalization: %+v %v", res.Normalization, err)
	}
}

func TestVisionRefusesOversizeOrTamperedImage(t *testing.T) {
	calls := 0
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) { calls++ })
	a := build(t, c)
	_, err := a.Vision.Recognize(context.Background(), provider.VisionRequest{Image: testImage(4096, 2900)})
	wantClass(t, err, jobs.ClassInvalidInput, "image_not_transferable")
	im := testImage(100, 100)
	im.Data = append([]byte(nil), im.Data...)
	im.Data[0] ^= 1
	_, err = a.Vision.Recognize(context.Background(), provider.VisionRequest{Image: im})
	wantClass(t, err, jobs.ClassInvalidInput, "image_not_transferable")
	if calls != 0 {
		t.Fatal("invalid image reached the provider")
	}
}

func TestHTTPStatusClassification(t *testing.T) {
	cases := []struct {
		status  int
		body    string
		class   jobs.FailureClass
		code    string
		outcome provider.Outcome
	}{
		{401, `{"error":{"message":"bad key ` + testKey + `"}}`, jobs.ClassBlockedAuthPaymentConfig, "auth_failed", provider.OutcomeRejected},
		{402, `{"error":{"message":"Insufficient credits"}}`, jobs.ClassBlockedAuthPaymentConfig, "payment_required", provider.OutcomeRejected},
		{403, `{"error":{"message":"moderation"}}`, jobs.ClassBlockedAuthPaymentConfig, "forbidden", provider.OutcomeRejected},
		{404, `{"error":{"message":"No endpoints found that support image input"}}`, jobs.ClassUnsupportedCapability, "capability_unsupported", provider.OutcomeRejected},
		{404, `{"error":{"message":"No endpoints found matching your data policy"}}`, jobs.ClassBlockedAuthPaymentConfig, "no_endpoint", provider.OutcomeRejected},
		{400, `{"error":{"message":"model does not support dimensions parameter"}}`, jobs.ClassUnsupportedCapability, "capability_unsupported", provider.OutcomeRejected},
		{400, `{"error":{"message":"invalid json"}}`, jobs.ClassInvalidInput, "request_rejected", provider.OutcomeRejected},
		{413, ``, jobs.ClassInvalidInput, "payload_too_large", provider.OutcomeRejected},
		{429, `{"error":{"message":"rate limited"}}`, jobs.ClassTransient, "rate_limited", provider.OutcomeRejected},
		{500, ``, jobs.ClassTransient, "upstream_unavailable", provider.OutcomeRejected},
		{502, ``, jobs.ClassTransient, "upstream_unavailable", provider.OutcomeRejected},
		{503, ``, jobs.ClassTransient, "upstream_unavailable", provider.OutcomeRejected},
		{504, ``, jobs.ClassTransient, "upstream_timeout", provider.OutcomeUnknown},
		{524, ``, jobs.ClassTransient, "upstream_timeout", provider.OutcomeUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.code+"_"+http.StatusText(tc.status), func(t *testing.T) {
			_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			_, err := build(t, c).Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
			pe := wantClass(t, err, tc.class, tc.code)
			if pe.Outcome != tc.outcome || pe.HTTPStatus != tc.status {
				t.Fatalf("outcome %s status %d", pe.Outcome, pe.HTTPStatus)
			}
			if tc.class == jobs.ClassTransient && pe.RetryAfter != 7*time.Second {
				t.Fatalf("retry-after %s", pe.RetryAfter)
			}
			if pe.Retryable() != (tc.class == jobs.ClassTransient) {
				t.Fatal("retryable mismatch")
			}
		})
	}
}

func TestRetryAfterCapAndDate(t *testing.T) {
	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	if d := parseRetryAfter("999999", now); d != MaxRetryAfter {
		t.Fatal(d)
	}
	if d := parseRetryAfter(now.Add(90*time.Second).Format(http.TimeFormat), now); d != 90*time.Second {
		t.Fatal(d)
	}
	if d := parseRetryAfter("garbage", now); d != 0 {
		t.Fatal(d)
	}
}

func TestRedirectRefused(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("redirect target was contacted")
	}))
	defer other.Close()
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusTemporaryRedirect)
	})
	_, err := build(t, c).Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	wantClass(t, err, jobs.ClassBlockedAuthPaymentConfig, "redirect_refused")
}

func TestResponseSizeLimit(t *testing.T) {
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		w.WriteHeader(200)
		_, _ = io.WriteString(w, strings.Repeat("x", 4096))
	})
	c.Connection.MaxResponseBytes = 1024
	_, err := build(t, c).Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	pe := wantClass(t, err, jobs.ClassInvalidInput, "response_too_large")
	if pe.Outcome != provider.OutcomeUnknown {
		t.Fatal("oversize billed response must be unknown")
	}
}

func TestTimeoutAfterSendIsUnknown(t *testing.T) {
	release := make(chan struct{})
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) { <-release })
	defer close(release)
	c.Connection.RequestTimeout = 200 * time.Millisecond
	_, err := build(t, c).Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	pe := wantClass(t, err, jobs.ClassTransient, "timeout")
	if pe.Outcome != provider.OutcomeUnknown {
		t.Fatalf("outcome %s", pe.Outcome)
	}
}

func TestDialFailureIsNotSent(t *testing.T) {
	c := OpenRouterDefaults(keyFile(t))
	c.Connection.BaseURL = "http://127.0.0.1:1/api/v1"
	c.Connection.AllowLoopbackHTTP = true
	_, err := build(t, c).Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	pe := wantClass(t, err, jobs.ClassTransient, "network_error")
	if pe.Outcome != provider.OutcomeNotSent {
		t.Fatalf("outcome %s", pe.Outcome)
	}
}

func TestTLSWithCustomCA(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": []float64{0.1, 0, 0.2}}},
			"usage": map[string]any{"prompt_tokens": 3, "cost": 0}})
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	conn := Connection{Name: "vllm-local", Dialect: DialectOpenAICompatible, Target: "vllm", BaseURL: srv.URL + "/v1",
		Capabilities: []Capability{CapEmbeddingText}}
	// Without the CA: verification fails, nothing sent.
	cl, err := NewClient(conn)
	if err != nil {
		t.Fatal(err)
	}
	e, err := NewEmbeddings(cl, EmbeddingConfig{Model: "local/embed"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	wantClass(t, err, jobs.ClassBlockedAuthPaymentConfig, "tls_failed")
	// With the CA.
	conn.TLS.CAFile = ca
	cl, err = NewClient(conn)
	if err != nil {
		t.Fatal(err)
	}
	e, _ = NewEmbeddings(cl, EmbeddingConfig{Model: "local/embed"})
	res, err := e.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	if err != nil || res.Dimension != 3 {
		t.Fatalf("%v %+v", err, res)
	}
}

func TestOpenAICompatibleSendsNoRouting(t *testing.T) {
	m, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": []float64{1, 2}}}})
	})
	conn := c.Connection
	conn.Name, conn.Dialect, conn.Target, conn.APIKeyFile = "ollama", DialectOpenAICompatible, "ollama", ""
	conn.BaseURL = strings.Replace(conn.BaseURL, "/api/v1", "/v1", 1)
	conn.Capabilities = nil // target defaults: vision + embedding.text
	cl, err := NewClient(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewEmbeddings(cl, EmbeddingConfig{Model: "nomic-embed-text", Routing: Routing{Only: []string{"x"}}}); err == nil {
		t.Fatal("routing on a dialect that cannot enforce it was accepted")
	}
	e, err := NewEmbeddings(cl, EmbeddingConfig{Model: "nomic-embed-text"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}}); err != nil {
		t.Fatal(err)
	}
	body, hdr, path := m.last()
	if _, ok := body["provider"]; ok || hdr.Get("Authorization") != "" || path != "/v1/embeddings" {
		t.Fatalf("body %v auth %q path %s", body, hdr.Get("Authorization"), path)
	}
	// Image embedding is not declared for ollama: refused locally.
	im := testImage(64, 64)
	_, err = e.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Image: &im}}})
	wantClass(t, err, jobs.ClassUnsupportedCapability, "modality_unsupported")
	if _, err := NewRerank(cl, RerankConfig{Model: "r"}); err == nil {
		t.Fatal("rerank on a connection without the capability was accepted")
	}
}

func TestEmbeddingShapesAndValidation(t *testing.T) {
	vec := func(n int, v float64) []float64 {
		out := make([]float64, n)
		for i := range out {
			out[i] = v
		}
		out[0] = 0 // individual zero components are fine
		return out
	}
	var reply func(body map[string]any) (int, any)
	m, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		st, v := reply(body)
		writeJSON(w, st, v)
	})
	a := build(t, c)
	im := testImage(1536, 1086)
	ok := func(n int) map[string]any {
		data := make([]any, n)
		for i := range data {
			data[i] = map[string]any{"object": "embedding", "index": n - 1 - i, "embedding": vec(1536, float64(i+1)/10)}
		}
		return map[string]any{"id": "embd-1", "data": data, "usage": map[string]any{"prompt_tokens": 1032, "cost": "0.0004644",
			"prompt_tokens_details": map[string]any{"image_tokens": 1032, "text_tokens": 0}}}
	}
	reply = func(map[string]any) (int, any) { return 200, ok(3) }
	items := []provider.EmbedItem{{Image: &im}, {Text: "a red umbrella", Image: &im}, {Text: "query"}}
	res, err := a.Embedding.Embed(context.Background(), provider.EmbedRequest{Items: items})
	if err != nil {
		t.Fatal(err)
	}
	if res.Dimension != 1536 || len(res.Vectors) != 3 || res.Info.Usage.ImageTokens != 1032 || res.Info.Usage.Cost != "0.0004644" {
		t.Fatalf("%+v", res.Info)
	}
	// Index mapping: data[0] had index 2 and value 0.1.
	if res.Vectors[2][1] != float32(0.1) || res.Vectors[0][1] != float32(0.3) {
		t.Fatal("vectors not mapped by index")
	}
	body, _, path := m.last()
	if path != "/api/v1/embeddings" || body["dimensions"] != float64(1536) || body["encoding_format"] != "float" {
		t.Fatalf("body %v", body)
	}
	prov := body["provider"].(map[string]any)
	if prov["only"].([]any)[0] != "google-ai-studio" || prov["allow_fallbacks"] != false || prov["zdr"] != nil || prov["data_collection"] != "deny" {
		t.Fatalf("routing %v", prov)
	}
	if _, ok := prov["require_parameters"]; ok {
		t.Fatal("require_parameters must be omitted for embeddings")
	}
	in := body["input"].([]any)
	mixed := in[1].(map[string]any)["content"].([]any)
	if len(mixed) != 2 || mixed[0].(map[string]any)["type"] != "text" || mixed[1].(map[string]any)["type"] != "image_url" {
		t.Fatalf("mixed item %v", mixed)
	}
	// Text-only batches use the plain string form.
	reply = func(map[string]any) (int, any) { return 200, ok(2) }
	if _, err := a.Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "a"}, {Text: "b"}}}); err != nil {
		t.Fatal(err)
	}
	body, _, _ = m.last()
	if s, ok := body["input"].([]any); !ok || s[0] != "a" {
		t.Fatalf("text input %v", body["input"])
	}

	bad := map[string]struct {
		reply func(map[string]any) (int, any)
		class jobs.FailureClass
		code  string
	}{
		"dimension 3072": {func(map[string]any) (int, any) {
			return 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": vec(3072, 0.1)}}, "usage": map[string]any{"cost": 0.001}}
		}, jobs.ClassUnsupportedCapability, "dimension_unsupported"},
		"zero vector": {func(map[string]any) (int, any) {
			return 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": vec(1536, 0)}}}
		}, jobs.ClassInvalidInput, "invalid_vector"},
		"count": {func(map[string]any) (int, any) { return 200, ok(2) }, jobs.ClassInvalidInput, "embedding_count_mismatch"},
		"nan": {func(map[string]any) (int, any) {
			return 200, json.RawMessage(`{"data":[{"index":0,"embedding":[1,"NaN"]}]}`)
		}, jobs.ClassInvalidInput, "invalid_vector"},
		"overflow": {func(map[string]any) (int, any) {
			return 200, json.RawMessage(`{"data":[{"index":0,"embedding":[1,1e300]}]}`)
		}, jobs.ClassInvalidInput, "invalid_vector"},
		"dup index": {func(map[string]any) (int, any) {
			return 200, map[string]any{"data": []any{map[string]any{"index": 0, "embedding": vec(1536, 1)}, map[string]any{"index": 0, "embedding": vec(1536, 1)}}}
		}, jobs.ClassInvalidInput, "embedding_index_invalid"},
	}
	for name, tc := range bad {
		t.Run(name, func(t *testing.T) {
			reply = tc.reply
			n := 1
			if name == "dup index" {
				n = 2
			}
			items := make([]provider.EmbedItem, n)
			for i := range items {
				items[i] = provider.EmbedItem{Image: &im}
			}
			_, err := a.Embedding.Embed(context.Background(), provider.EmbedRequest{Items: items})
			wantClass(t, err, tc.class, tc.code)
		})
	}
}

func TestRerankTextOnlyAndMapping(t *testing.T) {
	var reply any
	m, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) { writeJSON(w, 200, reply) })
	a := build(t, c)
	req := provider.RerankRequest{
		Query:      provider.RerankQuery{Text: "girl with umbrella", Origin: provider.QueryCaptionAssisted, CaptionRef: "obs-1"},
		Candidates: []provider.RerankCandidate{{ID: "asset-a", Text: "a cat"}, {ID: "asset-b", Text: "girl, red umbrella"}, {ID: "asset-c", Text: "a hill"}},
		TopN:       2,
	}
	reply = map[string]any{"id": "gen-rerank-1", "provider": "Nvidia", "results": []any{
		map[string]any{"index": 2, "relevance_score": 0.2}, map[string]any{"index": 1, "relevance_score": 0.98, "document": map[string]any{"text": "echo"}}},
		"usage": map[string]any{"search_units": 1, "cost": 0}}
	res, err := a.Rerank.Rerank(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.Origin != provider.QueryCaptionAssisted || res.CaptionRef != "obs-1" || res.ScoreDirection != provider.ScoreHigherIsMoreRelevant {
		t.Fatalf("%+v", res)
	}
	if res.Ranked[0].CandidateID != "asset-b" || res.Ranked[0].Rank != 1 || res.Ranked[1].CandidateID != "asset-c" || res.Ranked[1].Index != 2 {
		t.Fatalf("ranked %+v", res.Ranked)
	}
	body, _, path := m.last()
	if path != "/api/v1/rerank" || body["top_n"] != float64(2) || body["query"] != "girl with umbrella" {
		t.Fatalf("body %v", body)
	}
	for _, d := range body["documents"].([]any) {
		if _, ok := d.(string); !ok {
			t.Fatal("rerank document is not plain text")
		}
	}
	prov := body["provider"].(map[string]any)
	if prov["only"].([]any)[0] != "nvidia" || prov["allow_fallbacks"] != false || prov["zdr"] != nil {
		t.Fatalf("routing %v", prov)
	}
	raw, _ := json.Marshal(body)
	if strings.Contains(string(raw), "data:image") || strings.Contains(string(raw), `"image"`) {
		t.Fatal("rerank request contains an image")
	}

	for name, r := range map[string]any{
		"dup":   map[string]any{"results": []any{map[string]any{"index": 1, "relevance_score": 1}, map[string]any{"index": 1, "relevance_score": 0.5}}},
		"range": map[string]any{"results": []any{map[string]any{"index": 3, "relevance_score": 1}, map[string]any{"index": 1, "relevance_score": 0.5}}},
		"count": map[string]any{"results": []any{map[string]any{"index": 1, "relevance_score": 1}}},
		"score": map[string]any{"results": []any{map[string]any{"index": 0, "relevance_score": "Infinity"}, map[string]any{"index": 1, "relevance_score": 0.5}}},
	} {
		t.Run(name, func(t *testing.T) {
			reply = r
			_, err := a.Rerank.Rerank(context.Background(), req)
			wantClass(t, err, jobs.ClassInvalidInput, "")
		})
	}

	// Request validation: caption-assisted needs provenance, text has none.
	for name, bad := range map[string]provider.RerankRequest{
		"no caption ref": {Query: provider.RerankQuery{Text: "q", Origin: provider.QueryCaptionAssisted}, Candidates: req.Candidates, TopN: 1},
		"text with ref":  {Query: provider.RerankQuery{Text: "q", Origin: provider.QueryText, CaptionRef: "x"}, Candidates: req.Candidates, TopN: 1},
		"dup ids":        {Query: provider.RerankQuery{Text: "q", Origin: provider.QueryText}, Candidates: []provider.RerankCandidate{{ID: "a", Text: "x"}, {ID: "a", Text: "y"}}, TopN: 1},
		"top_n":          {Query: provider.RerankQuery{Text: "q", Origin: provider.QueryText}, Candidates: req.Candidates, TopN: 4},
		"no origin":      {Query: provider.RerankQuery{Text: "q"}, Candidates: req.Candidates, TopN: 1},
	} {
		if _, err := a.Rerank.Rerank(context.Background(), bad); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestConnectionValidation(t *testing.T) {
	base := OpenRouterDefaults("/run/secrets/openrouter_key").Connection
	for name, mut := range map[string]func(*Connection){
		"http remote":       func(c *Connection) { c.BaseURL = "http://openrouter.ai/api/v1" },
		"http loopback off": func(c *Connection) { c.BaseURL = "http://127.0.0.1:9/v1" },
		"userinfo":          func(c *Connection) { c.BaseURL = "https://u:p@openrouter.ai/api/v1" },
		"query":             func(c *Connection) { c.BaseURL = "https://openrouter.ai/api/v1?x=1" },
		"auth header":       func(c *Connection) { c.Headers = map[string]string{"Authorization": "x"} },
		"host header":       func(c *Connection) { c.Headers = map[string]string{"Host": "evil"} },
		"proxy header":      func(c *Connection) { c.Headers = map[string]string{"Proxy-Foo": "x"} },
		"crlf header":       func(c *Connection) { c.Headers = map[string]string{"X-Title": "a\r\nb"} },
		"abs path":          func(c *Connection) { c.Paths.Chat = "/chat/completions" },
		"dotdot path":       func(c *Connection) { c.Paths.Chat = "../x" },
		"proxy creds":       func(c *Connection) { c.ProxyURL = "http://u:p@proxy:3128" },
		"bad dialect":       func(c *Connection) { c.Dialect = "anthropic" },
		"openrouter compat": func(c *Connection) { c.Dialect = DialectOpenAICompatible },
		"cert without key":  func(c *Connection) { c.TLS.CertFile = "x" },
		"remote no key":     func(c *Connection) { c.APIKeyFile = "" },
		"remote https no key proxy": func(c *Connection) {
			c.APIKeyFile, c.ProxyURL = "", "http://127.0.0.1:3128"
		},
	} {
		c := base
		mut(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	ok := base
	ok.Headers = map[string]string{"X-Title": "booeluo", "HTTP-Referer": "https://example.invalid"}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	// No duplicated version segment.
	dup := base
	dup.Paths.Embeddings = "v1/embeddings"
	if _, err := dup.withDefaults().endpoint(dup.Paths.Embeddings); err == nil {
		t.Fatal("duplicated /v1 accepted")
	}
	if ep, err := base.withDefaults().endpoint("embeddings"); err != nil || ep != "https://openrouter.ai/api/v1/embeddings" {
		t.Fatal(ep, err)
	}
	// Only a loopback endpoint may be unauthenticated.
	lo := base
	lo.APIKeyFile, lo.BaseURL, lo.AllowLoopbackHTTP = "", "http://127.0.0.1:9/api/v1", true
	if err := lo.Validate(); err != nil {
		t.Fatalf("loopback without key: %v", err)
	}
	// A plan-only client needs no key and never sends.
	po, err := BuildPlanOnly(OpenRouterDefaults(""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := po.Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}}); err == nil {
		t.Fatal("plan-only client sent a request")
	} else {
		wantClass(t, err, jobs.ClassBlockedAuthPaymentConfig, "plan_only_client")
	}
	// OpenRouter routing must be restricted.
	c := OpenRouterDefaults(keyFile(t))
	c.Vision.Routing.Only = nil
	if _, err := Build(c); err == nil {
		t.Fatal("unrestricted openrouter routing accepted")
	}
}

func TestKeyFileNeverLeaks(t *testing.T) {
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) {
		writeJSON(w, 401, map[string]any{"error": map[string]any{"message": "key " + testKey + " is invalid"}})
	})
	a := build(t, c)
	_, err := a.Embedding.Embed(context.Background(), provider.EmbedRequest{Items: []provider.EmbedItem{{Text: "q"}}})
	wantClass(t, err, jobs.ClassBlockedAuthPaymentConfig, "auth_failed")
	if strings.Contains(err.Error(), testKey) {
		t.Fatal("key leaked")
	}
	// Missing key file: construction error names the setting only.
	c.Connection.APIKeyFile = filepath.Join(t.TempDir(), "missing")
	if _, err := Build(c); err == nil || strings.Contains(err.Error(), testKey) {
		t.Fatalf("missing key file: %v", err)
	}
}

func TestNormalizeUSD(t *testing.T) {
	for in, want := range map[string]string{"0": "0", "0.0001512": "0.0001512", "1.5e-4": "0.00015", "2": "2", "0.000000000": "0"} {
		if got, err := NormalizeUSD(in); err != nil || got != want {
			t.Errorf("%s -> %q %v", in, got, err)
		}
	}
	for _, in := range []string{"-1", "abc", "NaN", "1e9"} {
		if _, err := NormalizeUSD(in); err == nil {
			t.Errorf("%s accepted", in)
		}
	}
}

func TestEstimates(t *testing.T) {
	a := build(t, func() Config { _, c := newMock(t, nil); return c }())
	// 1536x1086: 48*34=1632 image tokens + 900 prompt; 768 output.
	if got := a.Vision.Estimate(1536, 1086); got != "0.00042840" && got != "0.0004284" {
		t.Fatal(got)
	}
	im := testImage(1536, 1086)
	if got := a.Embedding.Estimate([]provider.EmbedItem{{Image: &im}}); got != "0.0004644" {
		t.Fatal(got)
	}
	_ = errors.New
}

// Regression (live c1-smoke, request ebef9e32): a reranker that does not
// answer before the caller's deadline is a timeout with its elapsed time,
// not a "canceled" request with duration 0.
func TestCallerDeadlineIsTimeoutWithDuration(t *testing.T) {
	release := make(chan struct{})
	_, c := newMock(t, func(w http.ResponseWriter, r *http.Request, body map[string]any) { <-release })
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req := provider.RerankRequest{Query: provider.RerankQuery{Text: "girl", Origin: provider.QueryText},
		Candidates: []provider.RerankCandidate{{ID: "asset-a", Text: "a girl"}}, TopN: 1}
	_, err := build(t, c).Rerank.Rerank(ctx, req)
	pe := wantClass(t, err, jobs.ClassTransient, "timeout")
	if pe.Outcome != provider.OutcomeUnknown {
		t.Fatalf("outcome %s", pe.Outcome)
	}
	if pe.Info.Duration < 250*time.Millisecond {
		t.Fatalf("duration %v, want the elapsed time", pe.Info.Duration)
	}

	cctx, ccancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, ccancel)
	_, err = build(t, c).Rerank.Rerank(cctx, req)
	wantClass(t, err, jobs.ClassTransient, "canceled")
}

// A paid reranker carries a real estimate (it used to be a fixed "0"),
// and the original free profile keeps exactly its params (profiles are
// immutable: a changed param set would conflict with the seeded profile).
func TestRerankEstimateAndStableParams(t *testing.T) {
	_, c := newMock(t, nil)
	def := build(t, c).Rerank
	if got := def.Params(); len(got) != 2 || got["documents"] != "text_only" {
		t.Fatalf("default rerank params changed: %v", got)
	}
	req := provider.RerankRequest{Query: provider.RerankQuery{Text: "girl", Origin: provider.QueryText},
		Candidates: []provider.RerankCandidate{{ID: "a", Text: "a girl with a hood"}, {ID: "b", Text: "winter"}}, TopN: 2}
	if got := def.Estimate(req); got != "0" {
		t.Fatalf("free estimate %s", got)
	}
	c.Rerank = QwenZDRRerank()
	q := build(t, c).Rerank
	// 4 + 18 + 6 = 28 bytes at $0.20/M.
	if got := q.Estimate(req); got != "0.0000056" {
		t.Fatalf("qwen estimate %s", got)
	}
	if p := q.Params(); p["routing_zdr"] != true || p["routing_data_collection"] != "deny" {
		t.Fatalf("qwen params %v", p)
	}
	c.Rerank.Prices = Prices{RequestUSD: "0.0022"}
	if got := build(t, c).Rerank.Estimate(req); got != "0.0022" {
		t.Fatalf("per-request estimate %s", got)
	}
	c.Rerank.ID = "Bad ID!"
	if _, err := Build(c); err == nil {
		t.Fatal("invalid rerank id accepted")
	}
}
