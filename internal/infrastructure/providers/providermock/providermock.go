// Package providermock is a deterministic, local OpenRouter-shaped mock
// (chat/completions with the vision, region detection and ACG comparison
// JSON schemas, embeddings, rerank) for
// tests and the C1 mock smoke. It never forwards anything; requests are
// counted per endpoint and the bearer key is only compared, never logged.
//
// Every embedding (image, text or mixed) is the same unit vector, so a
// text query finds every embedded image (cosine distance 0): the mock
// proves wiring and bookkeeping, not relevance.
package providermock

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Counts are the requests served per endpoint.
type Counts struct {
	Chat, Embeddings, Rerank, Rejected int
	// Detect and Compare count the chat requests answered with the
	// region detection and comparison schemas (included in Chat).
	Detect, Compare int
	// ImageParts counts image items received (vision + embeddings).
	ImageParts int
	// RerankImageParts counts image items received by rerank (must stay 0).
	RerankImageParts int
}

// Server is the mock handler.
type Server struct {
	// Key, when set, must be the bearer token.
	Key string
	// Dimension of returned vectors (default 1536).
	Dimension int
	// Caption and Tags of the vision answer.
	Caption string
	Tags    []string
	// RerankDelay holds every rerank answer this long (or until the
	// client gives up), to exercise the bounded optional rerank.
	RerankDelay time.Duration

	mu sync.Mutex
	c  Counts
}

// Snapshot returns the counters.
func (s *Server) Snapshot() Counts {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c
}

func (s *Server) count(f func(*Counts)) {
	s.mu.Lock()
	f(&s.c)
	s.mu.Unlock()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		writeJSON(w, 200, map[string]any{"ok": true, "counts": s.Snapshot()})
		return
	}
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"error": map[string]any{"message": "method not allowed"}})
		return
	}
	if s.Key != "" {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.Key)) != 1 {
			s.count(func(c *Counts) { c.Rejected++ })
			writeJSON(w, 401, map[string]any{"error": map[string]any{"code": 401, "message": "No auth credentials found"}})
			return
		}
	}
	var body map[string]any
	if err := json.NewDecoder(io.LimitReader(r.Body, 32<<20)).Decode(&body); err != nil {
		writeJSON(w, 400, map[string]any{"error": map[string]any{"message": "invalid json"}})
		return
	}
	switch {
	case strings.HasSuffix(r.URL.Path, "/chat/completions"):
		s.chat(w, body)
	case strings.HasSuffix(r.URL.Path, "/embeddings"):
		s.embeddings(w, body)
	case strings.HasSuffix(r.URL.Path, "/rerank"):
		if s.RerankDelay > 0 {
			select {
			case <-time.After(s.RerankDelay):
			case <-r.Context().Done():
				s.count(func(c *Counts) { c.Rerank++ })
				return
			}
		}
		s.rerank(w, body)
	default:
		writeJSON(w, 404, map[string]any{"error": map[string]any{"message": "no endpoint"}})
	}
}

func countImages(v any) int {
	n := 0
	switch x := v.(type) {
	case map[string]any:
		if x["type"] == "image_url" {
			n++
		}
		for _, e := range x {
			n += countImages(e)
		}
	case []any:
		for _, e := range x {
			n += countImages(e)
		}
	}
	return n
}

// schemaName returns response_format.json_schema.name ("" when absent).
func schemaName(body map[string]any) string {
	rf, _ := body["response_format"].(map[string]any)
	js, _ := rf["json_schema"].(map[string]any)
	n, _ := js["name"].(string)
	return n
}

// Fixed structured answers of the S4 schemas (valid for the adapters'
// validation; boxes are on the 0..1000 normalized scale).
const (
	detectAnswer  = `{"regions":[{"label":"character","box":[100,100,700,950]},{"label":"face","box":[250,150,450,400]}]}`
	compareAnswer = `{"real_person":false,"character":{"verdict":"likely_same","confidence":0.7},"work":{"verdict":"inconclusive","confidence":0.4},` +
		`"evidence":[{"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"mock: same hair"}]}`
)

func (s *Server) chat(w http.ResponseWriter, body map[string]any) {
	imgs := countImages(body["messages"])
	name := schemaName(body)
	s.count(func(c *Counts) {
		c.Chat++
		c.ImageParts += imgs
		switch name {
		case "region_detect_v1":
			c.Detect++
		case "acg_compare_v1":
			c.Compare++
		}
	})
	switch name {
	case "region_detect_v1":
		s.chatAnswer(w, body, "gen-mock-detect", detectAnswer)
		return
	case "acg_compare_v1":
		s.chatAnswer(w, body, "gen-mock-compare", compareAnswer)
		return
	}
	caption := s.Caption
	if caption == "" {
		caption = "A synthetic test image with a red square on a blue background."
	}
	tags := s.Tags
	if tags == nil {
		tags = []string{"red_square", "blue_background", "synthetic"}
	}
	// The classification deviates from the schema enums the way real
	// upstreams do (C1 live run 1: enums are not enforced), so the e2e
	// smoke exercises the adapter's tolerant normalization.
	result := map[string]any{"domain": "general", "medium": "Illustration", "subjects": []string{"object", "Object", "geometric shape"},
		"composition": "single_scene", "caption": caption, "tags": tags}
	if name == "vision_v2" || name == "vision_v3" {
		// Deterministic fixture, not an actual visual classification.
		u := provider.ImageUnderstanding{ContentKind: "abstract", RealPersonCount: provider.CountNone,
			FictionalCharacterCount: provider.CountNone, Impressions: []provider.ImageImpression{}}
		for _, dimension := range provider.UnderstandingDimensions {
			f := provider.FeatureFacet{Dimension: dimension, State: "not_applicable", Tags: []string{}}
			switch dimension {
			case "objects":
				f.State, f.Tags = "present", []string{"red_square"}
			case "color_lighting":
				f.State, f.Tags = "present", []string{"blue_background"}
			case "text":
				f.State = "absent"
			}
			u.Facets = append(u.Facets, f)
		}
		result["understanding"] = u
	}
	if name == "vision_v3" {
		s := provider.LocalSubject{ID: "s1", Kind: "object", Box: []int{250, 250, 750, 750}}
		for _, dim := range provider.SubjectDimensions {
			f := provider.FeatureFacet{Dimension: dim, State: "not_applicable", Tags: []string{}}
			if dim == "appearance" {
				f.State, f.Tags = "present", []string{"red_square"}
			}
			s.Facets = append(s.Facets, f)
		}
		result["subject_analysis"] = provider.SubjectAnalysis{Coverage: "visible", Subjects: []provider.LocalSubject{s}, Relations: []provider.SubjectRelation{}}
	}
	out, _ := json.Marshal(result)
	s.chatAnswer(w, body, "gen-mock-vision", string(out))
}

func (s *Server) chatAnswer(w http.ResponseWriter, body map[string]any, id, content string) {
	writeJSON(w, 200, map[string]any{"id": id, "model": body["model"], "provider": "MockFeatherless",
		"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": content}}},
		"usage": map[string]any{"prompt_tokens": 1200, "completion_tokens": 80, "total_tokens": 1280, "cost": 0.000101,
			"completion_tokens_details": map[string]any{"reasoning_tokens": 0}}})
}

func (s *Server) embeddings(w http.ResponseWriter, body map[string]any) {
	in, _ := body["input"].([]any)
	if in == nil {
		if str, ok := body["input"].(string); ok {
			in = []any{str}
		}
	}
	imgs := countImages(in)
	s.count(func(c *Counts) { c.Embeddings++; c.ImageParts += imgs })
	dim := s.Dimension
	if dim == 0 {
		dim = 1536
		if d, ok := body["dimensions"].(float64); ok && d > 0 && d <= 4096 {
			dim = int(d)
		}
	}
	vec := make([]float64, dim)
	for i := range vec {
		vec[i] = 1 / math.Sqrt(float64(dim))
	}
	data := make([]any, len(in))
	for i := range in {
		data[i] = map[string]any{"object": "embedding", "index": i, "embedding": vec}
	}
	writeJSON(w, 200, map[string]any{"id": "gen-mock-embed", "model": body["model"], "object": "list", "data": data,
		"usage": map[string]any{"prompt_tokens": 258 * max(imgs, 1), "total_tokens": 258 * max(imgs, 1), "cost": 0.0000516}})
}

func (s *Server) rerank(w http.ResponseWriter, body map[string]any) {
	docs, _ := body["documents"].([]any)
	imgs := countImages(docs)
	s.count(func(c *Counts) { c.Rerank++; c.RerankImageParts += imgs })
	n := len(docs)
	top := n
	if t, ok := body["top_n"].(float64); ok && int(t) < n {
		top = int(t)
	}
	res := make([]any, 0, top)
	for i := 0; i < top; i++ {
		res = append(res, map[string]any{"index": i, "relevance_score": 1.0 - float64(i)*0.1})
	}
	writeJSON(w, 200, map[string]any{"id": "gen-mock-rerank", "model": body["model"], "provider": "MockNvidia", "results": res,
		"usage": map[string]any{"search_units": 1, "cost": 0}})
}
