package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
)

func pngFile(t *testing.T, dir string, w, h int) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y += 7 {
		for x := 0; x < w; x += 5 {
			img.Set(x, y, color.RGBA{uint8(x), uint8(y), 100, 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "fixture.png")
	if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func testLedgerDir(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	pol, err := os.ReadFile(filepath.Join(filepath.Dir(budget.DefaultLedgerScript), "policy.json"))
	if err != nil {
		t.Skip("campaign ledger not available")
	}
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, "policy.json"), pol, 0o600); err != nil {
		t.Fatal(err)
	}
	return d
}

func events(t *testing.T, out string) []map[string]any {
	t.Helper()
	var evs []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("bad line %q", l)
		}
		evs = append(evs, m)
	}
	return evs
}

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDryRunSendsNothingAndReadsNoKey(t *testing.T) {
	dir := t.TempDir()
	img := pngFile(t, dir, 2000, 1000)
	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"-image", img, "-derive", "-key-file", filepath.Join(dir, "missing-key"),
		"-ledger-dir", testLedgerDir(t)}, env(nil), &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	evs := events(t, out.String())
	var probes []string
	for _, e := range evs {
		if e["event"] == "probe" {
			probes = append(probes, e["probe"].(string))
			if e["mode"] != "dry_run" || e["plan"] == nil {
				t.Fatalf("%v", e)
			}
		}
		if e["event"] == "input" {
			tr := e["transfer"].(map[string]any)
			if tr["width"] != float64(1536) || tr["height"] != float64(768) || tr["media_type"] != "image/jpeg" {
				t.Fatalf("derived %v", tr)
			}
		}
	}
	if strings.Join(probes, ",") != "vision,embedding,rerank" {
		t.Fatal(probes)
	}
	if strings.Contains(out.String(), "base64") {
		t.Fatal("image bytes in output")
	}
}

func TestLiveGates(t *testing.T) {
	dir := t.TempDir()
	img := pngFile(t, dir, 100, 100)
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
	}{
		"no env":           {[]string{"-live", "-image", img, "-logical-prefix", "p"}, nil},
		"env false":        {[]string{"-live", "-image", img, "-logical-prefix", "p"}, map[string]string{liveEnv: "1"}},
		"no prefix":        {[]string{"-live", "-image", img}, map[string]string{liveEnv: "true"}},
		"test ledger real": {[]string{"-live", "-image", img, "-logical-prefix", "p", "-ledger-dir", dir}, map[string]string{liveEnv: "true"}},
		"no fixture ref":   {[]string{"-live", "-image", img, "-logical-prefix", "p"}, map[string]string{liveEnv: "true"}},
		"not approved dir": {[]string{"-live", "-image", img, "-logical-prefix", "p", "-fixture-ref", "fx", "-approved-dir", t.TempDir()}, map[string]string{liveEnv: "true"}},
	} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), tc.args, env(tc.env), &out, &errb); code != 2 {
			t.Errorf("%s: exit %d (%s)", name, code, errb.String())
		}
	}
}

func TestLiveAgainstMockUsesLedger(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/chat/completions"):
			content := `{"domain":"general","medium":"illustration","subjects":["object"],"composition":"single_scene","caption":"Colored dots.","tags":["dots"]}`
			c, _ := json.Marshal(content)
			_, _ = io.WriteString(w, `{"id":"gen-1","provider":"Featherless","choices":[{"finish_reason":"stop","message":{"content":`+string(c)+`}}],"usage":{"prompt_tokens":100,"completion_tokens":20,"cost":0.00002,"completion_tokens_details":{"reasoning_tokens":0}}}`)
		case strings.HasSuffix(r.URL.Path, "/embeddings"):
			if bytes.Contains(body, []byte(`"image_url"`)) == false {
				t.Error("embedding probe sent no image")
			}
			v1, v2 := make([]float64, 1536), make([]float64, 1536)
			v1[0], v2[1] = 1, 1
			d, _ := json.Marshal(map[string]any{"id": "embd-1", "data": []any{map[string]any{"index": 0, "embedding": v1}, map[string]any{"index": 1, "embedding": v2}},
				"usage": map[string]any{"prompt_tokens": 300, "cost": 0.0001}})
			_, _ = w.Write(d)
		case strings.HasSuffix(r.URL.Path, "/rerank"):
			if bytes.Contains(body, []byte("data:image")) {
				t.Error("rerank probe sent an image")
			}
			_, _ = io.WriteString(w, `{"id":"gen-r","provider":"Nvidia","results":[{"index":1,"relevance_score":0.9},{"index":0,"relevance_score":0.1},{"index":2,"relevance_score":0.05}],"usage":{"cost":0}}`)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	img := pngFile(t, dir, 300, 200)
	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfg := `connection:
  name: mock
  dialect: openrouter
  target: openrouter
  base_url: ` + srv.URL + `/api/v1
  allow_loopback_http: true
vision:
  model: qwen/qwen4-35b-a3b
  routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
  prices: {prompt_per_m: "0.06", completion_per_m: "0.36"}
embedding:
  model: google/gemini-embedding-2
  dimensions: 1536
  routing: {only: [google-ai-studio], data_collection: deny}
  prices: {prompt_per_m: "0.20", image_per_m: "0.45"}
rerank:
  model: nvidia/nemotron-3.5-rerank-8b:free
  routing: {only: [nvidia]}
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	led := testLedgerDir(t)
	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"-live", "-config", cfgPath, "-image", img, "-logical-prefix", "mock-1",
		"-ledger-dir", led}, env(map[string]string{liveEnv: "true"}), &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d: %s\n%s", code, errb.String(), out.String())
	}
	n := 0
	for _, e := range events(t, out.String()) {
		if e["event"] != "probe" {
			continue
		}
		n++
		if e["ok"] != true {
			t.Fatalf("%v", e)
		}
		l := e["ledger"].(map[string]any)
		if l["reservation_id"] == "" || (e["probe"] != "rerank" && l["settlement"] != "ok") {
			t.Fatalf("ledger %v", l)
		}
		if e["probe"] == "embedding" {
			r := e["result"].(map[string]any)
			if r["actual_dimension"] != float64(1536) || r["dimension_verified"] != true {
				t.Fatalf("%v", r)
			}
		}
	}
	if n != 3 || len(paths) != 3 {
		t.Fatalf("probes %d requests %v", n, paths)
	}
	raw, _ := os.ReadFile(filepath.Join(led, "ledger.jsonl"))
	if c := strings.Count(string(raw), `"type": "reserve"`); c != 3 {
		t.Fatalf("ledger reserves %d", c)
	}
	if strings.Contains(string(raw), "data:") {
		t.Fatal("ledger carries image data")
	}
}

func TestExifOrientationAndStrip(t *testing.T) {
	// Minimal JPEG prefix with an APP1 Exif segment, orientation 6 (II).
	tiff := []byte{'I', 'I', 42, 0, 8, 0, 0, 0, 1, 0, 0x12, 0x01, 3, 0, 1, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0}
	seg := append([]byte("Exif\x00\x00"), tiff...)
	n := len(seg) + 2
	data := append([]byte{0xFF, 0xD8, 0xFF, 0xE1, byte(n >> 8), byte(n)}, seg...)
	data = append(data, 0xFF, 0xD9)
	if jpegOrientation(data) != 6 || !hasEXIF(data) {
		t.Fatal("orientation not parsed")
	}
	src := image.NewRGBA(image.Rect(0, 0, 4, 2))
	if b := orientImage(src, 6).Bounds(); b.Dx() != 2 || b.Dy() != 4 {
		t.Fatal(b)
	}
}
