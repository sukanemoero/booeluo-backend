package providers

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/regions"
)

func s4Chat(cfg Config) ChatJSONConfig {
	return ChatJSONConfig{Model: cfg.Vision.Model, Routing: cfg.Vision.Routing, Prices: cfg.Vision.Prices}
}

func newDetector(t *testing.T, content string, finish string) (*mock, *VLMDetector) {
	t.Helper()
	m, cfg := newMock(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		writeJSON(w, 200, chatOK(content, finish))
	})
	d, err := NewVLMDetector(build(t, cfg).Client, VLMDetectorConfig{ChatJSONConfig: s4Chat(cfg), ID: "or-qwen4-detect-v1", MaxRegions: 4})
	if err != nil {
		t.Fatal(err)
	}
	return m, d
}

func detectReq(w, h int) regions.DetectRequest {
	im := testImage(w, h)
	return regions.DetectRequest{Input: content.Transform{SourceWidth: w * 2, SourceHeight: h * 2, ExifOrientation: 1,
		OutputWidth: w, OutputHeight: h}, Image: &im}
}

func TestVLMDetectorRequestAndMapping(t *testing.T) {
	m, d := newDetector(t, `{"regions":[{"label":"face","box":[100,200,300,500]},{"label":"character","box":[0,0,1000,1000]}]}`, "stop")
	res, err := d.Detect(context.Background(), detectReq(800, 600))
	if err != nil {
		t.Fatal(err)
	}
	body, _, path := m.last()
	if !strings.HasSuffix(path, "/chat/completions") || body["stream"] != false {
		t.Fatalf("path %s body %v", path, body["stream"])
	}
	rf := body["response_format"].(map[string]any)["json_schema"].(map[string]any)
	if rf["strict"] != true || rf["name"] != "region_detect_v1" {
		t.Fatalf("schema %v", rf)
	}
	items := rf["schema"].(map[string]any)["properties"].(map[string]any)["regions"].(map[string]any)
	if items["maxItems"].(float64) != 4 {
		t.Fatalf("maxItems %v", items["maxItems"])
	}
	if body["reasoning"].(map[string]any)["effort"] != "none" || body["provider"] == nil {
		t.Fatal("reasoning/routing missing")
	}
	msgs := body["messages"].([]any)
	parts := msgs[1].(map[string]any)["content"].([]any)
	if url := parts[1].(map[string]any)["image_url"].(map[string]any)["url"].(string); !strings.HasPrefix(url, "data:image/png;base64,") {
		t.Fatal("image must be a data URL")
	}
	if len(res.Detections) != 2 || res.Info.RequestID != "gen-123" {
		t.Fatalf("%+v", res)
	}
	if got := res.Detections[0].Box; got != (content.Rect{X: 80, Y: 120, W: 160, H: 180}) {
		t.Fatalf("box %+v", got)
	}
	if got := res.Detections[1].Box; got != (content.Rect{X: 0, Y: 0, W: 800, H: 600}) {
		t.Fatalf("box %+v", got)
	}
	// Selection maps through the transform (input is half the source).
	sel, err := regions.Select(res.Detections, detectReq(800, 600).Input, regions.DefaultPolicy())
	if err != nil || len(sel.Regions) != 2 || sel.Regions[0].Box != (content.Rect{X: 160, Y: 240, W: 320, H: 360}) {
		t.Fatalf("%+v %v", sel, err)
	}
	if info := d.Info(); info.Kind != regions.KindVLM || !info.Remote || info.Validate() != nil {
		t.Fatalf("%+v", info)
	}
}

func TestVLMDetectorRejectsInvalidOutput(t *testing.T) {
	for name, c := range map[string]struct{ content, finish, code string }{
		"bad box order": {`{"regions":[{"label":"face","box":[300,200,100,500]}]}`, "stop", "output_box_invalid"},
		"out of range":  {`{"regions":[{"label":"face","box":[0,0,1001,10]}]}`, "stop", "output_box_invalid"},
		"unknown label": {`{"regions":[{"label":"real_person","box":[0,0,10,10]}]}`, "stop", "output_schema_invalid"},
		"extra field":   {`{"regions":[],"note":"x"}`, "stop", "output_schema_invalid"},
		"too many":      {`{"regions":[` + strings.Repeat(`{"label":"face","box":[0,0,10,10]},`, regions.MaxRawDetections) + `{"label":"face","box":[0,0,10,10]}]}`, "stop", "output_schema_invalid"},
		"truncated":     {`{"regions":[`, "length", "output_truncated"},
		"three coords":  {`{"regions":[{"label":"face","box":[0,0,10]}]}`, "stop", "output_schema_invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			_, d := newDetector(t, c.content, c.finish)
			_, err := d.Detect(context.Background(), detectReq(800, 600))
			wantClass(t, err, jobs.ClassInvalidInput, c.code)
		})
	}
	_, d := newDetector(t, `{"regions":[]}`, "stop")
	res, err := d.Detect(context.Background(), detectReq(800, 600))
	if err != nil || len(res.Detections) != 0 {
		t.Fatalf("empty list: %+v %v", res, err)
	}
	req := detectReq(800, 600)
	req.Input.OutputWidth = 900
	_, err = d.Detect(context.Background(), req)
	wantClass(t, err, jobs.ClassInvalidInput, "image_geometry_mismatch")
}

func newComparer(t *testing.T, content string) (*mock, *Compare) {
	t.Helper()
	m, cfg := newMock(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		writeJSON(w, 200, chatOK(content, "stop"))
	})
	c, err := NewCompare(build(t, cfg).Client, CompareConfig{ChatJSONConfig: s4Chat(cfg)})
	if err != nil {
		t.Fatal(err)
	}
	return m, c
}

const goodCompare = `{"real_person":false,
 "character":{"verdict":"likely_same","confidence":0.7},
 "work":{"verdict":"inconclusive","confidence":null},
 "evidence":[
  {"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"long silver twin tails\u0007 in both"},
  {"dimension":"character","relation":"unobservable","cue":"face_features","image":"b","note":"face hidden"},
  {"dimension":"work","relation":"supporting","cue":"art_style","image":"both","note":"similar shading"}]}`

func TestCompareSendsBothImagesAndValidates(t *testing.T) {
	m, c := newComparer(t, goodCompare)
	a, b := testImage(640, 480), testImage(480, 640)
	r, err := c.Compare(context.Background(), comparison.Request{A: a, B: b})
	if err != nil {
		t.Fatal(err)
	}
	body, _, _ := m.last()
	parts := body["messages"].([]any)[1].(map[string]any)["content"].([]any)
	if len(parts) != 3 {
		t.Fatalf("want text + 2 images, got %d parts", len(parts))
	}
	raw, _ := json.Marshal(body["response_format"])
	if !strings.Contains(string(raw), `"real_person"`) || !strings.Contains(string(raw), `"inconclusive"`) {
		t.Fatal("schema must require real_person and allow inconclusive")
	}
	if r.Character.Verdict != comparison.LikelySame || r.Work.Verdict != comparison.Inconclusive || r.Work.Confidence != nil ||
		*r.Character.Confidence != 0.7 || len(r.Evidence) != 3 {
		t.Fatalf("%+v", r)
	}
	if strings.ContainsRune(r.Evidence[0].Note, '\a') {
		t.Fatal("control characters must be removed from notes")
	}
	// Policy: hair supports the character; art style alone does not
	// establish the work.
	p := comparison.ApplyPolicy(r)
	if p.Character.Verdict != comparison.LikelySame || p.Work.Verdict != comparison.Inconclusive {
		t.Fatalf("%+v", p)
	}
}

func TestCompareRejectsInvalidOutput(t *testing.T) {
	for name, content := range map[string]string{
		"bad verdict":   `{"real_person":false,"character":{"verdict":"same","confidence":null},"work":{"verdict":"inconclusive","confidence":null},"evidence":[]}`,
		"bad cue":       `{"real_person":false,"character":{"verdict":"inconclusive","confidence":null},"work":{"verdict":"inconclusive","confidence":null},"evidence":[{"dimension":"character","relation":"supporting","cue":"name","image":"a","note":""}]}`,
		"confidence>1":  `{"real_person":false,"character":{"verdict":"inconclusive","confidence":1.5},"work":{"verdict":"inconclusive","confidence":null},"evidence":[]}`,
		"missing work":  `{"real_person":false,"character":{"verdict":"inconclusive","confidence":null},"evidence":[]}`,
		"asset chooser": `{"real_person":false,"character":{"verdict":"inconclusive","confidence":null},"work":{"verdict":"inconclusive","confidence":null},"evidence":[],"merge_with":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, c := newComparer(t, content)
			_, err := c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
			wantClass(t, err, jobs.ClassInvalidInput, "output_schema_invalid")
		})
	}
	// A tampered image is refused before anything is sent.
	m, c := newComparer(t, goodCompare)
	bad := testImage(10, 10)
	bad.Data = append([]byte(nil), bad.Data...)
	bad.Data[0] ^= 1
	_, err := c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: bad})
	wantClass(t, err, jobs.ClassInvalidInput, "image_not_transferable")
	m.mu.Lock()
	n := len(m.bodies)
	m.mu.Unlock()
	if n != 0 {
		t.Fatal("nothing may be sent for a tampered image")
	}
}

func TestCompareRealPersonPolicy(t *testing.T) {
	_, c := newComparer(t, `{"real_person":true,"character":{"verdict":"likely_same","confidence":0.9},"work":{"verdict":"likely_same","confidence":0.9},"evidence":[{"dimension":"character","relation":"supporting","cue":"face_features","image":"both","note":"same face"}]}`)
	r, err := c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	if err != nil {
		t.Fatal(err)
	}
	p := comparison.ApplyPolicy(r)
	if p.Character.Verdict != comparison.Inconclusive || p.Work.Verdict != comparison.Inconclusive || len(p.Evidence) != 0 ||
		p.Character.Adjustment != "real_person_excluded" || p.Character.ModelVerdict != comparison.LikelySame {
		t.Fatalf("%+v", p)
	}
}

func TestCompareNormalizesRepeatedEvidence(t *testing.T) {
	item := `{"dimension":"character","relation":"supporting","cue":"hair","image":"both","note":"Both images depict long white hair."}`
	items := make([]string, comparison.MaxEvidence)
	for i := range items {
		items[i] = item
	}
	out := `{"real_person":false,"character":{"verdict":"likely_same","confidence":0.95},` +
		`"work":{"verdict":"likely_same","confidence":0.9},"evidence":[` + strings.Join(items, ",") + `]}`
	_, c := newComparer(t, out)
	r, err := c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Evidence) != 1 || r.Dropped.Duplicates != comparison.MaxEvidence-1 || r.Dropped.OverCap != 0 {
		t.Fatalf("evidence %d dropped %+v", len(r.Evidence), r.Dropped)
	}
	if p := comparison.ApplyPolicy(r); p.Character.Verdict != comparison.LikelySame || p.Work.Verdict != comparison.Inconclusive {
		t.Fatalf("%+v", p)
	}

	// An upstream that ignores maxItems: repeats beyond the schema bound
	// are normalized; an invalid item among the dropped ones still fails.
	items = make([]string, comparison.MaxEvidence+10)
	for i := range items {
		items[i] = item
	}
	_, c = newComparer(t, `{"real_person":false,"character":{"verdict":"likely_same","confidence":0.95},`+
		`"work":{"verdict":"likely_same","confidence":0.9},"evidence":[`+strings.Join(items, ",")+`]}`)
	r, err = c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	if err != nil || len(r.Evidence) != 1 || r.Dropped.Duplicates != comparison.MaxEvidence+9 {
		t.Fatalf("%+v %v", r.Dropped, err)
	}
	bad := strings.Replace(out, item+"]", `{"dimension":"character","relation":"supporting","cue":"name","image":"a","note":""}]`, 1)
	_, c = newComparer(t, bad)
	_, err = c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	wantClass(t, err, jobs.ClassInvalidInput, "output_schema_invalid")
	// More raw items than MaxRawEvidence is invalid output.
	items = make([]string, comparison.MaxRawEvidence+1)
	for i := range items {
		items[i] = item
	}
	huge := `{"real_person":false,"character":{"verdict":"inconclusive","confidence":null},` +
		`"work":{"verdict":"inconclusive","confidence":null},"evidence":[` + strings.Join(items, ",") + `]}`
	_, c = newComparer(t, huge)
	_, err = c.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	wantClass(t, err, jobs.ClassInvalidInput, "output_schema_invalid")
}

func TestVLMDetectorRepeatedRegionsAreDedupedAndCounted(t *testing.T) {
	// The model repeats one region beyond the requested maximum (4) and
	// adds two distinct ones: nothing fails, Select keeps each box once
	// and counts the repeats as filtered and the excess as truncated.
	rep := strings.Repeat(`{"label":"character","box":[100,100,600,900]},`, 6)
	out := `{"regions":[` + rep + `{"label":"face","box":[200,200,400,400]},{"label":"face","box":[500,200,700,400]},` +
		`{"label":"face","box":[700,600,900,800]}]}`
	_, d := newDetector(t, out, "stop")
	res, err := d.Detect(context.Background(), detectReq(800, 600))
	if err != nil || len(res.Detections) != 9 {
		t.Fatalf("%d %v", len(res.Detections), err)
	}
	p := regions.DefaultPolicy()
	p.MaxRegions, p.MinSidePx = 2, 1
	sel, err := regions.Select(res.Detections, detectReq(800, 600).Input, p)
	if err != nil || len(sel.Regions) != 2 || sel.Filtered != 5 || sel.Truncated != 2 || sel.Rejected != 0 {
		t.Fatalf("%+v %v", sel, err)
	}
	if sel.Regions[0].Label != "character" || sel.Regions[0].Box == sel.Regions[1].Box {
		t.Fatalf("%+v", sel.Regions)
	}
}
