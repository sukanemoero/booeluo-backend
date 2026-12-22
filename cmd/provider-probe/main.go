// Command provider-probe runs the provider capability probes for the live
// smoke (vision on one image, embedding image + text (+ optional mixed),
// text rerank) through the campaign budget ledger and prints safe JSON
// summaries (no keys, no image bytes; model captions/tags are printed as
// untrusted text for review).
//
// The default is a dry run: it prints the request plan (endpoint, model,
// routing, bounds, cost estimate) and the ledger status, reads no key and
// sends nothing. A live run needs BOTH -live and
// BOOELUO_LIVE_TESTS_ENABLED=true, uses the real campaign ledger (a test
// ledger directory is only accepted for loopback mock endpoints), and only
// sends images located under -approved-dir with a -fixture-ref.
//
//	provider-probe -image /tmp/claude/booeluo/pictures/x.jpg -derive -fixture-ref fx-1
//	BOOELUO_LIVE_TESTS_ENABLED=true provider-probe -live -image ... -derive -fixture-ref fx-1 -logical-prefix smoke-img1
//
// Each probe is one attempt under logical ID <prefix>-<probe>; nothing is
// retried automatically (the ledger allows at most two attempts per
// logical ID; rerun deliberately with the same prefix for a justified
// retry). Rerank documents are text only.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// Defaults of the r1 campaign.
const (
	defaultKeyFile     = "/tmp/claude/booeluo/openrouter.secret"
	defaultApprovedDir = "/tmp/claude/booeluo/pictures"
	liveEnv            = "BOOELUO_LIVE_TESTS_ENABLED"
)

var defaultDocs = []string{
	"a cat sleeping on a sofa",
	"an illustration of a girl holding a red umbrella",
	"a mountain landscape at sunset",
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

type opts struct {
	live, derive, mixed            bool
	probes                         string
	image, fixtureRef, approvedDir string
	keyFile, configPath, ledgerDir string
	ledgerScript, python           string
	phase, logicalPrefix           string
	text, rerankQuery, captionRef  string
	docs                           multiFlag
	timeout                        time.Duration
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, "|") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	var o opts
	fs := flag.NewFlagSet("provider-probe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.BoolVar(&o.live, "live", false, "send requests (also requires "+liveEnv+"=true); default is a dry run")
	fs.StringVar(&o.probes, "probes", "vision,embedding,rerank", "comma-separated probes: vision, embedding, rerank")
	fs.StringVar(&o.image, "image", "", "approved image file (vision and embedding probes)")
	fs.BoolVar(&o.derive, "derive", false, "downscale to the 1536 long side and re-encode as JPEG (strips metadata)")
	fs.StringVar(&o.fixtureRef, "fixture-ref", "", "fixture manifest reference of the image (required for -live with an image)")
	fs.StringVar(&o.approvedDir, "approved-dir", defaultApprovedDir, "directory of owner-approved images")
	fs.StringVar(&o.keyFile, "key-file", defaultKeyFile, "OpenRouter key secret file (read only for -live)")
	fs.StringVar(&o.configPath, "config", "", "provider config YAML (default: reviewed OpenRouter defaults)")
	fs.StringVar(&o.ledgerDir, "ledger-dir", "", "TEST ledger directory (only accepted with loopback endpoints)")
	fs.StringVar(&o.ledgerScript, "ledger-script", budget.DefaultLedgerScript, "campaign ledger script")
	fs.StringVar(&o.python, "python", budget.DefaultPython, "python interpreter for the ledger (run with -I)")
	fs.StringVar(&o.phase, "phase", "smoke", "ledger phase: smoke or campaign")
	fs.StringVar(&o.logicalPrefix, "logical-prefix", "", "logical request ID prefix (required for -live)")
	fs.StringVar(&o.text, "text", "an illustration of a girl holding a red umbrella", "text item for the embedding probe")
	fs.BoolVar(&o.mixed, "mixed", false, "add one mixed image+text item to the embedding probe")
	fs.StringVar(&o.rerankQuery, "rerank-query", "girl with an umbrella", "rerank text query")
	fs.StringVar(&o.captionRef, "caption-ref", "", "mark the rerank query caption_assisted with this caption provenance reference")
	fs.Var(&o.docs, "rerank-doc", "rerank text document (repeatable; default three synthetic captions)")
	fs.DurationVar(&o.timeout, "timeout", 3*time.Minute, "overall timeout")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(stderr, "provider-probe: unexpected arguments")
		return 2
	}
	p := &prober{o: o, out: json.NewEncoder(stdout), errw: stderr}
	if err := p.run(ctx, getenv); err != nil {
		fmt.Fprintln(stderr, "provider-probe:", jobs.SafeMessage(err.Error()))
		var ue usageError
		if errors.As(err, &ue) {
			return 2
		}
		return 1
	}
	return p.exit
}

type usageError struct{ error }

type prober struct {
	o    opts
	out  *json.Encoder
	errw io.Writer
	exit int
}

func (p *prober) emit(v any) { _ = p.out.Encode(v) }

func (p *prober) run(ctx context.Context, getenv func(string) string) error {
	o := p.o
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	want := map[string]bool{}
	for _, s := range strings.Split(o.probes, ",") {
		s = strings.TrimSpace(s)
		switch s {
		case "vision", "embedding", "rerank":
			want[s] = true
		case "":
		default:
			return usageError{fmt.Errorf("unknown probe %q", s)}
		}
	}
	if (want["vision"] || want["embedding"]) && o.image == "" {
		return usageError{errors.New("-image is required for the vision and embedding probes")}
	}
	phase := budget.Phase(o.phase)
	if phase != budget.PhaseSmoke && phase != budget.PhaseCampaign {
		return usageError{errors.New("-phase must be smoke or campaign")}
	}

	cfg := providers.OpenRouterDefaults(o.keyFile)
	if o.configPath != "" {
		c, err := providers.LoadConfig(o.configPath)
		if err != nil {
			return err
		}
		cfg = c
	}
	loopback := isLoopback(cfg.Connection.BaseURL)
	if o.live {
		if getenv(liveEnv) != "true" {
			return usageError{fmt.Errorf("-live also requires %s=true", liveEnv)}
		}
		if o.logicalPrefix == "" || !validPrefix(o.logicalPrefix) {
			return usageError{errors.New("-live requires -logical-prefix ([a-z0-9-], 1..48)")}
		}
		if o.ledgerDir != "" && !loopback {
			return usageError{errors.New("-ledger-dir is for tests: real endpoints always use the campaign ledger")}
		}
		if !loopback && (o.ledgerScript != budget.DefaultLedgerScript) {
			return usageError{errors.New("real endpoints always use the default campaign ledger script")}
		}
	}

	var img *provider.Image
	if o.image != "" {
		im, src, err := p.image(loopback)
		if err != nil {
			return err
		}
		img = &im
		p.emit(map[string]any{"event": "input", "fixture_ref": o.fixtureRef, "source": src,
			"transfer": map[string]any{"width": im.Width, "height": im.Height, "media_type": im.MediaType, "bytes": len(im.Data),
				"sha256_prefix": fmt.Sprintf("%x", im.SHA256[:6]), "derived": o.derive}})
	}

	build := providers.Build
	if !o.live {
		// Dry run: never read the key, never send.
		build = providers.BuildPlanOnly
	}
	ad, err := build(cfg)
	if err != nil {
		return err
	}
	led := &budget.CLI{Python: o.python, Script: o.ledgerScript, Dir: o.ledgerDir, Timeout: budget.DefaultTimeout}
	st, serr := led.Status(ctx)
	status := map[string]any{"event": "ledger_status", "ok": serr == nil}
	if serr == nil {
		status["status"] = st
	} else {
		status["error"] = jobs.SafeMessage(serr.Error())
	}
	p.emit(status)
	if serr != nil && o.live {
		return errors.New("campaign ledger unavailable; nothing sent")
	}
	mode := "dry_run"
	if o.live {
		mode = "live"
	}
	gate, err := budget.NewGate(led, phase, nil)
	if err != nil {
		return err
	}
	pr := probeRun{p: p, ad: ad, gate: gate, cfg: cfg, mode: mode, img: img}
	if want["vision"] {
		pr.vision(ctx)
	}
	if want["embedding"] {
		pr.embedding(ctx)
	}
	if want["rerank"] {
		pr.rerank(ctx)
	}
	if o.live {
		if st, err := led.Status(ctx); err == nil {
			p.emit(map[string]any{"event": "ledger_status_after", "status": st})
		}
	}
	return nil
}

func (p *prober) image(loopback bool) (provider.Image, map[string]any, error) {
	o := p.o
	if o.live && !loopback {
		if o.fixtureRef == "" {
			return provider.Image{}, nil, usageError{errors.New("-live with an image requires -fixture-ref")}
		}
		if err := under(o.approvedDir, o.image); err != nil {
			return provider.Image{}, nil, usageError{err}
		}
	}
	data, err := secrets.ReadFileLimited(o.image, maxSourceBytes)
	if err != nil {
		return provider.Image{}, nil, errors.New("image file could not be read")
	}
	im, src, err := loadImage(data, o.derive, provider.DefaultMaxLongSide)
	if err != nil {
		return provider.Image{}, src, err
	}
	return im, src, nil
}

// under checks that file resolves (symlinks included) inside dir.
func under(dir, file string) error {
	d, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return errors.New("approved directory is not readable")
	}
	f, err := filepath.EvalSymlinks(file)
	if err != nil {
		return errors.New("image path is not readable")
	}
	rel, err := filepath.Rel(d, f)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return errors.New("image is not inside the approved directory")
	}
	return nil
}

func isLoopback(base string) bool {
	u, err := url.Parse(base)
	if err != nil {
		return false
	}
	h := u.Hostname()
	return h == "localhost" || h == "127.0.0.1" || h == "::1"
}

func validPrefix(s string) bool {
	if len(s) < 1 || len(s) > 48 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

type probeRun struct {
	p    *prober
	ad   providers.Adapters
	gate *budget.Gate
	cfg  providers.Config
	mode string
	img  *provider.Image
}

// exec runs one probe call in live mode through the gate.
func (r probeRun) exec(ctx context.Context, name string, capability jobs.Capability, class, model, est string,
	routing providers.Routing, bounds string, call budget.Call) (budget.Settlement, error) {
	rj, _ := json.Marshal(routing)
	spec := budget.Spec{
		Record: budget.RequestRecord{Capability: capability, RequestClass: class, Connection: r.cfg.Connection.Name,
			Dialect: string(r.cfg.Connection.Dialect), Model: model, Routing: rj,
			LogicalID: r.p.o.logicalPrefix + "-" + name, EstimatedUSD: est},
		Upstream: routing.Upstream(), Purpose: "capability probe " + name, FixtureRef: r.p.o.fixtureRef,
		PriceSnapshot: providers.PriceSnapshot, Bounds: bounds,
	}
	return r.gate.Execute(ctx, nil, spec, call)
}

func (r probeRun) report(name string, plan map[string]any, settle budget.Settlement, info provider.CallInfo, result map[string]any, err error) {
	ev := map[string]any{"event": "probe", "probe": name, "mode": r.mode}
	if r.mode == "dry_run" {
		ev["plan"] = plan
		r.p.emit(ev)
		return
	}
	ev["ok"] = err == nil
	ev["ledger"] = map[string]any{"reservation_id": settle.ReservationID, "attempt": settle.Attempt, "reserved_usd": settle.ReservedUSD,
		"settlement": settle.Status, "actual_usd": settle.ActualUSD, "settle_error": settle.SettleErr != nil}
	if err != nil {
		r.p.exit = 1
		if pe, ok := provider.AsError(err); ok {
			ev["failure"] = map[string]any{"class": pe.Class, "code": pe.Code, "message": pe.Message, "http_status": pe.HTTPStatus,
				"outcome": pe.Outcome, "retry_after_s": pe.RetryAfter.Seconds()}
			if info.RequestID == "" {
				info = pe.Info
			}
		} else {
			ev["failure"] = map[string]any{"message": jobs.SafeMessage(err.Error())}
		}
	}
	ev["call"] = map[string]any{"request_id": info.RequestID, "model": info.Model, "upstream": info.Upstream, "http_status": info.HTTPStatus,
		"duration_ms": info.Duration.Milliseconds(), "finish_reason": info.FinishReason, "usage": info.Usage}
	if result != nil {
		ev["result"] = result
	}
	r.p.emit(ev)
}

func (r probeRun) vision(ctx context.Context) {
	v := r.ad.Vision
	if v == nil {
		r.p.emit(map[string]any{"event": "probe", "probe": "vision", "skipped": "no vision model configured"})
		return
	}
	plan := v.Plan(r.img.Width, r.img.Height)
	if r.mode == "dry_run" {
		r.report("vision", plan, budget.Settlement{}, provider.CallInfo{}, nil, nil)
		return
	}
	var res provider.VisionResult
	var info provider.CallInfo
	st, err := r.exec(ctx, "vision", jobs.CapabilityVision, "vision.image_json", v.Config().Model, v.Estimate(r.img.Width, r.img.Height),
		v.Config().Routing, budget.FormatBounds("max_tokens", v.Config().MaxTokens, "long_side", provider.DefaultMaxLongSide),
		func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			out, err := v.Recognize(ctx, provider.VisionRequest{Image: *r.img})
			res, info = out, out.Info
			return out.Info, nil, err
		})
	var result map[string]any
	if err == nil {
		result = map[string]any{"classification": res.Classification, "caption_untrusted": res.Caption, "tags_untrusted": res.Tags,
			"reasoning_tokens": res.Info.Usage.ReasoningTokens, "reasoning_off_verified": res.Info.Usage.ReasoningTokens == 0}
	}
	r.report("vision", plan, st, info, result, err)
}

func (r probeRun) embedding(ctx context.Context) {
	e := r.ad.Embedding
	if e == nil {
		r.p.emit(map[string]any{"event": "probe", "probe": "embedding", "skipped": "no embedding model configured"})
		return
	}
	items := []provider.EmbedItem{{Image: r.img}, {Text: r.p.o.text}}
	if r.p.o.mixed {
		items = append(items, provider.EmbedItem{Text: r.p.o.text, Image: r.img})
	}
	plan := e.Plan(items)
	if r.mode == "dry_run" {
		r.report("embedding", plan, budget.Settlement{}, provider.CallInfo{}, nil, nil)
		return
	}
	var res provider.EmbedResult
	st, err := r.exec(ctx, "embedding", jobs.CapabilityEmbedding, "embedding.image_text", e.Config().Model, e.Estimate(items),
		e.Config().Routing, budget.FormatBounds("items", len(items), "dimensions", e.Config().Dimensions),
		func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			out, err := e.Embed(ctx, provider.EmbedRequest{Items: items})
			res = out
			return out.Info, nil, err
		})
	var result map[string]any
	if err == nil {
		mods := make([]map[string]any, len(items))
		for i, it := range items {
			mods[i] = map[string]any{"modality": it.Modality(), "norm": norm(res.Vectors[i])}
		}
		sims := map[string]float64{"image_vs_text": cosine(res.Vectors[0], res.Vectors[1])}
		if len(items) == 3 {
			sims["mixed_vs_image"] = cosine(res.Vectors[2], res.Vectors[0])
			sims["mixed_vs_text"] = cosine(res.Vectors[2], res.Vectors[1])
		}
		result = map[string]any{"requested_dimension": e.Config().Dimensions, "actual_dimension": res.Dimension,
			"dimension_verified": e.Config().Dimensions == 0 || res.Dimension == e.Config().Dimensions,
			"vectors":            len(res.Vectors), "items": mods, "cosine": sims, "finite_nonzero": true,
			"image_tokens_reported": res.Info.Usage.ImageTokens}
	}
	r.report("embedding", plan, st, res.Info, result, err)
}

func (r probeRun) rerank(ctx context.Context) {
	rr := r.ad.Rerank
	if rr == nil {
		r.p.emit(map[string]any{"event": "probe", "probe": "rerank", "skipped": "no rerank model configured"})
		return
	}
	docs := r.p.o.docs
	if len(docs) == 0 {
		docs = defaultDocs
	}
	req := provider.RerankRequest{Query: provider.RerankQuery{Text: r.p.o.rerankQuery, Origin: provider.QueryText}, TopN: len(docs)}
	if r.p.o.captionRef != "" {
		req.Query.Origin, req.Query.CaptionRef = provider.QueryCaptionAssisted, r.p.o.captionRef
	}
	for i, d := range docs {
		req.Candidates = append(req.Candidates, provider.RerankCandidate{ID: fmt.Sprintf("doc-%d", i), Text: d})
	}
	if err := req.Validate(); err != nil {
		r.p.emit(map[string]any{"event": "probe", "probe": "rerank", "error": jobs.SafeMessage(err.Error())})
		r.p.exit = 1
		return
	}
	plan := rr.Plan(req)
	if r.mode == "dry_run" {
		r.report("rerank", plan, budget.Settlement{}, provider.CallInfo{}, nil, nil)
		return
	}
	var res provider.RerankResult
	st, err := r.exec(ctx, "rerank", jobs.CapabilityRerank, "rerank.text", rr.Config().Model, "0", rr.Config().Routing,
		budget.FormatBounds("documents", len(docs), "top_n", req.TopN),
		func(ctx context.Context) (provider.CallInfo, json.RawMessage, error) {
			out, err := rr.Rerank(ctx, req)
			res = out
			return out.Info, nil, err
		})
	var result map[string]any
	if err == nil {
		ranked := make([]map[string]any, len(res.Ranked))
		for i, x := range res.Ranked {
			ranked[i] = map[string]any{"candidate_id": x.CandidateID, "index": x.Index, "score": x.Score, "rank": x.Rank}
		}
		result = map[string]any{"query_origin": res.Origin, "caption_ref": res.CaptionRef, "score_direction": res.ScoreDirection,
			"document_kind": "text", "ranked": ranked}
	}
	r.report("rerank", plan, st, res.Info, result, err)
}

func norm(v []float32) float64 {
	s := 0.0
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	return math.Sqrt(s)
}

func cosine(a, b []float32) float64 {
	if len(a) != len(b) {
		return math.NaN()
	}
	var d float64
	for i := range a {
		d += float64(a[i]) * float64(b[i])
	}
	return d / (norm(a) * norm(b))
}
