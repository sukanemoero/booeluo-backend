package providers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// EmbeddingConfig configures the embeddings adapter.
type EmbeddingConfig struct {
	Model   string  `yaml:"model"`
	Routing Routing `yaml:"routing"`
	// Dimensions is the requested output dimension (0: not sent). The
	// returned length must equal it; anything else is an unsupported
	// capability (never silently truncated).
	Dimensions int `yaml:"dimensions"`
	// InputType is an optional role hint sent as input_type.
	InputType     string `yaml:"input_type"`
	MaxLongSide   int    `yaml:"max_long_side"`
	MaxImageBytes int    `yaml:"max_image_bytes"`
	// Prices: PromptPerM is the text token price, ImagePerM the image
	// token price.
	Prices Prices `yaml:"prices"`
}

func (c EmbeddingConfig) withDefaults() EmbeddingConfig {
	if c.MaxLongSide == 0 {
		c.MaxLongSide = provider.DefaultMaxLongSide
	}
	if c.MaxImageBytes == 0 {
		c.MaxImageBytes = provider.DefaultMaxImageBytes
	}
	return c
}

// Embeddings is the embeddings adapter (text, image and mixed items).
type Embeddings struct {
	c   *Client
	cfg EmbeddingConfig
}

// NewEmbeddings validates cfg against the client's connection.
func NewEmbeddings(c *Client, cfg EmbeddingConfig) (*Embeddings, error) {
	cfg = cfg.withDefaults()
	if !safeIDRe.MatchString(cfg.Model) {
		return nil, errors.New("embeddings: model is required")
	}
	if cfg.Dimensions < 0 || cfg.Dimensions > jobs.MaxVectorDimension {
		return nil, fmt.Errorf("embeddings: dimensions must be 0..%d", jobs.MaxVectorDimension)
	}
	if c.conn.Dialect==DialectOllamaNative&&cfg.InputType!=""{return nil,errors.New("embeddings: Ollama native does not support input_type")}
	if cfg.InputType != "" && !slugRe.MatchString(cfg.InputType) {
		return nil, errors.New("embeddings: input_type is invalid")
	}
	if cfg.MaxLongSide < 64 || cfg.MaxLongSide > provider.DefaultMaxLongSide || cfg.MaxImageBytes < 1024 || cfg.MaxImageBytes > provider.DefaultMaxImageBytes {
		return nil, errors.New("embeddings: image bounds out of range")
	}
	if err := cfg.Routing.validate(c.conn.Dialect); err != nil {
		return nil, fmt.Errorf("embeddings: %w", err)
	}
	if err := cfg.Prices.validate(); err != nil {
		return nil, fmt.Errorf("embeddings: %w", err)
	}
	return &Embeddings{c: c, cfg: cfg}, nil
}

// Config returns the effective configuration.
func (e *Embeddings) Config() EmbeddingConfig { return e.cfg }

// Params are the result-affecting request parameters (for the profile).
func (e *Embeddings) Params() map[string]any {
	m := map[string]any{"dimensions": e.cfg.Dimensions, "encoding_format": "float", "max_long_side": e.cfg.MaxLongSide,
		"routing_only": e.cfg.Routing.Only}
	if e.cfg.InputType != "" {
		m["input_type"] = e.cfg.InputType
	}
	return m
}

func capFor(it provider.EmbedItem) Capability {
	switch it.Modality() {
	case "image":
		return CapEmbeddingImage
	case "mixed":
		return CapEmbeddingMixed
	}
	return CapEmbeddingText
}

// imageTokens approximates Gemini's tiling: 258 tokens per 768x768 tile.
func imageTokens(w, h int) int64 {
	return int64((w+767)/768) * int64((h+767)/768) * 258
}

// Estimate returns a conservative USD upper estimate of a request.
func (e *Embeddings) Estimate(items []provider.EmbedItem) string {
	total := new(big.Rat)
	for _, it := range items {
		// Text: at most one token per byte (conservative).
		total.Add(total, cost(int64(len(it.Text)), e.cfg.Prices.PromptPerM))
		if it.Image != nil {
			total.Add(total, cost(imageTokens(it.Image.Width, it.Image.Height), e.cfg.Prices.ImagePerM))
		}
	}
	return usd(total)
}

func (e *Embeddings) validate(req provider.EmbedRequest) error {
	if len(req.Items) == 0 || len(req.Items) > provider.MaxEmbedItems {
		return invalidInput("embedding_batch_invalid", fmt.Sprintf("embedding batch must have 1..%d items", provider.MaxEmbedItems), nil)
	}
	for _, it := range req.Items {
		if it.Modality() == "empty" {
			return invalidInput("embedding_item_empty", "embedding item has neither text nor image", nil)
		}
		if cp := capFor(it); !e.c.conn.Supports(cp) {
			return unsupported("modality_unsupported", fmt.Sprintf("connection does not declare %s", cp))
		}
		if len(it.Text) > provider.MaxTextInputBytes {
			return invalidInput("embedding_text_too_large", "embedding text exceeds the bound", nil)
		}
		if it.Image != nil {
			if err := imageGuard(*it.Image, e.cfg.MaxLongSide, e.cfg.MaxImageBytes); err != nil {
				return err
			}
		}
	}
	if e.c.conn.Dialect==DialectOllamaNative&&req.InputType!=""{return unsupported("input_type_unsupported","Ollama native does not support input_type")}
	if req.InputType != "" && !slugRe.MatchString(req.InputType) {
		return invalidInput("embedding_input_type_invalid", "input type is invalid", nil)
	}
	return nil
}

func (e *Embeddings) body(req provider.EmbedRequest) map[string]any {
	multimodal := false
	for _, it := range req.Items {
		if it.Image != nil {
			multimodal = true
		}
	}
	var input any
	if multimodal {
		arr := make([]any, len(req.Items))
		for i, it := range req.Items {
			var parts []any
			if it.Text != "" {
				parts = append(parts, map[string]any{"type": "text", "text": it.Text})
			}
			if it.Image != nil {
				parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": dataURL(*it.Image)}})
			}
			arr[i] = map[string]any{"content": parts}
		}
		input = arr
	} else {
		arr := make([]string, len(req.Items))
		for i, it := range req.Items {
			arr[i] = it.Text
		}
		input = arr
	}
	b := map[string]any{"model": e.cfg.Model, "input": input, "encoding_format": "float"}
	if e.cfg.Dimensions > 0 {
		b["dimensions"] = e.cfg.Dimensions
	}
	it := req.InputType
	if it == "" {
		it = e.cfg.InputType
	}
	if it != "" {
		b["input_type"] = it
	}
	if e.c.conn.Dialect == DialectOpenRouter {
		b["provider"] = e.cfg.Routing.body()
	}
	return b
}

// Plan describes the request without image bytes or text content.
func (e *Embeddings) Plan(items []provider.EmbedItem) map[string]any {
	ep, _ := e.c.conn.endpoint(e.c.conn.Paths.Embeddings)
	mods := make([]map[string]any, len(items))
	for i, it := range items {
		m := map[string]any{"modality": it.Modality(), "text_bytes": len(it.Text)}
		if it.Image != nil {
			m["image"] = map[string]any{"width": it.Image.Width, "height": it.Image.Height, "transport": "data_url"}
		}
		mods[i] = m
	}
	p := map[string]any{"capability": "embedding", "endpoint": ep, "dialect": e.c.conn.Dialect, "model": e.cfg.Model,
		"dimensions": e.cfg.Dimensions, "encoding_format": "float", "items": mods, "estimate_usd": e.Estimate(items),
		"price_snapshot": e.cfg.Prices.Snapshot}
	if e.c.conn.Dialect == DialectOpenRouter {
		p["provider"] = e.cfg.Routing.body()
	}
	return p
}

type embeddingResponse struct {
	ID       string `json:"id"`
	Model    string `json:"model"`
	Provider string `json:"provider"`
	Data     []struct {
		Index     *int            `json:"index"`
		Embedding json.RawMessage `json:"embedding"`
	} `json:"data"`
	Usage *usageJSON `json:"usage"`
}

// Embed implements provider.Embedder.
func (e *Embeddings) Embed(ctx context.Context, req provider.EmbedRequest) (provider.EmbedResult, error) {
	if err := e.validate(req); err != nil {
		return provider.EmbedResult{}, err
	}
	resp, err := e.c.postJSON(ctx, e.c.conn.Paths.Embeddings, e.body(req))
	if err != nil {
		return provider.EmbedResult{}, err
	}
	info := provider.CallInfo{HTTPStatus: resp.Status, Duration: resp.Duration}
	var er embeddingResponse
	dec := json.NewDecoder(bytes.NewReader(resp.Body))
	dec.UseNumber()
	if err := dec.Decode(&er); err != nil {
		return provider.EmbedResult{}, invalidOutput("invalid_response", "provider response is not valid JSON", info, nil)
	}
	info.RequestID, info.Model, info.Upstream = safeField(er.ID), safeField(er.Model), safeField(er.Provider)
	if usage, err := er.Usage.toUsage(); err == nil {
		info.Usage = usage
	}
	n := len(req.Items)
	if len(er.Data) != n {
		return provider.EmbedResult{}, invalidOutput("embedding_count_mismatch",
			fmt.Sprintf("provider returned %d embeddings for %d inputs", len(er.Data), n), info, nil)
	}
	vecs := make([][]float32, n)
	dim := 0
	for pos, d := range er.Data {
		idx := pos
		if d.Index != nil {
			idx = *d.Index
		}
		if idx < 0 || idx >= n || vecs[idx] != nil {
			return provider.EmbedResult{}, invalidOutput("embedding_index_invalid", "provider returned an invalid or duplicated index", info, nil)
		}
		v, err := decodeVector(d.Embedding)
		if err != nil {
			return provider.EmbedResult{}, invalidOutput("invalid_vector", "provider returned a non-numeric or non-finite vector", info, err)
		}
		if pos == 0 {
			dim = len(v)
		} else if len(v) != dim {
			return provider.EmbedResult{}, invalidOutput("embedding_dimension_inconsistent", "provider returned vectors of different lengths", info, nil)
		}
		vecs[idx] = v
	}
	if e.cfg.Dimensions > 0 && dim != e.cfg.Dimensions {
		pe := invalidOutput("dimension_unsupported",
			fmt.Sprintf("requested dimension %d but provider returned %d", e.cfg.Dimensions, dim), info, nil)
		pe.Class = jobs.ClassUnsupportedCapability
		return provider.EmbedResult{}, pe
	}
	for _, v := range vecs {
		if err := jobs.ValidateVector(v, dim); err != nil {
			return provider.EmbedResult{}, invalidOutput("invalid_vector", "provider vector failed validation (finite, non-zero)", info, err)
		}
	}
	return provider.EmbedResult{Vectors: vecs, Dimension: dim, Info: info}, nil
}

// decodeVector parses a float array, rejecting non-finite values and
// values outside float32 range.
func decodeVector(raw json.RawMessage) ([]float32, error) {
	var nums []json.Number
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&nums); err != nil {
		return nil, errors.New("embedding is not a numeric array")
	}
	if len(nums) == 0 || len(nums) > jobs.MaxVectorDimension {
		return nil, errors.New("embedding length out of range")
	}
	out := make([]float32, len(nums))
	for i, n := range nums {
		f, err := strconv.ParseFloat(string(n), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) > math.MaxFloat32 {
			return nil, errors.New("embedding component is not a finite float32")
		}
		out[i] = float32(f)
	}
	return out, nil
}

var _ provider.Embedder = (*Embeddings)(nil)
