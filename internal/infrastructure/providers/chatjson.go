package providers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// Shared plumbing of the S4 structured image chat adapters (VLM region
// detector, ACG comparison). Each adapter owns its prompt, schema and
// output validation; this file only sends one non-streaming chat request
// with a strict json_schema response format and returns the single
// completed message content with the call metadata.

// ChatJSONConfig configures a structured image chat adapter.
type ChatJSONConfig struct {
	Model   string  `yaml:"model"`
	Routing Routing `yaml:"routing"`
	// MaxTokens bounds the completion (16..MaxVisionTokens; comparison
	// 16..MaxCompareTokens).
	MaxTokens   int     `yaml:"max_tokens"`
	Temperature float64 `yaml:"temperature"`
	TopP        *float64 `yaml:"top_p,omitempty"`
	// ReasoningEffort is sent by the openrouter dialect (default "none").
	ReasoningEffort string `yaml:"reasoning_effort"`
	MaxLongSide     int    `yaml:"max_long_side"`
	MaxImageBytes   int    `yaml:"max_image_bytes"`
	Prices          Prices `yaml:"prices"`
}

func (c ChatJSONConfig) withDefaults(maxTokens int) ChatJSONConfig {
	if c.MaxTokens == 0 {
		c.MaxTokens = maxTokens
	}
	if c.ReasoningEffort == "" {
		c.ReasoningEffort = "none"
	}
	if c.MaxLongSide == 0 {
		c.MaxLongSide = provider.DefaultMaxLongSide
	}
	if c.MaxImageBytes == 0 {
		c.MaxImageBytes = provider.DefaultMaxImageBytes
	}
	return c
}

func (c ChatJSONConfig) validate(cl *Client, what string) error {
	if !cl.conn.Supports(CapVision) {
		return fmt.Errorf("provider connection %q does not declare capability %s", cl.conn.Name, CapVision)
	}
	if !safeIDRe.MatchString(c.Model) {
		return fmt.Errorf("%s: model is required", what)
	}
	limit := MaxVisionTokens
	if what == "compare" {
		limit = MaxCompareTokens
	}
	if c.MaxTokens < 16 || c.MaxTokens > limit {
		return fmt.Errorf("%s: max_tokens must be 16..%d", what, limit)
	}
	if c.TopP != nil && !(*c.TopP > 0 && *c.TopP <= 1) {
		return fmt.Errorf("%s: top_p must be greater than 0 and at most 1", what)
	}
	if c.Temperature < 0 || c.Temperature > 1 {
		return fmt.Errorf("%s: temperature must be 0..1", what)
	}
	switch c.ReasoningEffort {
	case "none", "low":
	default:
		return fmt.Errorf(`%s: reasoning_effort must be "none" or "low"`, what)
	}
	if c.MaxLongSide < 64 || c.MaxLongSide > provider.DefaultMaxLongSide || c.MaxImageBytes < 1024 || c.MaxImageBytes > provider.DefaultMaxImageBytes {
		return fmt.Errorf("%s: image bounds out of range", what)
	}
	if err := c.Routing.validate(cl.conn.Dialect); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if err := c.Prices.validate(); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// chatJSONRequest is one structured request.
type chatJSONRequest struct {
	System     string
	Text       string
	Images     []provider.Image
	SchemaName string
	Schema     map[string]any
}

func (c ChatJSONConfig) body(cl *Client, r chatJSONRequest) map[string]any {
	parts := []any{map[string]any{"type": "text", "text": r.Text}}
	for _, im := range r.Images {
		parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": dataURL(im)}})
	}
	b := map[string]any{
		"model": c.Model,
		"messages": []any{
			map[string]any{"role": "system", "content": r.System},
			map[string]any{"role": "user", "content": parts},
		},
		"response_format": map[string]any{"type": "json_schema", "json_schema": map[string]any{
			"name": r.SchemaName, "strict": true, "schema": r.Schema}},
		"max_tokens":  c.MaxTokens,
		"temperature": c.Temperature,
		"stream":      false,
	}
	if c.TopP != nil {
		b["top_p"] = *c.TopP
	}
	if cl.conn.Dialect == DialectOpenRouter {
		b["reasoning"] = map[string]any{"effort": c.ReasoningEffort}
		b["provider"] = c.Routing.body()
	}
	return b
}

// estimate is a conservative USD upper estimate (see Vision.Estimate).
func (c ChatJSONConfig) estimate(sizes [][2]int, overhead int64) string {
	var img int64
	for _, s := range sizes {
		img += int64((s[0]+31)/32) * int64((s[1]+31)/32)
	}
	in := cost(img+overhead, c.Prices.PromptPerM)
	out := cost(int64(c.MaxTokens), c.Prices.CompletionPerM)
	sum := in.Add(in, out)
	return usd(sum)
}

// send posts the request and returns the decoded strict content of the
// single completed choice into out (unknown fields rejected).
func (c ChatJSONConfig) send(ctx context.Context, cl *Client, r chatJSONRequest, out any) (provider.CallInfo, error) {
	for _, im := range r.Images {
		if err := imageGuard(im, c.MaxLongSide, c.MaxImageBytes); err != nil {
			return provider.CallInfo{}, err
		}
	}
	resp, err := cl.postJSON(ctx, cl.conn.Paths.Chat, c.body(cl, r))
	if err != nil {
		return provider.CallInfo{}, err
	}
	info := provider.CallInfo{HTTPStatus: resp.Status, Duration: resp.Duration}
	var cr chatResponse
	dec := json.NewDecoder(bytes.NewReader(resp.Body))
	dec.UseNumber()
	if err := dec.Decode(&cr); err != nil || dec.Decode(new(any)) != io.EOF {
		return info, invalidOutput("invalid_response", "provider response is not valid JSON", info, nil)
	}
	info.RequestID, info.Model, info.Upstream = safeField(cr.ID), safeField(cr.Model), safeField(cr.Provider)
	if usage, err := cr.Usage.toUsage(); err == nil {
		info.Usage = usage
	}
	if len(cr.Choices) != 1 {
		return info, invalidOutput("invalid_response", "provider returned no single choice", info, nil)
	}
	ch := cr.Choices[0]
	info.FinishReason = safeField(ch.FinishReason)
	switch ch.FinishReason {
	case "stop":
	case "length":
		return info, invalidOutput("output_truncated", "model output was truncated at the token bound", info, nil)
	default:
		return info, invalidOutput("output_refused", "model did not complete the output", info, nil)
	}
	if ch.Message.Content == nil || (ch.Message.Refusal != nil && *ch.Message.Refusal != "") {
		return info, invalidOutput("output_refused", "model refused or returned no content", info, nil)
	}
	d := json.NewDecoder(bytes.NewReader([]byte(*ch.Message.Content)))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil || d.Decode(new(any)) != io.EOF {
		return info, invalidOutput("output_schema_invalid", "model output does not match the schema", info, errors.New("schema"))
	}
	return info, nil
}
