package providers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestVisionCompletionCap(t *testing.T) {
	base := OpenRouterDefaults("")
	c := base.Vision
	c.AnalysisVersion = VisionAnalysisV3
	c.MaxTokens, c.ProviderMaxTokens, c.ProviderContextTokens = 0, 65536, 262144
	original, err := NewVision(validationClient(base.Connection), c)
	if err != nil {
		t.Fatal(err)
	}
	c.CompletionCap = 8192
	capped, err := NewVision(validationClient(base.Connection), c)
	if err != nil {
		t.Fatal(err)
	}
	if capped.Config().MaxTokens != 8192 || capped.Params()["max_tokens"] != 8192 || capped.Plan(512, 512)["max_tokens"] != 8192 || capped.body(provider.Image{})["max_tokens"] != 8192 {
		t.Fatal("resolved limit must agree across config, profile, dry run and HTTP request")
	}
	if rat(capped.Estimate(512, 512)).Cmp(rat(original.Estimate(512, 512))) >= 0 {
		t.Fatal("reservation did not use the reduced completion bound")
	}
	explicit := c
	explicit.MaxTokens = 8192
	explicit.CompletionCap = 0
	fixed, err := NewVision(validationClient(base.Connection), explicit)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(capped.Params(), fixed.Params()) || capped.Estimate(512, 512) != fixed.Estimate(512, 512) {
		t.Fatal("equal effective requests should keep the same profile contract")
	}
	for _, bad := range []int{-1, 15, MaxVisionCompletionTokens + 1} {
		broken := c
		broken.CompletionCap = bad
		if _, err := NewVision(validationClient(base.Connection), broken); err == nil {
			t.Fatalf("accepted invalid cap %d", bad)
		}
	}
	c.MaxTokens = 8193
	if _, err := NewVision(validationClient(base.Connection), c); err == nil {
		t.Fatal("explicit max_tokens above local cap silently accepted")
	}
	c.MaxTokens, c.ProviderMaxTokens = 0, 4096
	smaller, err := NewVision(validationClient(base.Connection), c)
	if err != nil || smaller.Config().MaxTokens != 4096 {
		t.Fatalf("local cap must never raise the endpoint bound: %v", err)
	}
}

func TestRegistryVisionCompletionCap(t *testing.T) {
	body := swap(t, "    id: or-qwen4-vision-v1\n", "    id: vision-capped-test-v3\n    analysis_version: v3\n")
	body = strings.Replace(body, "    max_tokens: 768\n", "    max_tokens: auto\n    provider_max_tokens: 65536\n    provider_context_tokens: 262144\n    completion_cap: 8192\n", 1)
	registry := mustLoad(t, body)
	v := registry.Profiles.Vision
	ad, err := NewVision(validationClient(registry.Connections[v.Connection].Connection), v.VisionConfig)
	if err != nil || ad.Config().MaxTokens != 8192 {
		t.Fatalf("strict registry failed to resolve capped auto: %v", err)
	}
}

type reliabilityRoundTripper func(*http.Request) (*http.Response, error)

func (f reliabilityRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type reliabilityBrokenBody struct{}

func (reliabilityBrokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (reliabilityBrokenBody) Close() error             { return nil }

func TestHTTP200FailurePreservesDurationAndUnknownOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		body       io.ReadCloser
	}{
		{"broken_body", "response_read_failed", reliabilityBrokenBody{}},
		{"oversized_body", "response_too_large", io.NopCloser(strings.NewReader(strings.Repeat("x", 1025)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1, 0)
			conn := Connection{BaseURL: "https://example.invalid/v1", MaxRequestBytes: 1024, MaxResponseBytes: 1024}
			c := &Client{conn: conn, now: func() time.Time { return now }, http: &http.Client{Transport: reliabilityRoundTripper(func(r *http.Request) (*http.Response, error) {
				now = now.Add(2 * time.Second)
				return &http.Response{StatusCode: http.StatusOK, Body: tc.body, Header: make(http.Header), Request: r}, nil
			})}}
			_, err := c.postJSON(context.Background(), "chat/completions", map[string]any{"test": true})
			var e *provider.Error
			if !errors.As(err, &e) || e.Code != tc.code || e.HTTPStatus != http.StatusOK || e.Outcome != provider.OutcomeUnknown || e.Info.Duration != 2*time.Second {
				t.Fatalf("unexpected classification/accounting: %+v", err)
			}
		})
	}
}
