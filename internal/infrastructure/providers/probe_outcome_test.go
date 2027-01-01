package providers

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type probeTransport func(*http.Request) (*http.Response, error)

func (f probeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMetadataProbeOutcomes(t *testing.T) {
	for _, tc := range []struct {
		status int
		state  string
		code   string
	}{
		{200, "passed", "metadata_available"},
		{401, "failed", "authentication_failed"}, // e.g. an expired credential
		{402, "failed", "provider_error"},        // no claim about local budget
		{429, "inconclusive", "provider_rate_limited"},
		{0, "inconclusive", "timeout_or_canceled"},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		transport := probeTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != http.MethodGet || r.URL.Path != "/v1/models" || r.Body != nil {
				t.Fatal("unexpected inference request")
			}
			if tc.status == 0 {
				cancel()
				return nil, context.DeadlineExceeded
			}
			body := io.NopCloser(strings.NewReader(`{"data":[{"id":"fixture"}]}`))
			return &http.Response{StatusCode: tc.status, Body: body}, nil
		})
		client := &Client{managed: true, conn: Connection{BaseURL: "https://provider.invalid/v1"}, http: &http.Client{Transport: transport}}
		out := client.ProbeModels(ctx)
		cancel()
		if calls != 1 || out.Status != tc.state || out.Code != tc.code || (tc.status != 200 && len(out.Models) != 0) {
			t.Errorf("HTTP %d: %d requests, %+v", tc.status, calls, out)
		}
	}
}
