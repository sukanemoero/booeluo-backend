package providers

import (
	"reflect"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

func TestVisionCompletionLimits(t *testing.T) {
	base := OpenRouterDefaults("")
	base.Vision.AnalysisVersion = VisionAnalysisV3
	for _, tc := range []struct {
		name                    string
		requested, cap, context int
		want                    int
		bad                     bool
	}{
		{"legacy default", 0, 0, 0, 8192, false},
		{"legacy explicit", 8192, 0, 0, 8192, false},
		{"larger explicit v3", 16384, 0, 0, 16384, false},
		{"auto endpoint", 0, 16384, 262144, 16384, false},
		{"explicit under endpoint", 4096, 16384, 262144, 4096, false},
		{"context headroom", 0, 16384, 18000, 3696, false},
		{"operational ceiling", 0, 262144, 262144, MaxVisionCompletionTokens, false},
		{"manual compatible endpoint", 0, 16384, 0, 16384, false},
		{"above endpoint", 32768, 16384, 262144, 0, true},
		{"above safety ceiling", MaxVisionCompletionTokens + 1, 0, 0, 0, true},
		{"context too small", 0, 16384, 12000, 0, true},
		{"invalid max", -1, 0, 0, 0, true},
		{"invalid cap", 0, -1, 0, 0, true},
		{"invalid context", 0, 16384, -1, 0, true},
		{"invalid tiny cap", 0, 8, 262144, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := base.Vision
			c.MaxTokens, c.ProviderMaxTokens, c.ProviderContextTokens = tc.requested, tc.cap, tc.context
			ad, err := NewVision(validationClient(base.Connection), c)
			if tc.bad {
				if err == nil {
					t.Fatal("expected invalid completion limit")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ad.Config().MaxTokens != tc.want || ad.Params()["max_tokens"] != tc.want || ad.Plan(512, 512)["max_tokens"] != tc.want || ad.body(provider.Image{})["max_tokens"] != tc.want {
				t.Fatalf("inconsistent effective completion limit: got %d, want %d", ad.Config().MaxTokens, tc.want)
			}
		})
	}
}

func TestVisionAutoFingerprintAndBudget(t *testing.T) {
	base := OpenRouterDefaults("")
	c := base.Vision
	c.AnalysisVersion, c.MaxTokens = VisionAnalysisV3, 8192
	old, err := NewVision(validationClient(base.Connection), c)
	if err != nil {
		t.Fatal(err)
	}
	c.MaxTokens, c.ProviderMaxTokens, c.ProviderContextTokens = 0, 16384, 262144
	auto, err := NewVision(validationClient(base.Connection), c)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(old.Params(), auto.Params()) || rat(auto.Estimate(512, 512)).Cmp(rat(old.Estimate(512, 512))) <= 0 {
		t.Fatal("resolved limit must affect profile parameters and reserved cost")
	}
	c.MaxTokens = 16384
	explicit, err := NewVision(validationClient(base.Connection), c)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(auto.Params(), explicit.Params()) || auto.Estimate(512, 512) != explicit.Estimate(512, 512) {
		t.Fatal("same effective limit must have the same request contract")
	}
}

func TestRegistryVisionAuto(t *testing.T) {
	// A new ID is mandatory because the reviewed v1 fingerprint must not
	// change. Existing v1/v2 settings without capabilities keep their bounds.
	body := swap(t, "    id: or-qwen4-vision-v1\n", "    id: vision-auto-test-v3\n    analysis_version: v3\n")
	with := func(block string) string {
		return strings.Replace(body, "    max_tokens: 768\n", block, 1)
	}
	for _, tokens := range []string{"    max_tokens: auto\n", "    max_tokens: \"auto\"\n", ""} {
		r := mustLoad(t, with(tokens+"    provider_max_tokens: 16384\n    provider_context_tokens: 262144\n"))
		v := r.Profiles.Vision
		ad, err := NewVision(validationClient(r.Connections[v.Connection].Connection), v.VisionConfig)
		if err != nil || ad.Config().MaxTokens != 16384 {
			t.Fatalf("auto/omitted limit did not resolve: %v", err)
		}
	}
	for _, bad := range []string{
		"    max_tokens: auto\n",
		"    max_tokens: infinity\n",
		"    max_tokens: auto\n    provider_max_tokens: 16384\n    unexpected_setting: true\n",
		"    max_tokens: auto\n    provider_max_tokens: 16384\n    max_tokens: 768\n",
	} {
		if _, err := loadString(t, with(bad)); err == nil {
			t.Fatalf("bad or unknown auto setting accepted: %s", bad)
		}
	}
}
