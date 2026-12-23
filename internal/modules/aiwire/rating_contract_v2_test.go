package aiwire

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
)

// Catalog does not open provider connections or read API keys.
func TestCatalogRatingContractV2(t *testing.T) {
	src, err := os.ReadFile(filepath.Join(templateDir, "providers.mixed.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	fingerprints := map[string][32]byte{}
	for _, version := range []string{"v1", "v2", "invalid"} {
		t.Run(version, func(t *testing.T) {
			body := strings.Replace(string(src), "\nprofiles:\n", `
profiles:
  content_rating:
    id: catalog-rating-test
    connection: openrouter
    model: qwen/qwen4-35b-a3b
    detail_contract: `+version+`
    max_tokens: 512
    routing: {only: [featherless], require_parameters: true, data_collection: deny, zdr: true}
    prices: {prompt_per_m: "0.06", completion_per_m: "0.36", snapshot: openrouter-2026-12-07}
`, 1)
			dir := t.TempDir()
			file := filepath.Join(dir, "providers.yaml")
			if err := os.WriteFile(file, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			reg, err := LoadRegistry(config.ProvidersConfig{ConfigFile: file, SecretsDir: dir})
			if version == "invalid" {
				if err == nil {
					t.Fatal("invalid rating contract accepted by registry")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			rt, err := Catalog(reg)
			if err != nil {
				t.Fatal(err)
			}
			want := contentrating.ContractVersion
			if version == "v2" {
				want = contentrating.ContractVersionV2
			}
			if rt.ContentRating == nil || rt.ContentRating.Profile.ContractVersion != want || rt.ContentRating.Adapter.ContractVersion() != want || rt.ContentRating.Adapter.Params()["prompt_id"] != want {
				t.Fatalf("wrong contract binding: %+v", rt.ContentRating)
			}
			fingerprints[version] = rt.ContentRating.Profile.Fingerprint()
		})
	}
	if fingerprints["v1"] == fingerprints["v2"] {
		t.Fatal("contract change failed to alter immutable profile fingerprint")
	}
}
