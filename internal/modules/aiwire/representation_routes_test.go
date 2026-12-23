package aiwire

import (
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestRepresentationRoutes(t *testing.T) {
	full := templateCatalog(t, "providers.example.yaml")
	legacy := templateCatalog(t, "providers.legacy.example.yaml")
	base := config.RoleSteps(config.RoleWorkerEmbedding)
	all := append([]string(nil), base...)
	for _, rep := range full.Representations {
		step, err := rep.StepName()
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, step)
	}
	if len(all) != 8 {
		t.Fatalf("embedding steps: %v", all)
	}
	for _, tc := range []struct {
		name      string
		steps     []string
		catalog   *Runtime
		wantError bool
	}{
		{"default", nil, full, false},
		{"legacy named backend", base, legacy, false},
		{"named backend missing representations", base, full, true},
		{"all enabled routed together", all, full, false},
		{"only subject routed separately", []string{jobs.P2EmbedSubjectStep}, full, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			if tc.steps != nil {
				cfg.NATSBackends = map[string]config.NATSBackendConfig{"ai": {RouteRevision: 2, Steps: tc.steps}}
			}
			err := ValidateRepresentationRoutes(cfg, tc.catalog)
			if (err != nil) != tc.wantError || err != nil && !strings.Contains(err.Error(), "worker-embedding step") {
				t.Fatalf("routes: %v", err)
			}
		})
	}
	if _, err := (RepresentationBinding{Name: "unknown"}).StepName(); err == nil {
		t.Fatal("unknown representation accepted")
	}
}
