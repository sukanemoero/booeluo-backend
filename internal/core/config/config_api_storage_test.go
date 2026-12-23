package config

import (
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// api.uploads.default_plan: unset means p0-embedding-v1; only known plans
// are accepted; the storage plan needs png or jpeg among the formats.
func TestAPIUploadsDefaultPlan(t *testing.T) {
	cfg, err := loadRole(t, RoleAPI, validYAML, nil)
	if err != nil {
		t.Fatal(err)
	}
	u := cfg.API.Uploads
	if u.Plan() != jobs.P0PlanVersion || DefaultUploadPlan != jobs.P0PlanVersion || u.Cleanup.ReleaseTransformed {
		t.Fatalf("defaults: plan %q release_transformed %v", u.Plan(), u.Cleanup.ReleaseTransformed)
	}
	if errs := u.validate(); len(errs) != 0 {
		t.Fatalf("valid uploads: %v", errs)
	}
	for _, ok := range []string{"", jobs.P0PlanVersion, jobs.P1StoragePlanVersion} {
		v := u
		v.DefaultPlan = ok
		if errs := v.validate(); len(errs) != 0 {
			t.Errorf("default_plan %q: %v", ok, errs)
		}
	}
	for _, c := range []struct {
		plan    string
		formats []string
	}{
		{"p9-unknown", []string{"png"}},
		{"P0-EMBEDDING-V1", []string{"png"}},
		{jobs.P1StoragePlanVersion, []string{"ppm"}},
	} {
		v := u
		v.DefaultPlan, v.AllowedFormats = c.plan, c.formats
		errs := v.validate()
		if len(errs) == 0 || !strings.Contains(errs[0].Error(), "api.uploads.default_plan") {
			t.Errorf("default_plan %q formats %v: errs %v", c.plan, c.formats, errs)
		}
	}
	// The YAML keys exist (strict decoding rejects unknown keys) and load.
	yml := strings.Replace(validYAML, "\napi:\n",
		"\napi:\n  uploads:\n    default_plan: p1-storage-v1\n    cleanup:\n      release_transformed: true\n", 1)
	if yml == validYAML {
		t.Fatal("validYAML has no top-level api block to extend")
	}
	cfg, err = loadRole(t, RoleAPI, yml, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.API.Uploads.Plan() != jobs.P1StoragePlanVersion || !cfg.API.Uploads.Cleanup.ReleaseTransformed {
		t.Fatalf("yaml: %+v", cfg.API.Uploads)
	}
}

func TestAPIUploadsStorageEnv(t *testing.T) {
	var u APIUploadsConfig
	env := fakeEnv{
		"BOOELUO_API_UPLOADS_DEFAULT_PLAN":                jobs.P1StoragePlanVersion,
		"BOOELUO_API_UPLOADS_CLEANUP_RELEASE_TRANSFORMED": "true",
	}
	if err := applyBindings(uploadsStorageEnv(&u), env.lookup); err != nil {
		t.Fatal(err)
	}
	if u.DefaultPlan != jobs.P1StoragePlanVersion || !u.Cleanup.ReleaseTransformed {
		t.Fatalf("env = %+v", u)
	}
	for k, v := range map[string]string{
		"BOOELUO_API_UPLOADS_DEFAULT_PLAN":                "p9",
		"BOOELUO_API_UPLOADS_CLEANUP_RELEASE_TRANSFORMED": "maybe",
	} {
		var x APIUploadsConfig
		if err := applyBindings(uploadsStorageEnv(&x), fakeEnv{k: v}.lookup); err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("%s=%q: err = %v", k, v, err)
		}
	}
}
