package config

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckDir(t *testing.T) {
	dir := t.TempDir()
	if err := CheckDir("worker.fixture_root", dir, "fixtures"); err != nil {
		t.Fatalf("empty directory: %v", err)
	}
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	locked := filepath.Join(dir, "locked")
	if err := os.Mkdir(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	cases := map[string]string{filepath.Join(dir, "missing"): "does not exist", file: "is not a directory"}
	if os.Geteuid() != 0 {
		cases[locked] = "is not readable by uid"
	}
	for path, cause := range cases {
		err := CheckDir("ingestion.worker.staging_root", path, "the staging volume")
		if err == nil {
			t.Fatalf("%s accepted", path)
		}
		for _, want := range []string{"ingestion.worker.staging_root", "BOOELUO_INGESTION_WORKER_STAGING_ROOT", path, cause, "the staging volume"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q lacks %q", err, want)
			}
		}
	}
	if err := CheckDir("a.b", filepath.Join(dir, "missing"), "x"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("cause lost: %v", err)
	}
}

// The environment variable named by CheckDir must be one Load really reads.
func TestCheckDirNamesRealEnvironment(t *testing.T) {
	src, err := os.ReadFile("load.go")
	if err != nil {
		t.Fatal(err)
	}
	ing, err := os.ReadFile("config_ingestion.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, setting := range []string{"worker.fixture_root", "worker.staging_root", "ingestion.worker.staging_root",
		"attributes.artifact_root", "providers.artifact_root"} {
		err := CheckDir(setting, "/nonexistent-booeluo", "x")
		_, rest, _ := strings.Cut(err.Error(), "("+EnvPrefix)
		name, _, _ := strings.Cut(rest, ")")
		if name == "" || !strings.Contains(string(src)+string(ing), `{"`+name+`"`) {
			t.Errorf("%s: %q is not an environment binding", setting, name)
		}
	}
}
