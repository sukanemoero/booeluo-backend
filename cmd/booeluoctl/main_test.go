package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/rootconfig"
)

func TestConfigAndPlanShareSettings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config with spaces.yaml")
	source := "version: 2\ndeployment:\n  postgres: {processing: external, booru: shared}\nserver: {port: 8020}\nai:\n  providers:\n    archive: {api_key_file: ./does-not-exist}\n"
	if err := os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "local.env"), []byte("BOOELUO_SERVER_PORT=\nIGNORED=CREDENTIAL_CANARY\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(rootconfig.EnvServerPort, "8021")
	var previous string
	for _, command := range []string{"config", "plan", "validate"} {
		var out bytes.Buffer
		if err := run([]string{command, "--config", path, "--env-file", "local.env", "--server-port", "8022"}, &out); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out.String(), "CREDENTIAL_CANARY") {
			t.Fatal("dotenv leaked")
		}
		if command == "validate" {
			continue
		}
		var settings map[string]rootconfig.EffectiveSetting
		if command == "plan" {
			var p plan
			if err := json.Unmarshal(out.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
			if len(p.External) != 1 || p.External[0] != "postgres" || p.Observation != "not inspected" {
				t.Fatalf("unexpected plan: %+v", p)
			}
			settings = p.Settings
		} else if err := json.Unmarshal(out.Bytes(), &settings); err != nil {
			t.Fatal(err)
		}
		if got := settings["server.port"]; got.Value != "8022" || got.Source != rootconfig.SourceCLI {
			t.Fatalf("port: %+v", got)
		}
		if got := settings["deployment.provisioning.booru.mode"].Value; got != "verify" {
			t.Fatalf("shared external provisioning = %s", got)
		}
		normalized, err := json.Marshal(settings)
		if err != nil {
			t.Fatal(err)
		}
		if previous != "" && previous != string(normalized) {
			t.Fatal("config and plan disagree")
		}
		previous = string(normalized)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("read-only commands changed directory: %v: %v", entries, err)
	}
}

func TestInvalidConfigDoesNotDiscloseValues(t *testing.T) {
	dir := t.TempDir()
	const canary = "CREDENTIAL_CANARY"
	path := filepath.Join(dir, "config.yaml")
	for name, body := range map[string]string{
		"unversioned":  "server: {port: 8080}",
		"unknown":      "version: 2\n" + canary + ": true",
		"invalid type": "version: 2\nserver: {port: " + canary + "}",
		"invalid enum": "version: 2\ndeployment: {engine: " + canary + "}",
		"runtime typo": "version: 2\npostgres: {bogus: " + canary + "}",
		"alias":        "version: 2\nserver: &s {port: 8080}\napi: *s",
		"null section": "version: 2\ndeployment: null",
		"competing AI": "version: 2\nai: {enabled: true}\nproviders: {config_file: " + canary + "}",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err := run([]string{"validate", "--config", path}, &out)
			if err == nil || strings.Contains(err.Error(), canary) || out.Len() != 0 {
				t.Fatalf("unexpected diagnostic: %v, %s", err, &out)
			}
		})
	}
}

func TestUnreadableDefaultDotenv(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("version: 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, ".env"), 0700); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"plan", "--config", path}, &out); err == nil || out.Len() != 0 {
		t.Fatal("unreadable existing dotenv was ignored")
	}
}
