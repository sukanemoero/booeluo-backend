package federation

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestSharedCrossLanguageRegistryContractCases(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "registry_contract_cases.json"))
	if err != nil {
		t.Fatalf("read shared contract fixture: %v", err)
	}
	var doc struct {
		ContractVersion int `json:"contract_version"`
		Cases           []struct {
			Name              string          `json:"name"`
			Kind              string          `json:"kind"`
			Valid             bool            `json:"valid"`
			AllowLoopbackHTTP bool            `json:"allow_loopback_http"`
			Settings          json.RawMessage `json:"settings"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse shared contract fixture: %v", err)
	}
	if len(doc.Cases) == 0 {
		t.Fatal("shared contract fixture has no cases")
	}
	for _, tc := range doc.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			err := ValidateRegistrySettings(tc.Kind, tc.Settings, tc.AllowLoopbackHTTP)
			if tc.Valid && err != nil {
				t.Fatalf("expected valid case %s, got error: %v", tc.Name, err)
			}
			if !tc.Valid && err == nil {
				t.Fatalf("expected invalid case %s to fail, got nil", tc.Name)
			}
		})
	}
}
