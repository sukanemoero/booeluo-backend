package aiwire

import (
	"encoding/json"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// A nested struct is marshaled in declaration order, whereas Profile.Validate
// canonicalizes decoded JSON objects in key order. The routing policy must
// retain all its values without producing noncanonical profile parameters.
func TestRepresentationRoutingParamsCanonical(t *testing.T) {
	yes, no := true, false
	cases := []struct {
		name    string
		routing providers.Routing
		want    string
	}{
		{"inherited", providers.Routing{Only: []string{"google-ai-studio"}, DataCollection: "deny"}, `{"data_collection":"deny","only":["google-ai-studio"]}`},
		{"explicit booleans", providers.Routing{Only: []string{"upstream"}, RequireParameters: &no, DataCollection: "deny", ZDR: &yes}, `{"data_collection":"deny","only":["upstream"],"require_parameters":false,"zdr":true}`},
		{"empty compatible routing", providers.Routing{}, `{"only":null}`},
		{"explicit false ZDR", providers.Routing{Only: []string{"upstream"}, ZDR: &no}, `{"only":["upstream"],"zdr":false}`},
	}
	seen := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := representationRoutingParams(tc.routing)
			if err != nil {
				t.Fatal(err)
			}
			got, err := jobs.CanonicalParams(map[string]any{"routing_policy": policy})
			if err != nil {
				t.Fatal(err)
			}
			want := `{"routing_policy":` + tc.want + `}`
			if got != want {
				t.Fatalf("canonical params = %s; want %s", got, want)
			}
			var decoded map[string]any
			if err := json.Unmarshal([]byte(got), &decoded); err != nil {
				t.Fatal(err)
			}
			roundTrip, err := jobs.CanonicalParams(decoded)
			if err != nil || roundTrip != got {
				t.Fatalf("params are not stable after decode: %s, %v", roundTrip, err)
			}
			if seen[got] {
				t.Fatal("distinct routing policy collapsed to the same params")
			}
			seen[got] = true
		})
	}
}
