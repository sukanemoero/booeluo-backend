package providers

import (
	"context"
	"net/http"
	"reflect"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestContentRatingV2ContractIdentity(t *testing.T) {
	cfg := OpenRouterDefaults("")
	c := validationClient(cfg.Connection)
	legacy, err := NewContentRating(c, s4Chat(cfg))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"", "v1", "v2"} {
		r, err := NewContentRatingWithContract(c, s4Chat(cfg), v)
		if err != nil {
			t.Fatal(err)
		}
		if v == "v2" {
			if r.ContractVersion() != contentrating.ContractVersionV2 || r.Params()["prompt_id"] != contentrating.ContractVersionV2 || reflect.DeepEqual(legacy.Params(), r.Params()) {
				t.Fatal("v2 must have a distinct immutable identity")
			}
		} else if r.ContractVersion() != contentrating.ContractVersion || !reflect.DeepEqual(legacy.Params(), r.Params()) {
			t.Fatal("v1 profile changed")
		}
	}
	if _, err := NewContentRatingWithContract(c, s4Chat(cfg), "unknown"); err == nil {
		t.Fatal("accepted unknown contract")
	}
}

// All image bytes and moderation results here are synthetic loopback fixtures.
func TestContentRatingV2Mock(t *testing.T) {
	for _, tc := range []struct {
		name, raw, finish string
		reason            contentrating.DetailReason
		count             int
		code              string
	}{
		{"valid", `{"rating":"questionable","detail_outcome":"complete","categories":["nudity"]}`, "stop", contentrating.DetailReasonComplete, 1, ""},
		{"empty", `{"rating":"explicit","detail_outcome":"complete","categories":[]}`, "stop", contentrating.DetailReasonEmpty, 0, ""},
		{"abstain", `{"rating":"explicit","detail_outcome":"insufficient_evidence","categories":[]}`, "stop", contentrating.DetailReasonInsufficientEvidence, 0, ""},
		{"conflict", `{"rating":"explicit","detail_outcome":"not_applicable","categories":["nudity"]}`, "stop", contentrating.DetailReasonContractMismatch, 0, ""},
		{"low", `{"rating":"general","detail_outcome":"not_applicable","categories":[]}`, "stop", contentrating.DetailReasonNotApplicable, 0, ""},
		{"bad low", `{"rating":"general","detail_outcome":"complete","categories":[]}`, "stop", "", 0, "output_schema_invalid"},
		{"extra field", `{"rating":"general","detail_outcome":"not_applicable","categories":[],"extra":true}`, "stop", "", 0, "output_schema_invalid"},
		{"trailing delimiter", `{"rating":"general","detail_outcome":"not_applicable","categories":[]}]`, "stop", "", 0, "output_schema_invalid"},
		{"trailing object", `{"rating":"general","detail_outcome":"not_applicable","categories":[]} {}`, "stop", "", 0, "output_schema_invalid"},
		{"refusal", `{}`, "content_filter", "", 0, "output_refused"},
		{"truncated", `{`, "length", "", 0, "output_truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, cfg := newMock(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
				writeJSON(w, 200, chatOK(tc.raw, tc.finish))
			})
			ad, err := NewContentRatingWithContract(build(t, cfg).Client, s4Chat(cfg), "v2")
			if err != nil {
				t.Fatal(err)
			}
			got, err := ad.Classify(context.Background(), testImage(64, 64))
			if tc.code != "" {
				wantClass(t, err, jobs.ClassInvalidInput, tc.code)
			} else if err != nil || got.DetailReason != tc.reason || len(got.Categories) != tc.count || !got.Summary.Valid() || got.Summary.SchemaVersion != 1 {
				t.Fatalf("result %+v err %v", got, err)
			}
			body, _, _ := m.last()
			rf := body["response_format"].(map[string]any)["json_schema"].(map[string]any)
			props := rf["schema"].(map[string]any)["properties"].(map[string]any)
			if rf["name"] != "content_rating_v2" || rf["strict"] != true || len(props) != 3 || props["detail_outcome"] == nil || body["max_tokens"] != float64(512) {
				t.Fatal("v2 wire contract not sent")
			}
			m.mu.Lock()
			n := len(m.bodies)
			m.mu.Unlock()
			if n != 1 {
				t.Fatalf("unexpected extra provider calls: %d", n)
			}
		})
	}
}
