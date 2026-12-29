package federation

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func handoffFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "handoff", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestHandoffSearchWireRequests(t *testing.T) {
	for _, name := range []string{
		"search-stored.request.json",
		"search-text.request.json",
		"search-image.request.json",
		"search-legacy.invalid.json",
	} {
		t.Run(name, func(t *testing.T) {
			var req CoreSearchRequest
			dec := json.NewDecoder(bytes.NewReader(handoffFixture(t, name)))
			dec.DisallowUnknownFields()
			err := dec.Decode(&req)
			if err == nil {
				err = req.Validate()
			}
			if name == "search-legacy.invalid.json" {
				if err == nil {
					t.Fatal("obsolete wire shape accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := dec.Decode(new(any)); err != io.EOF {
				t.Fatal("trailing JSON")
			}
		})
	}
}

func TestHandoffSearchWireResponses(t *testing.T) {
	t.Run("search-text.response.json", func(t *testing.T) {
		a, b := 0.99, 0.2
		result := CoreSearchResult{
			SearchMode:            "text_query",
			QueryRepresentation:   "embedding",
			ProfileResourceID:     21,
			ProfileRevisionID:     42,
			VectorSpaceCompatible: true,
			Complete:              true,
			Stages: CoreSearchStageMetrics{
				QueryEmbeddingStatus: "succeeded",
				RetrievalStatus:      "succeeded",
				RerankStatus:         "applied",
				CandidatesScanned:    2,
				CandidatesAuthorized: 2,
				RerankInputCount:     2,
			},
			Hits: []CoreSearchHit{
				{PostID: 102, RetrievalDistance: 0.25, RerankScore: &a, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
				{PostID: 101, RetrievalDistance: 0.1, RerankScore: &b, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
			},
		}
		assertJSONMatchesFixture(t, result, "search-text.response.json")
	})

	t.Run("search-stored.response.json", func(t *testing.T) {
		result := CoreSearchResult{
			SearchMode:            "stored_vector",
			QueryRepresentation:   "embedding",
			ProfileResourceID:     21,
			ProfileRevisionID:     42,
			VectorSpaceCompatible: true,
			Complete:              true,
			Stages: CoreSearchStageMetrics{
				QueryEmbeddingStatus: "not_used",
				RetrievalStatus:      "succeeded",
				RerankStatus:         "disabled",
				CandidatesScanned:    2,
				CandidatesAuthorized: 2,
			},
			Hits: []CoreSearchHit{
				{PostID: 101, RetrievalDistance: 0.1, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
				{PostID: 102, RetrievalDistance: 0.25, ProducerProfileResourceID: 11, ProducerProfileRevisionID: 31},
			},
		}
		assertJSONMatchesFixture(t, result, "search-stored.response.json")
	})
}

func TestHandoffGraphWire(t *testing.T) {
	var req NativeGraphRequest
	dec := json.NewDecoder(bytes.NewReader(handoffFixture(t, "graph.request.json")))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		t.Fatal(err)
	}
	if err := req.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatal("trailing JSON")
	}

	result := NativeGraphResult{
		ProfileResourceID: 21,
		ProfileRevisionID: 42,
		Representation:    "embedding",
		Complete:          true,
		Nodes: []NativeGraphNode{
			{PostID: 100, X: 0, Y: 0, Origin: true},
			{PostID: 101, X: 0.1, Y: 0.2},
		},
		Edges: []NativeGraphEdge{
			{SourcePostID: 100, TargetPostID: 101, Distance: 0.1},
		},
	}
	assertJSONMatchesFixture(t, result, "graph.response.json")
}

func assertJSONMatchesFixture(t *testing.T, v any, name string) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var got, want any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(handoffFixture(t, name), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("serialized JSON differs from %s:\ngot:  %s\nwant: %s", name, string(raw), string(handoffFixture(t, name)))
	}
}
