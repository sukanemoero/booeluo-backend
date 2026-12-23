package providers

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers/providermock"
)

// TestProviderMockServesS4Schemas: the C1 provider mock answers the region
// detection and comparison schemas with outputs the real adapters accept,
// and the OpenRouter defaults build both adapters.
func TestProviderMockServesS4Schemas(t *testing.T) {
	s := &providermock.Server{}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	c := OpenRouterDefaults(keyFile(t))
	c.Connection.BaseURL = srv.URL + "/api/v1"
	c.Connection.AllowLoopbackHTTP = true
	c.Connection.RequestTimeout = 5 * time.Second
	a := build(t, c)
	if a.Detector == nil || a.Compare == nil {
		t.Fatal("defaults must build the detector and the comparison adapter")
	}
	res, err := a.Detector.Detect(context.Background(), detectReq(800, 600))
	if err != nil || len(res.Detections) != 2 {
		t.Fatalf("detect %+v %v", res, err)
	}
	r, err := a.Compare.Compare(context.Background(), comparison.Request{A: testImage(10, 10), B: testImage(10, 10)})
	if err != nil || r.Character.Verdict != "likely_same" {
		t.Fatalf("compare %+v %v", r, err)
	}
	if n := s.Snapshot(); n.Detect != 1 || n.Compare != 1 || n.Chat != 2 || n.ImageParts != 3 {
		t.Fatalf("counts %+v", n)
	}
}
