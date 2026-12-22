package natsjs_test

import (
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
)

func TestIntegrationHealthChecks(t *testing.T) {
	conn := connect(t) // streams deleted
	ctx := testCtx(t)
	topo := natsjs.NewTopologyCheck(conn, natsjs.DefaultTopology())
	if r := natsjs.NewConnectionCheck(conn).Check(ctx); r.Status != health.StatusOK {
		t.Fatalf("nats: %+v", r)
	}
	if r := topo.Check(ctx); r.Status != health.StatusFailing || r.Code != natsjs.CodeStreamMissing {
		t.Fatalf("jetstream before provisioning: %+v", r)
	}
	if err := natsjs.NewProvisioner(conn.JetStream(), quietLog()).Provision(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}
	if r := topo.Check(ctx); r.Status != health.StatusOK {
		t.Fatalf("jetstream: %+v", r)
	}
	// Drift of the stream configuration.
	js := conn.JetStream()
	s, err := js.Stream(ctx, natsjs.JobsStream)
	if err != nil {
		t.Fatal(err)
	}
	cfg := s.CachedInfo().Config
	cfg.MaxAge = time.Hour
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if r := topo.Check(ctx); r.Status != health.StatusFailing || r.Code != natsjs.CodeStreamDrift {
		t.Fatalf("drifted stream: %+v", r)
	}
	cfg.MaxAge = natsjs.JobsStreamConfig().MaxAge
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	// A closed connection.
	conn.Close()
	if r := natsjs.NewConnectionCheck(conn).Check(ctx); r.Status != health.StatusFailing || r.Code != natsjs.CodeNATSDisconnected {
		t.Fatalf("closed connection: %+v", r)
	}
	if r := topo.Check(ctx); r.Status != health.StatusFailing || r.Code != natsjs.CodeJetStreamUnavailable {
		t.Fatalf("jetstream over a closed connection: %+v", r)
	}
}
