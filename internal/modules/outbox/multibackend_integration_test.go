package outbox_test

// Multi-backend JetStream integration tests (S2 runtime): two independent
// NATS servers (A = BOOELUO_TEST_NATS_*, B = BOOELUO_TEST_NATS2_*) and a
// real PostgreSQL (BOOELUO_TEST_POSTGRES_DSN). They DELETE and recreate the
// IMAGEGRAPH_* streams on both servers: never run them concurrently with
// another suite using the same brokers.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/outbox"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func natsCfg(t *testing.T, prefix string) config.NATSConfig {
	t.Helper()
	url := os.Getenv(prefix + "_URL")
	if url == "" || os.Getenv("BOOELUO_TEST_POSTGRES_DSN") == "" || os.Getenv("BOOELUO_TEST_NATS2_URL") == "" {
		t.Skip("BOOELUO_TEST_POSTGRES_DSN, BOOELUO_TEST_NATS_URL and BOOELUO_TEST_NATS2_URL are required")
	}
	return config.NATSConfig{URL: url, User: os.Getenv(prefix + "_USER"), Password: config.NewSecret(os.Getenv(prefix + "_PASSWORD")),
		ConnectTimeout: 2 * time.Second, ReconnectWait: 100 * time.Millisecond, MaxReconnects: 3}
}

// resetBroker deletes and provisions the topology on one server.
func resetBroker(t *testing.T, nc config.NATSConfig) jetstream.JetStream {
	t.Helper()
	ctx := ctxT(t)
	conn, err := natsjs.Connect(ctx, nc, "it-admin", quiet())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	for _, s := range []string{natsjs.JobsStream, natsjs.EventsStream} {
		if err := conn.JetStream().DeleteStream(ctx, s); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	if err := natsjs.NewProvisioner(conn.JetStream(), quiet()).Provision(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}
	return conn.JetStream()
}

func pgPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	ctx := ctxT(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "itmb_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pc.MaxConns = 4
	pool, err := postgres.Connect(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	m, err := postgres.NewMigrator(pool, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	return pool
}

// world is a migrated schema with the route plan embedding -> ai/1 and
// every other step on default/1.
type world struct {
	pool  *pgxpool.Pool
	plan  messaging.RoutePlan
	sched *postgres.SchedulerStore
	asset jobs.Asset
	n     int
}

func newWorld(t *testing.T) *world {
	t.Helper()
	natsCfg(t, "BOOELUO_TEST_NATS") // skip early
	pool := pgPool(t)
	ctx := ctxT(t)
	plan, err := messaging.NewRoutePlan([]messaging.RouteSpec{messaging.LegacyDefaultSpec(), {
		Route: messaging.Route{Backend: "ai", Revision: 1}, Stream: messaging.LegacyJobsStream,
		SubjectPrefix: messaging.LegacySubjectPrefix, Steps: []string{"embedding"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewRouteStore(pool).Ensure(ctx, plan); err != nil {
		t.Fatal(err)
	}
	data := "mb-fixture"
	asset, _, err := postgres.NewAssetStore(pool).Register(ctx, jobs.AssetContent{SourceType: jobs.SourceFixture,
		StorageRef: "images/mb.png", Size: int64(len(data)), SHA256: sha256.Sum256([]byte(data))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.NewProfileStore(pool).Register(ctx, jobs.Profile{ID: jobs.P0EmbeddingProfileID,
		Capability: jobs.CapabilityEmbedding, Provider: "mock", Model: "m", ModelRevision: "1", Dimension: 8,
		PreprocessingFingerprint: "raw"}); err != nil {
		t.Fatal(err)
	}
	return &world{pool: pool, plan: plan, sched: postgres.NewRoutedSchedulerStore(pool, plan), asset: asset}
}

// dispatch creates one job per step name and queues it; "embedding" is
// routed to ai, anything else to default.
func (w *world) dispatch(t *testing.T, steps ...string) {
	t.Helper()
	ctx := ctxT(t)
	for _, st := range steps {
		w.n++
		p := jobs.Plan{Version: "t-mb-v1", Steps: []jobs.StepSpec{{Name: st, MaxAttempts: 3}}}
		if st == jobs.P0EmbeddingStep {
			p = jobs.P0EmbeddingPlan()
		}
		nj, err := p.NewJob(jobs.Submission{Principal: "it", Scope: "s", IdempotencyKey: "k" + string(rune('a'+w.n)) + st,
			AssetID: w.asset.ID, AssetRevision: w.asset.Revision})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := postgres.NewJobStore(w.pool).Create(ctx, nj); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.sched.QueueDue(ctx, 100); err != nil {
		t.Fatal(err)
	}
}

func (w *world) pending(t *testing.T, backend string) int {
	t.Helper()
	var n int
	if err := w.pool.QueryRow(ctxT(t), `SELECT count(*) FROM outbox WHERE status = 'pending' AND backend = $1`, backend).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (w *world) supervisor(t *testing.T, a, b func(context.Context) (outbox.Session, error)) *outbox.Supervisor {
	t.Helper()
	ob := postgres.NewOutboxStore(w.pool)
	da, _ := ob.ForRoute(messaging.DefaultRoute())
	ai, _ := ob.ForRoute(messaging.Route{Backend: "ai", Revision: 1})
	sup, err := outbox.NewSupervisor([]outbox.Backend{
		{Name: "default", Store: da, Open: a},
		{Name: "ai", Store: ai, Open: b},
	}, outbox.SupervisorOptions{Relay: outbox.Options{Owner: "it", BatchSize: 8, PollInterval: 20 * time.Millisecond,
		ClaimTTL: time.Minute, PublishTimeout: 2 * time.Second, MaxAttempts: 5,
		Backoff: outbox.Backoff{Base: 50 * time.Millisecond, Max: time.Second}, Logger: quiet()},
		OpenTimeout: 3 * time.Second, RetryMin: 50 * time.Millisecond, RetryMax: 200 * time.Millisecond, Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = sup.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return sup
}

func opener(nc config.NATSConfig, name string) func(context.Context) (outbox.Session, error) {
	return func(ctx context.Context) (outbox.Session, error) {
		return natsjs.OpenSession(ctx, nc, "it-outbox-"+name, natsjs.DefaultTopology(), quiet())
	}
}

func subjects(t *testing.T, js jetstream.JetStream) map[string]uint64 {
	t.Helper()
	s, err := js.Stream(ctxT(t), natsjs.JobsStream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(ctxT(t), jetstream.WithSubjectFilter(messaging.JobsSubjectPrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Subjects
}

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The default single backend keeps working through the route-scoped store
// and every row is published to it (legacy compatibility).
func TestIntegrationMultiBackendDefaultOnly(t *testing.T) {
	a := natsCfg(t, "BOOELUO_TEST_NATS")
	w := newWorld(t)
	jsA := resetBroker(t, a)
	w.dispatch(t, "metadata", "ingestion")
	ob := postgres.NewOutboxStore(w.pool)
	da, _ := ob.ForRoute(messaging.DefaultRoute())
	sess, err := natsjs.OpenSession(ctxT(t), a, "it-legacy", natsjs.DefaultTopology(), quiet())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sess.Close)
	r, err := outbox.New(da, sess, outbox.Options{Owner: "legacy", BatchSize: 8, PollInterval: time.Millisecond,
		ClaimTTL: time.Minute, PublishTimeout: 2 * time.Second, MaxAttempts: 3, Backoff: outbox.Backoff{Base: time.Second, Max: time.Second},
		Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.RunOnce(ctxT(t)); err != nil || res.Claimed != 2 {
		t.Fatalf("run = %+v, %v", res, err)
	}
	if got := subjects(t, jsA); got["imagegraph.jobs.metadata"] != 1 || got["imagegraph.jobs.ingestion"] != 1 {
		t.Fatalf("A subjects = %v", got)
	}
}

// Two independent backends: each row reaches exactly its own backend; a
// republish of the same message ID is a broker duplicate (safe duplicate
// dispatch handling on the original route).
func TestIntegrationMultiBackendRouting(t *testing.T) {
	a, b := natsCfg(t, "BOOELUO_TEST_NATS"), natsCfg(t, "BOOELUO_TEST_NATS2")
	w := newWorld(t)
	jsA, jsB := resetBroker(t, a), resetBroker(t, b)
	w.dispatch(t, "metadata", "embedding", "ingestion", "embedding")
	w.supervisor(t, opener(a, "default"), opener(b, "ai"))
	waitFor(t, "all rows published", 10*time.Second, func() bool { return w.pending(t, "default")+w.pending(t, "ai") == 0 })
	gotA, gotB := subjects(t, jsA), subjects(t, jsB)
	if gotA["imagegraph.jobs.embedding"] != 0 || gotA["imagegraph.jobs.metadata"] != 1 || gotA["imagegraph.jobs.ingestion"] != 1 {
		t.Fatalf("A subjects = %v", gotA)
	}
	if gotB["imagegraph.jobs.embedding"] != 2 || gotB["imagegraph.jobs.metadata"] != 0 || gotB["imagegraph.jobs.ingestion"] != 0 {
		t.Fatalf("B subjects = %v", gotB)
	}
	// Duplicate dispatch: the same outbox message republished on its own
	// route is dropped by the broker's duplicate window.
	var msgID, subject string
	var payload []byte
	if err := w.pool.QueryRow(ctxT(t), `SELECT message_id::text, subject, payload::text FROM outbox WHERE backend = 'ai' LIMIT 1`).
		Scan(&msgID, &subject, &payload); err != nil {
		t.Fatal(err)
	}
	ack, err := natsjs.NewPublisher(jsB).Publish(ctxT(t), subject, msgID, payload)
	if err != nil || !ack.Duplicate {
		t.Fatalf("republish = %+v, %v", ack, err)
	}
	if gotB := subjects(t, jsB); gotB["imagegraph.jobs.embedding"] != 2 {
		t.Fatalf("duplicate stored: %v", gotB)
	}
}

// Credentials of one backend do not work for another, and a backend that
// refuses authentication keeps its rows pending without falling back to
// the default backend.
func TestIntegrationMultiBackendAuthMismatchNoFallback(t *testing.T) {
	a, b := natsCfg(t, "BOOELUO_TEST_NATS"), natsCfg(t, "BOOELUO_TEST_NATS2")
	w := newWorld(t)
	jsA := resetBroker(t, a)
	resetBroker(t, b)
	wrong := b
	wrong.Password = a.Password // A's credentials against B
	if a.Password.Reveal() == b.Password.Reveal() {
		t.Skip("A and B share a password; cannot test a credential mismatch")
	}
	_, err := natsjs.OpenSession(ctxT(t), wrong, "it-wrong", natsjs.DefaultTopology(), quiet())
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "authoriz") {
		t.Fatalf("wrong credentials = %v", err)
	}
	if strings.Contains(err.Error(), a.Password.Reveal()) {
		t.Fatal("error leaks the password")
	}
	w.dispatch(t, "metadata", "embedding")
	sup := w.supervisor(t, opener(a, "default"), opener(wrong, "ai"))
	waitFor(t, "default published", 10*time.Second, func() bool { return w.pending(t, "default") == 0 })
	time.Sleep(300 * time.Millisecond)
	if w.pending(t, "ai") != 1 {
		t.Fatal("ai row was not kept pending")
	}
	if got := subjects(t, jsA); got["imagegraph.jobs.embedding"] != 0 {
		t.Fatalf("ai row fell back to default: %v", got)
	}
	var attempts int
	if err := w.pool.QueryRow(ctxT(t), `SELECT attempts FROM outbox WHERE backend = 'ai'`).Scan(&attempts); err != nil || attempts != 0 {
		t.Fatalf("attempts burnt while the backend refused: %d %v", attempts, err)
	}
	for _, st := range sup.Status() {
		if st.Name == "ai" && (st.Up || st.LastError == "") {
			t.Fatalf("ai status = %+v", st)
		}
	}
}

// tcpProxy forwards a local port to a backend; Stop simulates an outage.
type tcpProxy struct {
	addr, target string
	mu           sync.Mutex
	ln           net.Listener
	conns        []net.Conn
}

func newProxy(t *testing.T, target string) *tcpProxy {
	t.Helper()
	p := &tcpProxy{target: target}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.addr = ln.Addr().String()
	p.serve(ln)
	t.Cleanup(p.Stop)
	return p
}

func (p *tcpProxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", p.target)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, u)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(u, c); u.Close() }()
			go func() { _, _ = io.Copy(c, u); c.Close() }()
		}
	}()
}

func (p *tcpProxy) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		p.ln.Close()
		p.ln = nil
	}
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *tcpProxy) Start(t *testing.T) {
	t.Helper()
	var ln net.Listener
	var err error
	for range 50 {
		if ln, err = net.Listen("tcp", p.addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	p.serve(ln)
}

// One backend's outage does not block the other; its rows wait in
// PostgreSQL and are published after recovery.
func TestIntegrationMultiBackendOutageRecovery(t *testing.T) {
	a, b := natsCfg(t, "BOOELUO_TEST_NATS"), natsCfg(t, "BOOELUO_TEST_NATS2")
	w := newWorld(t)
	jsA, jsB := resetBroker(t, a), resetBroker(t, b)
	host := strings.TrimPrefix(b.URL, "nats://")
	proxy := newProxy(t, host)
	viaProxy := b
	viaProxy.URL = "nats://" + proxy.addr
	sup := w.supervisor(t, opener(a, "default"), opener(viaProxy, "ai"))
	w.dispatch(t, "embedding", "metadata")
	waitFor(t, "first round", 10*time.Second, func() bool { return w.pending(t, "default")+w.pending(t, "ai") == 0 })

	proxy.Stop() // outage of B
	waitFor(t, "ai down", 10*time.Second, func() bool {
		for _, st := range sup.Status() {
			if st.Name == "ai" && !st.Up {
				return true
			}
		}
		return false
	})
	w.dispatch(t, "embedding", "metadata", "embedding", "ingestion")
	waitFor(t, "default keeps publishing", 10*time.Second, func() bool { return w.pending(t, "default") == 0 })
	if w.pending(t, "ai") != 2 {
		t.Fatalf("ai pending = %d", w.pending(t, "ai"))
	}
	if got := subjects(t, jsA); got["imagegraph.jobs.embedding"] != 0 || got["imagegraph.jobs.metadata"] != 2 {
		t.Fatalf("A subjects during outage = %v", got)
	}

	proxy.Start(t) // recovery
	waitFor(t, "ai drained after recovery", 20*time.Second, func() bool { return w.pending(t, "ai") == 0 })
	if got := subjects(t, jsB); got["imagegraph.jobs.embedding"] != 3 {
		t.Fatalf("B subjects after recovery = %v", got)
	}
	var dead int
	if err := w.pool.QueryRow(ctxT(t), `SELECT count(*) FROM outbox WHERE status = 'dead'`).Scan(&dead); err != nil || dead != 0 {
		t.Fatalf("dead rows after outage = %d %v", dead, err)
	}
}
