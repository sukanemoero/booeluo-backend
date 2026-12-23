package natsjs_test

// Integration tests against a real NATS JetStream server and PostgreSQL.
// They are skipped unless both BOOELUO_TEST_NATS_URL (with
// BOOELUO_TEST_NATS_USER / BOOELUO_TEST_NATS_PASSWORD) and
// BOOELUO_TEST_POSTGRES_DSN are set.
//
// Stream names are global per NATS account, so these tests DELETE and
// recreate the IMAGEGRAPH_* streams and run serially; point them only at a
// disposable server. All NATS integration tests live in this one package so
// no other test binary touches the streams concurrently.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/outbox"
)

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func natsConfig(t *testing.T) config.NATSConfig {
	t.Helper()
	url := os.Getenv("BOOELUO_TEST_NATS_URL")
	if url == "" || os.Getenv("BOOELUO_TEST_POSTGRES_DSN") == "" {
		t.Skip("BOOELUO_TEST_NATS_URL and BOOELUO_TEST_POSTGRES_DSN are required; skipping NATS integration test")
	}
	cfg := config.NATSConfig{
		URL:            url,
		User:           os.Getenv("BOOELUO_TEST_NATS_USER"),
		Password:       config.NewSecret(os.Getenv("BOOELUO_TEST_NATS_PASSWORD")),
		ConnectTimeout: 5 * time.Second,
		ReconnectWait:  time.Second,
		MaxReconnects:  5,
	}
	if caPath := os.Getenv("BOOELUO_TEST_NATS_TLS_CA"); caPath != "" {
		b, err := os.ReadFile(caPath)
		if err != nil {
			t.Fatalf("read BOOELUO_TEST_NATS_TLS_CA: %v", err)
		}
		cfg.TLS.CAFile = caPath
		cfg.TLS.Material.CAFile = caPath
		cfg.TLS.Material.CA = b
	}
	if certPath, keyPath := os.Getenv("BOOELUO_TEST_NATS_TLS_CERT"), os.Getenv("BOOELUO_TEST_NATS_TLS_KEY"); certPath != "" && keyPath != "" {
		cb, err := os.ReadFile(certPath)
		if err != nil {
			t.Fatalf("read BOOELUO_TEST_NATS_TLS_CERT: %v", err)
		}
		kb, err := os.ReadFile(keyPath)
		if err != nil {
			t.Fatalf("read BOOELUO_TEST_NATS_TLS_KEY: %v", err)
		}
		cfg.TLS.CertFile, cfg.TLS.KeyFile = certPath, keyPath
		cfg.TLS.Material.CertFile, cfg.TLS.Material.KeyFile = certPath, keyPath
		cfg.TLS.Material.Cert, cfg.TLS.Material.Key = cb, config.NewSecret(string(kb))
	}
	return cfg
}

// connect opens a connection with clean IMAGEGRAPH_* streams.
func connect(t *testing.T) *natsjs.Conn {
	t.Helper()
	ctx := testCtx(t)
	conn, err := natsjs.Connect(ctx, natsConfig(t), "integration-test", quietLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	for _, s := range []string{natsjs.JobsStream, natsjs.EventsStream} {
		if err := conn.JetStream().DeleteStream(ctx, s); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatalf("delete stream %s: %v", s, err)
		}
	}
	return conn
}

func provisioned(t *testing.T) *natsjs.Conn {
	t.Helper()
	conn := connect(t)
	if err := natsjs.NewProvisioner(conn.JetStream(), quietLog()).Provision(testCtx(t), natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}
	return conn
}

// migratedPool returns a pool bound to a fresh migrated schema.
func migratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := testCtx(t)
	dsn := os.Getenv("BOOELUO_TEST_POSTGRES_DSN")
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "itn_" + hex.EncodeToString(b[:])
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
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

// queueDispatch creates a job for a fixture asset and queues its embedding
// step, producing one committed dispatch outbox row.
func queueDispatch(t *testing.T, pool *pgxpool.Pool) jobs.Dispatch {
	t.Helper()
	ctx := testCtx(t)
	asset, _, err := postgres.NewAssetStore(pool).Register(ctx, jobs.AssetContent{SourceType: jobs.SourceFixture,
		StorageRef: "images/cat.png", Size: 9, SHA256: sha256.Sum256([]byte("cat-bytes"))})
	if err != nil {
		t.Fatal(err)
	}
	profile := jobs.Profile{ID: "mock-embedding-v1", Capability: jobs.CapabilityEmbedding, Provider: "mock",
		Model: "sha256-mock", ModelRevision: "1", Dimension: 4, PreprocessingFingerprint: "raw-bytes-v1"}
	if _, err := postgres.NewProfileStore(pool).Register(ctx, profile); err != nil {
		t.Fatal(err)
	}
	steps := []jobs.StepSpec{{Name: "embedding", ProfileID: profile.ID, MaxAttempts: 3}}
	hash, err := jobs.JobRequest{AssetID: asset.ID, AssetRevision: asset.Revision, PlanVersion: "p0-embedding-v1",
		ProfileBindings: jobs.ProfileBindings(steps)}.Hash()
	if err != nil {
		t.Fatal(err)
	}
	js := postgres.NewJobStore(pool)
	job, _, err := js.Create(ctx, jobs.NewJob{Principal: "dev", Scope: "POST/v1/jobs", IdempotencyKey: "k1", RequestHash: hash,
		AssetID: asset.ID, AssetRevision: asset.Revision, PlanVersion: "p0-embedding-v1",
		Plan: json.RawMessage(`{"steps":[{"name":"embedding","profile":"mock-embedding-v1"}]}`), Steps: steps})
	if err != nil {
		t.Fatal(err)
	}
	st, err := js.Steps(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	d, err := postgres.NewStepStore(pool).Queue(ctx, st[0].ID, postgres.DispatchMessage(""))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func newRelay(t *testing.T, pool *pgxpool.Pool, pub outbox.Publisher, maxAttempts int) *outbox.Relay {
	t.Helper()
	r, err := outbox.New(postgres.NewOutboxStore(pool), pub, outbox.Options{Owner: "it-relay", BatchSize: 10,
		PollInterval: 100 * time.Millisecond, ClaimTTL: 30 * time.Second, PublishTimeout: 5 * time.Second,
		MaxAttempts: maxAttempts, Backoff: outbox.Backoff{Base: time.Second, Max: 10 * time.Second}, Logger: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func outboxRow(t *testing.T, pool *pgxpool.Pool, messageID string) (status string, attempts int, lastError string, due bool) {
	t.Helper()
	if err := pool.QueryRow(testCtx(t), `
		SELECT status, attempts, coalesce(last_error, ''), next_attempt_at <= clock_timestamp()
		FROM outbox WHERE message_id = $1`, messageID).Scan(&status, &attempts, &lastError, &due); err != nil {
		t.Fatal(err)
	}
	return
}

func streamMsgs(t *testing.T, conn *natsjs.Conn, stream string) uint64 {
	t.Helper()
	s, err := conn.JetStream().Stream(testCtx(t), stream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

// fetchAll pulls every available message from the embedding consumer.
func fetchAll(t *testing.T, conn *natsjs.Conn) []jetstream.Msg {
	t.Helper()
	c, err := conn.JetStream().Consumer(testCtx(t), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := c.FetchNoWait(10)
	if err != nil {
		t.Fatal(err)
	}
	var out []jetstream.Msg
	for m := range batch.Messages() {
		out = append(out, m)
	}
	if err := batch.Error(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestIntegrationProvisionIdempotentAndDrift(t *testing.T) {
	conn := connect(t)
	ctx := testCtx(t)
	js := conn.JetStream()
	p := natsjs.NewProvisioner(js, quietLog())
	topo := natsjs.DefaultTopology()

	if err := p.Verify(ctx, topo); !errors.Is(err, natsjs.ErrMissing) {
		t.Fatalf("verify before provisioning = %v, want ErrMissing", err)
	}
	for i := range 2 {
		if err := p.Provision(ctx, topo); err != nil {
			t.Fatalf("provision run %d: %v", i+1, err)
		}
	}
	if err := p.Verify(ctx, topo); err != nil {
		t.Fatalf("verify: %v", err)
	}

	// Stream drift is detected and not silently repaired.
	s, err := js.Stream(ctx, natsjs.JobsStream)
	if err != nil {
		t.Fatal(err)
	}
	drifted := s.CachedInfo().Config
	drifted.MaxAge = time.Hour
	if _, err := js.UpdateStream(ctx, drifted); err != nil {
		t.Fatal(err)
	}
	err = p.Provision(ctx, topo)
	if !errors.Is(err, natsjs.ErrIncompatible) || !strings.Contains(err.Error(), "max_age") {
		t.Fatalf("provision with drifted stream = %v", err)
	}
	if s, _ := js.Stream(ctx, natsjs.JobsStream); s.CachedInfo().Config.MaxAge != time.Hour {
		t.Fatal("drifted stream was modified")
	}
	if err := p.Verify(ctx, topo); !errors.Is(err, natsjs.ErrIncompatible) {
		t.Fatalf("verify drifted stream = %v", err)
	}
	drifted.MaxAge = natsjs.JobsStreamConfig().MaxAge
	if _, err := js.UpdateStream(ctx, drifted); err != nil {
		t.Fatal(err)
	}
	// A harmful flag (rollup headers can purge queued work) is drift too.
	drifted.AllowRollup = true
	if _, err := js.UpdateStream(ctx, drifted); err != nil {
		t.Fatal(err)
	}
	if err := p.Provision(ctx, topo); !errors.Is(err, natsjs.ErrIncompatible) || !strings.Contains(err.Error(), "allow_rollup_hdrs") {
		t.Fatalf("provision with rollup enabled = %v", err)
	}
	drifted.AllowRollup = false
	if _, err := js.UpdateStream(ctx, drifted); err != nil {
		t.Fatal(err)
	}
	if err := p.Provision(ctx, topo); err != nil {
		t.Fatalf("provision after restoring the stream: %v", err)
	}

	// A paused consumer delivers nothing: drift.
	if _, err := js.PauseConsumer(ctx, natsjs.JobsStream, natsjs.EmbeddingConsumer, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(ctx, topo); !errors.Is(err, natsjs.ErrIncompatible) || !strings.Contains(err.Error(), "pause_until") {
		t.Fatalf("verify paused consumer = %v", err)
	}
	if _, err := js.ResumeConsumer(ctx, natsjs.JobsStream, natsjs.EmbeddingConsumer); err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(ctx, topo); err != nil {
		t.Fatalf("verify resumed consumer: %v", err)
	}

	// Consumer drift likewise.
	if err := js.DeleteConsumer(ctx, natsjs.JobsStream, natsjs.EmbeddingConsumer); err != nil {
		t.Fatal(err)
	}
	cc := natsjs.EmbeddingConsumerConfig()
	cc.AckWait = 5 * time.Second
	if _, err := js.CreateConsumer(ctx, natsjs.JobsStream, cc); err != nil {
		t.Fatal(err)
	}
	err = p.Provision(ctx, topo)
	if !errors.Is(err, natsjs.ErrIncompatible) || !strings.Contains(err.Error(), "ack_wait") {
		t.Fatalf("provision with drifted consumer = %v", err)
	}
	if c, _ := js.Consumer(ctx, natsjs.JobsStream, natsjs.EmbeddingConsumer); c.CachedInfo().Config.AckWait != 5*time.Second {
		t.Fatal("drifted consumer was modified")
	}
}

// A committed outbox row is published once with Nats-Msg-Id = message_id,
// marked published after PubAck, and consumed as a valid envelope.
func TestIntegrationOutboxEndToEnd(t *testing.T) {
	conn := provisioned(t)
	pool := migratedPool(t)
	d := queueDispatch(t, pool)
	relay := newRelay(t, pool, natsjs.NewPublisher(conn.JetStream()), 5)

	res, err := relay.RunOnce(testCtx(t))
	if err != nil || res.Claimed != 1 {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	if st := relay.Stats(); st.Published != 1 || st.Duplicates != 0 {
		t.Fatalf("stats = %+v", st)
	}
	if status, attempts, _, _ := outboxRow(t, pool, d.MessageID); status != "published" || attempts != 0 {
		t.Fatalf("row = %s %d", status, attempts)
	}
	if res, _ := relay.RunOnce(testCtx(t)); res.Claimed != 0 {
		t.Fatal("published row claimed again")
	}

	msgs := fetchAll(t, conn)
	if len(msgs) != 1 {
		t.Fatalf("consumed %d messages", len(msgs))
	}
	m := msgs[0]
	if got := m.Headers().Get(jetstream.MsgIDHeader); got != d.MessageID {
		t.Fatalf("Nats-Msg-Id = %q, want %q", got, d.MessageID)
	}
	env, err := messaging.DecodeDispatch(m.Subject(), m.Data())
	if err != nil {
		t.Fatalf("decode consumed message: %v", err)
	}
	if env.MessageID != d.MessageID || env.JobID != d.JobID || env.StepID != d.StepID || env.DispatchGeneration != d.DispatchGeneration ||
		env.AssetID != d.AssetID || env.ProfileID != d.ProfileID || m.Subject() != "imagegraph.jobs.embedding" {
		t.Fatalf("envelope = %+v", env)
	}
	if err := m.DoubleAck(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if n := streamMsgs(t, conn, natsjs.JobsStream); n != 0 {
		t.Fatalf("work-queue stream still holds %d messages after ack", n)
	}
}

// Publisher crash after PubAck and before the database mark: the claim
// expires, the row is republished with the same Nats-Msg-Id and the broker
// drops the duplicate inside its window; the row ends published and the
// stream holds one message. Outside the window (or after redelivery) a
// duplicate would reach consumers, which must be idempotent.
func TestIntegrationOutboxRepublishAfterPubAckDeduplicated(t *testing.T) {
	conn := provisioned(t)
	pool := migratedPool(t)
	d := queueDispatch(t, pool)
	ctx := testCtx(t)
	store := postgres.NewOutboxStore(pool)
	pub := natsjs.NewPublisher(conn.JetStream())

	recs, err := store.Claim(ctx, "crashed-publisher", 1, time.Second)
	if err != nil || len(recs) != 1 {
		t.Fatalf("claim = %v, %v", recs, err)
	}
	ack, err := pub.Publish(ctx, recs[0].Subject, recs[0].MessageID, recs[0].Payload)
	if err != nil || ack.Duplicate || ack.Stream != natsjs.JobsStream {
		t.Fatalf("first publish = %+v, %v", ack, err)
	}
	// "Crash": no MarkPublished. Wait in database time for the claim to
	// expire.
	deadline := time.Now().Add(time.Minute)
	for {
		var expired bool
		if err := pool.QueryRow(ctx, `SELECT claim_expires_at <= clock_timestamp() FROM outbox WHERE message_id = $1`, d.MessageID).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		if expired {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("claim did not expire")
		}
		time.Sleep(100 * time.Millisecond)
	}

	relay := newRelay(t, pool, pub, 5)
	if res, err := relay.RunOnce(ctx); err != nil || res.Claimed != 1 {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	if st := relay.Stats(); st.Published != 1 || st.Duplicates != 1 {
		t.Fatalf("stats = %+v (want the republish acknowledged as duplicate)", st)
	}
	if status, _, _, _ := outboxRow(t, pool, d.MessageID); status != "published" {
		t.Fatalf("row status = %s", status)
	}
	if n := streamMsgs(t, conn, natsjs.JobsStream); n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
	msgs := fetchAll(t, conn)
	if len(msgs) != 1 {
		t.Fatalf("consumed %d messages, want 1", len(msgs))
	}
	if err := msgs[0].DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	// Deduplication is by message ID within the window, independent of
	// work-queue removal.
	if ack, err := pub.Publish(ctx, recs[0].Subject, recs[0].MessageID, recs[0].Payload); err != nil || !ack.Duplicate {
		t.Fatalf("republish after ack = %+v, %v", ack, err)
	}
}

// NATS unavailable: the row stays pending with a recorded attempt and a
// backoff in database time; after max attempts it is dead. Nothing is
// marked published without a PubAck.
func TestIntegrationOutboxNATSUnavailable(t *testing.T) {
	conn := provisioned(t)
	pool := migratedPool(t)
	d := queueDispatch(t, pool)
	ctx := testCtx(t)

	down, err := natsjs.Connect(ctx, natsConfig(t), "integration-test-down", quietLog())
	if err != nil {
		t.Fatal(err)
	}
	down.Close() // broker unreachable from this publisher
	relay := newRelay(t, pool, natsjs.NewPublisher(down.JetStream()), 2)

	if res, err := relay.RunOnce(ctx); err != nil || res.Claimed != 1 || !res.Interrupted {
		t.Fatalf("RunOnce = %+v, %v", res, err)
	}
	status, attempts, lastErr, due := outboxRow(t, pool, d.MessageID)
	if status != "pending" || attempts != 1 || due || !strings.Contains(lastErr, "closed") {
		t.Fatalf("row after failure = %s attempts=%d due=%v err=%q", status, attempts, due, lastErr)
	}
	if res, _ := relay.RunOnce(ctx); res.Claimed != 0 {
		t.Fatal("row retried before its backoff elapsed")
	}
	if _, err := pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = clock_timestamp() WHERE message_id = $1`, d.MessageID); err != nil {
		t.Fatal(err)
	}
	if _, err := relay.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if status, attempts, _, _ := outboxRow(t, pool, d.MessageID); status != "dead" || attempts != 2 {
		t.Fatalf("row after max attempts = %s %d", status, attempts)
	}
	if st := relay.Stats(); st.Failed != 1 || st.Dead != 1 || st.Published != 0 {
		t.Fatalf("stats = %+v", st)
	}
	if n := streamMsgs(t, conn, natsjs.JobsStream); n != 0 {
		t.Fatalf("stream holds %d messages", n)
	}
}

// A malformed (poison) row is marked dead and never published.
func TestIntegrationOutboxPoisonRejected(t *testing.T) {
	conn := provisioned(t)
	pool := migratedPool(t)
	d := queueDispatch(t, pool)
	ctx := testCtx(t)
	if _, err := pool.Exec(ctx, `UPDATE outbox SET payload = payload || '{"image_url":"http://x"}' WHERE message_id = $1`, d.MessageID); err != nil {
		t.Fatal(err)
	}
	relay := newRelay(t, pool, natsjs.NewPublisher(conn.JetStream()), 5)
	if _, err := relay.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	status, attempts, lastErr, _ := outboxRow(t, pool, d.MessageID)
	if status != "dead" || attempts != 1 || !strings.Contains(lastErr, "malformed") {
		t.Fatalf("poison row = %s %d %q", status, attempts, lastErr)
	}
	if n := streamMsgs(t, conn, natsjs.JobsStream); n != 0 {
		t.Fatalf("poison message reached the stream (%d messages)", n)
	}

	// The consumer-side decoder rejects the same bytes.
	var payload string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM outbox WHERE message_id = $1`, d.MessageID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if _, err := messaging.DecodeDispatch("imagegraph.jobs.embedding", []byte(payload)); !errors.Is(err, messaging.ErrInvalidMessage) {
		t.Fatalf("decode poison = %v", err)
	}
}

// Publish errors from a real server are classified as documented.
func TestIntegrationPublishErrorClasses(t *testing.T) {
	conn := provisioned(t)
	ctx := testCtx(t)
	js := conn.JetStream()
	pub := natsjs.NewPublisher(js)

	// Message larger than the stream's max message size: row-specific.
	_, err := pub.Publish(ctx, "imagegraph.jobs.embedding", messaging.NewTraceID(), make([]byte, 20<<10))
	if !errors.Is(err, messaging.ErrMessageRejected) {
		t.Fatalf("oversized message = %v, want ErrMessageRejected", err)
	}

	// Subject captured by a different stream than expected: unusable.
	_, err = js.PublishMsg(ctx, &nats.Msg{Subject: "imagegraph.events.x", Data: []byte("{}")}, jetstream.WithExpectStream(natsjs.JobsStream))
	if err == nil || !errors.Is(natsjs.ClassifyPublishError(err), messaging.ErrBrokerUnusable) {
		t.Fatalf("stream mismatch = %v, want ErrBrokerUnusable", err)
	}

	// Stream missing: unusable.
	if err := js.DeleteStream(ctx, natsjs.JobsStream); err != nil {
		t.Fatal(err)
	}
	_, err = pub.Publish(ctx, "imagegraph.jobs.embedding", messaging.NewTraceID(), []byte("{}"))
	if !errors.Is(err, messaging.ErrBrokerUnusable) {
		t.Fatalf("missing stream = %v, want ErrBrokerUnusable", err)
	}
}

// The relay stops with ErrBrokerUnusable when the stream is missing, counts
// no attempt and releases the row.
func TestIntegrationOutboxStopsWhenTopologyMissing(t *testing.T) {
	conn := provisioned(t)
	pool := migratedPool(t)
	d := queueDispatch(t, pool)
	ctx := testCtx(t)
	if err := conn.JetStream().DeleteStream(ctx, natsjs.JobsStream); err != nil {
		t.Fatal(err)
	}
	relay := newRelay(t, pool, natsjs.NewPublisher(conn.JetStream()), 5)
	if err := relay.Run(ctx); !errors.Is(err, messaging.ErrBrokerUnusable) {
		t.Fatalf("Run = %v, want ErrBrokerUnusable", err)
	}
	status, attempts, _, due := outboxRow(t, pool, d.MessageID)
	var claimed bool
	if err := pool.QueryRow(ctx, `SELECT claimed_by IS NOT NULL FROM outbox WHERE message_id = $1`, d.MessageID).Scan(&claimed); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 0 || !due || claimed {
		t.Fatalf("row = %s attempts=%d due=%v claimed=%v", status, attempts, due, claimed)
	}
}

// A broker provisioned before the metadata consumer existed (embedding and
// ingestion only) fails verification until `migrate -provision-nats` adds
// the missing consumer without touching the others; metadata dispatches
// reach only the metadata consumer.
func TestIntegrationProvisionAddsMetadataConsumer(t *testing.T) {
	conn := connect(t)
	ctx := testCtx(t)
	js := conn.JetStream()
	p := natsjs.NewProvisioner(js, quietLog())
	old := natsjs.DefaultTopology()
	old.Consumers = old.Consumers[:0]
	for _, c := range natsjs.DefaultTopology().Consumers {
		if c.Config.Durable != natsjs.MetadataConsumer {
			old.Consumers = append(old.Consumers, c)
		}
	}
	if len(old.Consumers) != len(natsjs.DefaultTopology().Consumers)-1 {
		t.Fatalf("old topology consumers = %d", len(old.Consumers))
	}
	if err := p.Provision(ctx, old); err != nil {
		t.Fatal(err)
	}
	before, err := js.Consumer(ctx, natsjs.JobsStream, natsjs.IngestionConsumer)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(ctx, natsjs.DefaultTopology()); !errors.Is(err, natsjs.ErrMissing) {
		t.Fatalf("verify without the metadata consumer = %v, want ErrMissing", err)
	}
	if err := p.Provision(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatal(err)
	}
	after, err := js.Consumer(ctx, natsjs.JobsStream, natsjs.IngestionConsumer)
	if err != nil || !after.CachedInfo().Created.Equal(before.CachedInfo().Created) {
		t.Fatalf("ingestion consumer was recreated: %v", err)
	}
	mc, err := js.Consumer(ctx, natsjs.JobsStream, natsjs.MetadataConsumer)
	if err != nil {
		t.Fatal(err)
	}
	if d := natsjs.ConsumerDrift(natsjs.MetadataConsumerConfig(), mc.CachedInfo().Config); len(d) != 0 {
		t.Fatalf("metadata consumer drift: %v", d)
	}

	if _, err := js.Publish(ctx, messaging.JobsSubject(jobs.P1MetadataStep), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{natsjs.IngestionConsumer, natsjs.EmbeddingConsumer} {
		c, _ := js.Consumer(ctx, natsjs.JobsStream, name)
		if n := c.CachedInfo().NumPending; n != 0 {
			t.Fatalf("%s sees %d metadata messages", name, n)
		}
	}
	src, err := natsjs.NewPullConsumer(ctx, js, natsjs.JobsStream, natsjs.MetadataConsumer)
	if err != nil {
		t.Fatal(err)
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ds, err := src.Fetch(fctx, 1)
	if err != nil || len(ds) != 1 {
		t.Fatalf("metadata consumer fetched %d (%v)", len(ds), err)
	}
}
