package natsjs_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
)

// Live Rootless Podman NATS 2.15.3 mTLS verify_and_map, JetStream AES
// encryption, role-specific ACL enforcement, and untrusted client cert
// rejection tests. Driven by tests/deployment/live-mtls-integration.sh:
//
//	BOOELUO_TEST_NATS_MTLS_URL             tls://localhost:<port>
//	BOOELUO_TEST_NATS_MTLS_PKI_DIR         directory containing ca.crt and <role>.{crt,key}
//	BOOELUO_TEST_NATS_MTLS_UNTRUSTED_CERT  client cert signed by an untrusted CA
//	BOOELUO_TEST_NATS_MTLS_UNTRUSTED_KEY   key for the untrusted client cert
func loadMTLSNATSConfig(t *testing.T, role config.Role, tlsURL, caFile, certFile, keyFile string) config.NATSConfig {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	yamlCfg := "postgres:\n  host: unused\n  database: d\n  user: u\n  password: unused\n" +
		"nats:\n" +
		"  url: " + tlsURL + "\n" +
		"  tls:\n" +
		"    ca_file: " + caFile + "\n" +
		"    cert_file: " + certFile + "\n" +
		"    key_file: " + keyFile + "\n"
	if err := os.WriteFile(path, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := config.LoadOptions{Role: role, Path: path}
	if role == config.RoleMigrate {
		opts.AlsoRequire = []config.Dependency{config.DependencyNATS}
	}
	cfg, err := config.Load(opts)
	if err != nil {
		t.Fatalf("config.Load(%s): %v", role, err)
	}
	cfg.NATS.ConnectTimeout = 5 * time.Second
	cfg.NATS.ReconnectWait = 500 * time.Millisecond
	cfg.NATS.MaxReconnects = 2
	return cfg.NATS
}

func TestNATSVerifyAndMapACLEnforcement(t *testing.T) {
	tlsURL := os.Getenv("BOOELUO_TEST_NATS_MTLS_URL")
	if tlsURL == "" {
		t.Skip("BOOELUO_TEST_NATS_MTLS_URL is not set; skipping NATS mTLS/ACL integration test")
	}
	pkiDir := os.Getenv("BOOELUO_TEST_NATS_MTLS_PKI_DIR")
	untrustedCert := os.Getenv("BOOELUO_TEST_NATS_MTLS_UNTRUSTED_CERT")
	untrustedKey := os.Getenv("BOOELUO_TEST_NATS_MTLS_UNTRUSTED_KEY")
	if pkiDir == "" || untrustedCert == "" || untrustedKey == "" {
		t.Fatal("BOOELUO_TEST_NATS_MTLS_PKI_DIR, UNTRUSTED_CERT, and UNTRUSTED_KEY are required with BOOELUO_TEST_NATS_MTLS_URL")
	}
	caFile := filepath.Join(pkiDir, "ca.crt")
	roleCfg := func(role config.Role, certName string) config.NATSConfig {
		return loadMTLSNATSConfig(t, role, tlsURL, caFile,
			filepath.Join(pkiDir, certName+".crt"),
			filepath.Join(pkiDir, certName+".key"))
	}

	ctx := testCtx(t)

	// 1. Provisioner (CN=nats_provision,O=booeluo-local) provisions JetStream topology.
	provConn, err := natsjs.Connect(ctx, roleCfg(config.RoleMigrate, "provision"), "mtls-provision", quietLog())
	if err != nil {
		t.Fatalf("provisioner connect: %v", err)
	}
	defer provConn.Close()
	for _, s := range []string{natsjs.JobsStream, natsjs.EventsStream} {
		if err := provConn.JetStream().DeleteStream(ctx, s); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatalf("clean stream %s: %v", s, err)
		}
	}
	if err := natsjs.NewProvisioner(provConn.JetStream(), quietLog()).Provision(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatalf("provision DefaultTopology: %v", err)
	}

	// 2. Outbox (CN=nats_outbox,O=booeluo-local): can verify topology and publish jobs,
	//    MUST be rejected on JetStream admin create/delete.
	outboxConn, err := natsjs.Connect(ctx, roleCfg(config.RoleOutbox, "outbox"), "mtls-outbox", quietLog())
	if err != nil {
		t.Fatalf("outbox connect: %v", err)
	}
	defer outboxConn.Close()
	if err := natsjs.NewProvisioner(outboxConn.JetStream(), quietLog()).Verify(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatalf("outbox Verify(DefaultTopology): %v", err)
	}
	ack, err := natsjs.NewPublisher(outboxConn.JetStream()).Publish(ctx, "imagegraph.jobs.embedding", "mtls-msg-1", []byte(`{"test":"mtls"}`))
	if err != nil {
		t.Fatalf("outbox publish: %v", err)
	}
	if ack.Stream != natsjs.JobsStream || ack.Sequence == 0 {
		t.Fatalf("unexpected PubAck: %+v", ack)
	}

	shortCtx, shortCancel := context.WithTimeout(ctx, 2*time.Second)
	defer shortCancel()
	if _, err := outboxConn.JetStream().CreateStream(shortCtx, jetstream.StreamConfig{Name: "UNAUTHORIZED_STREAM", Subjects: []string{"unauth.>"}}); err == nil {
		t.Fatal("outbox was allowed to create a JetStream stream (unauthorized JetStream admin)")
	}
	shortCtx2, shortCancel2 := context.WithTimeout(ctx, 2*time.Second)
	defer shortCancel2()
	if err := outboxConn.JetStream().DeleteStream(shortCtx2, natsjs.JobsStream); err == nil {
		t.Fatal("outbox was allowed to delete IMAGEGRAPH_JOBS stream (unauthorized JetStream admin)")
	}

	// 3. Worker-embedding (CN=nats_worker_embedding,O=booeluo-local): can verify topology,
	//    fetch/ack its own consumer, MUST be rejected on JetStream admin and other workers' consumers.
	embConn, err := natsjs.Connect(ctx, roleCfg(config.RoleWorkerEmbedding, "worker-embedding"), "mtls-worker-embedding", quietLog())
	if err != nil {
		t.Fatalf("worker-embedding connect: %v", err)
	}
	defer embConn.Close()
	if err := natsjs.NewProvisioner(embConn.JetStream(), quietLog()).Verify(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatalf("worker-embedding Verify(DefaultTopology): %v", err)
	}
	embConsumer, err := natsjs.NewPullConsumer(ctx, embConn.JetStream(), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		t.Fatalf("worker-embedding NewPullConsumer: %v", err)
	}
	fetchCtx, fetchCancel := context.WithTimeout(ctx, 5*time.Second)
	defer fetchCancel()
	deliveries, err := embConsumer.Fetch(fetchCtx, 1)
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("worker-embedding Fetch: len=%d err=%v", len(deliveries), err)
	}
	if err := deliveries[0].Ack(ctx); err != nil {
		t.Fatalf("worker-embedding Ack: %v", err)
	}

	// Worker-embedding cannot delete/create streams.
	shortCtx3, shortCancel3 := context.WithTimeout(ctx, 2*time.Second)
	defer shortCancel3()
	if err := embConn.JetStream().DeleteStream(shortCtx3, natsjs.JobsStream); err == nil {
		t.Fatal("worker-embedding was allowed to delete IMAGEGRAPH_JOBS stream")
	}

	// 4. Cross-worker ACL denial: worker-metadata cannot pull worker-embedding's queue.
	metaConn, err := natsjs.Connect(ctx, roleCfg(config.RoleOutbox, "worker-metadata"), "mtls-worker-metadata", quietLog())
	if err != nil {
		t.Fatalf("worker-metadata connect: %v", err)
	}
	defer metaConn.Close()
	if err := natsjs.NewProvisioner(metaConn.JetStream(), quietLog()).Verify(ctx, natsjs.DefaultTopology()); err != nil {
		t.Fatalf("worker-metadata Verify(DefaultTopology): %v", err)
	}
	// Publish another embedding job so a permitted fetch would return immediately.
	if _, err := natsjs.NewPublisher(outboxConn.JetStream()).Publish(ctx, "imagegraph.jobs.embedding", "mtls-msg-2", []byte(`{"test":"cross-role"}`)); err != nil {
		t.Fatalf("outbox publish second message: %v", err)
	}
	wrongConsumer, err := natsjs.NewPullConsumer(ctx, metaConn.JetStream(), natsjs.JobsStream, natsjs.EmbeddingConsumer)
	if err != nil {
		t.Fatalf("bind consumer info for cross-role check: %v", err)
	}
	denyCtx, denyCancel := context.WithTimeout(ctx, 2*time.Second)
	defer denyCancel()
	got, fetchErr := wrongConsumer.Fetch(denyCtx, 1)
	if len(got) > 0 {
		t.Fatalf("worker-metadata was allowed to fetch %d message(s) from worker-embedding consumer", len(got))
	}
	_ = fetchErr

	// 5. Untrusted client certificate is rejected by NATS verify_and_map TLS.
	untrustedCfg := loadMTLSNATSConfig(t, config.RoleOutbox, tlsURL, caFile, untrustedCert, untrustedKey)
	badConn, err := natsjs.Connect(ctx, untrustedCfg, "mtls-untrusted", quietLog())
	if err == nil {
		badConn.Close()
		t.Fatal("NATS accepted untrusted client certificate")
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "certificate") && !strings.Contains(msg, "authorization") &&
		!strings.Contains(msg, "eof") && !strings.Contains(msg, "tls") && !strings.Contains(msg, "closed") {
		t.Fatalf("unexpected error for untrusted NATS client cert: %v", err)
	}
}
