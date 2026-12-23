package natsjs

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
	"github.com/sukanemoero/booeluo-backend/internal/modules/outbox"
)

func writeCertFiles(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "booeluo-test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder})
	caFile, certFile, keyFile = filepath.Join(dir, "ca.pem"), filepath.Join(dir, "c.pem"), filepath.Join(dir, "c.key")
	for p, b := range map[string][]byte{caFile: certPEM, certFile: certPEM, keyFile: keyPEM} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return caFile, certFile, keyFile
}

func baseConfig() config.NATSConfig {
	return config.NATSConfig{URL: "nats://127.0.0.1:4222", User: "processing", Password: config.NewSecret("pw-secret"),
		ConnectTimeout: 5 * time.Second, ReconnectWait: 2 * time.Second, MaxReconnects: 60}
}

func TestTLSConfig(t *testing.T) {
	cfg := baseConfig()
	tc, err := TLSConfig(cfg)
	if err != nil || tc != nil {
		t.Fatalf("plain nats:// must not use TLS: %v %v", tc, err)
	}

	cfg.TLS.CAFile = "/x"
	if _, err := TLSConfig(cfg); err == nil {
		t.Fatal("TLS files with nats:// accepted")
	}
	cfg = baseConfig()
	cfg.TLS.CA = config.NewSecret("inline")
	if _, err := TLSConfig(cfg); err == nil {
		t.Fatal("inline TLS material with nats:// accepted")
	}

	cfg = baseConfig()
	cfg.URL = "tls://nats.example:4222"
	tc, err = TLSConfig(cfg)
	if err != nil || tc == nil || tc.RootCAs != nil || len(tc.Certificates) != 0 || tc.MinVersion < 0x0303 {
		t.Fatalf("tls:// system trust: %+v %v", tc, err)
	}

	// Material resolved by config.Load (files, inline PEM or a TLS
	// directory all end up here).
	caPath, certPath, keyPath := writeCertFiles(t)
	read := func(p string) []byte {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	m := config.TLSMaterial{CA: read(caPath), Cert: read(certPath), Key: config.NewSecret(string(read(keyPath)))}
	cfg.TLS = config.NATSTLSConfig{ServerName: "nats.internal", Material: m}
	tc, err = TLSConfig(cfg)
	if err != nil {
		t.Fatalf("full TLS: %v", err)
	}
	if tc.RootCAs == nil || len(tc.Certificates) != 1 || tc.ServerName != "nats.internal" || tc.InsecureSkipVerify {
		t.Fatalf("full TLS config = %+v", tc)
	}

	bad := cfg
	bad.TLS.Material.CA = read(keyPath) // not a certificate
	if _, err := TLSConfig(bad); err == nil || !strings.Contains(err.Error(), "no PEM certificate") {
		t.Fatalf("bad CA: %v", err)
	}
	bad = cfg
	bad.TLS.Material.Key = config.Secret{}
	if _, err := TLSConfig(bad); err == nil {
		t.Fatal("cert without key accepted")
	}
	bad = cfg
	bad.TLS.Material.Key = config.NewSecret(string(read(certPath))) // mismatched key
	if _, err := TLSConfig(bad); err == nil || strings.Contains(err.Error(), "PRIVATE KEY") {
		t.Fatalf("bad key: %v", err)
	}
}

func TestOptions(t *testing.T) {
	cfg := baseConfig()
	opts, err := Options(cfg, "outbox")
	if err != nil {
		t.Fatal(err)
	}
	var o nats.Options
	for _, f := range opts {
		if err := f(&o); err != nil {
			t.Fatal(err)
		}
	}
	if o.Name != "outbox" || o.User != "processing" || o.Password != "pw-secret" || o.Timeout != 5*time.Second ||
		o.ReconnectWait != 2*time.Second || o.MaxReconnect != 60 || o.ReconnectBufSize != -1 || o.Secure || o.TLSConfig != nil ||
		!o.IgnoreDiscoveredServers {
		t.Fatalf("options = %+v", o)
	}

	cfg.URL = "tls://nats:4222"
	opts, err = Options(cfg, "outbox")
	if err != nil {
		t.Fatal(err)
	}
	o = nats.Options{}
	for _, f := range opts {
		_ = f(&o)
	}
	if !o.Secure || o.TLSConfig == nil {
		t.Fatal("tls:// must enable TLS")
	}

	if _, err := Options(cfg, ""); err == nil {
		t.Fatal("empty name accepted")
	}
	cfg.Password = config.Secret{}
	if _, err := Options(cfg, "outbox"); err == nil {
		t.Fatal("missing password accepted")
	}
}

func TestStreamForSubject(t *testing.T) {
	for subject, want := range map[string]string{
		"imagegraph.jobs.embedding":   JobsStream,
		"imagegraph.events.job":       EventsStream,
		"imagegraph.events.job.state": EventsStream,
		"imagegraph.jobs.a.b":         "",
		"imagegraph.other":            "",
		"imagegraph.jobs.":            "",
		"imagegraph.events.":          "",
	} {
		got, ok := StreamForSubject(subject)
		if got != want || ok != (want != "") {
			t.Errorf("StreamForSubject(%q) = %q, %v; want %q", subject, got, ok, want)
		}
	}
}

func TestTopologyBounds(t *testing.T) {
	// Longest gap between two publishes of the same outbox row.
	gap := max(config.MaxOutboxClaimTTL, config.MaxOutboxBackoffCap) + config.MaxOutboxPublishTimeout +
		config.MaxOutboxPollInterval + outbox.DefaultStoreTimeout
	if DuplicateWindow <= gap {
		t.Fatalf("duplicate window %s must exceed the longest retry gap %s", DuplicateWindow, gap)
	}
	for _, s := range DefaultTopology().Streams {
		if s.MaxBytes <= 0 || s.MaxAge <= 0 || s.MaxMsgSize <= 0 || s.MaxMsgs <= 0 || s.Storage != jetstream.FileStorage {
			t.Errorf("stream %s is not bounded: %+v", s.Name, s)
		}
	}
	for _, spec := range DefaultTopology().Consumers {
		c := spec.Config
		if c.AckPolicy != jetstream.AckExplicitPolicy || c.MaxDeliver < 1 || c.MaxAckPending < 1 || c.AckWait <= 0 || c.DeliverSubject != "" {
			t.Errorf("consumer config not bounded explicit-ack pull: %+v", c)
		}
	}
	if JobsStreamConfig().Retention != jetstream.WorkQueuePolicy || EventsStreamConfig().Retention != jetstream.LimitsPolicy {
		t.Error("retention policies")
	}
}

func TestStreamDrift(t *testing.T) {
	want := JobsStreamConfig()
	got := want
	// Unmanaged fields and subject order are ignored; 0 and 1 replicas are
	// equivalent.
	got.Description, got.Replicas, got.Metadata = "changed", 0, map[string]string{"_nats.level": "1"}
	if d := StreamDrift(want, got); len(d) != 0 {
		t.Fatalf("identical config reported drift: %v", d)
	}
	cases := map[string]func(c *jetstream.StreamConfig){
		"max_age":                 func(c *jetstream.StreamConfig) { c.MaxAge = time.Hour },
		"retention":               func(c *jetstream.StreamConfig) { c.Retention = jetstream.LimitsPolicy },
		"subjects":                func(c *jetstream.StreamConfig) { c.Subjects = []string{"imagegraph.jobs.>"} },
		"max_msgs_per_subject":    func(c *jetstream.StreamConfig) { c.MaxMsgsPerSubject = 1 },
		"discard_new_per_subject": func(c *jetstream.StreamConfig) { c.DiscardNewPerSubject = true },
		"allow_rollup_hdrs":       func(c *jetstream.StreamConfig) { c.AllowRollup = true },
		"deny_purge":              func(c *jetstream.StreamConfig) { c.DenyPurge = true },
		"deny_delete":             func(c *jetstream.StreamConfig) { c.DenyDelete = true },
		"allow_direct":            func(c *jetstream.StreamConfig) { c.AllowDirect = true },
		"max_consumers":           func(c *jetstream.StreamConfig) { c.MaxConsumers = 1 },
		"compression":             func(c *jetstream.StreamConfig) { c.Compression = jetstream.S2Compression },
		"placement":               func(c *jetstream.StreamConfig) { c.Placement = &jetstream.Placement{Cluster: "other"} },
		"allow_msg_ttl":           func(c *jetstream.StreamConfig) { c.AllowMsgTTL = true },
		"duplicate_window":        func(c *jetstream.StreamConfig) { c.Duplicates = time.Minute },
	}
	for field, mutate := range cases {
		got := want
		mutate(&got)
		d := StreamDrift(want, got)
		if len(d) != 1 || !strings.HasPrefix(d[0], field+":") {
			t.Errorf("%s: drift = %v", field, d)
		}
	}
	// An empty placement equals none.
	got = want
	got.Placement = &jetstream.Placement{}
	if d := StreamDrift(want, got); len(d) != 0 {
		t.Errorf("empty placement: %v", d)
	}
}

func TestConsumerDrift(t *testing.T) {
	want := EmbeddingConsumerConfig()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := want
	past := now.Add(-time.Hour)
	got.Name, got.Description, got.PauseUntil = "worker-embedding", "changed", &past
	if d := consumerDrift(want, got, now); len(d) != 0 {
		t.Fatalf("identical config (pause in the past) reported drift: %v", d)
	}
	future := now.Add(time.Hour)
	cases := map[string]func(c *jetstream.ConsumerConfig){
		"ack_wait":           func(c *jetstream.ConsumerConfig) { c.AckWait = time.Second },
		"max_deliver":        func(c *jetstream.ConsumerConfig) { c.MaxDeliver = -1 },
		"deliver_subject":    func(c *jetstream.ConsumerConfig) { c.DeliverSubject = "push.inbox" },
		"headers_only":       func(c *jetstream.ConsumerConfig) { c.HeadersOnly = true },
		"pause_until":        func(c *jetstream.ConsumerConfig) { c.PauseUntil = &future },
		"inactive_threshold": func(c *jetstream.ConsumerConfig) { c.InactiveThreshold = time.Minute },
		"mem_storage":        func(c *jetstream.ConsumerConfig) { c.MemoryStorage = true },
		"max_expires":        func(c *jetstream.ConsumerConfig) { c.MaxRequestExpires = time.Hour },
		"max_bytes":          func(c *jetstream.ConsumerConfig) { c.MaxRequestMaxBytes = 1 },
		"max_ack_pending":    func(c *jetstream.ConsumerConfig) { c.MaxAckPending = 1000 },
		"filter_subject":     func(c *jetstream.ConsumerConfig) { c.FilterSubject = "imagegraph.jobs.*" },
		"rate_limit_bps":     func(c *jetstream.ConsumerConfig) { c.RateLimit = 10 },
		"priority_policy":    func(c *jetstream.ConsumerConfig) { c.PriorityPolicy = jetstream.PriorityPolicyPinned },
	}
	for field, mutate := range cases {
		got := want
		mutate(&got)
		d := consumerDrift(want, got, now)
		if len(d) != 1 || !strings.HasPrefix(d[0], field+":") {
			t.Errorf("%s: drift = %v", field, d)
		}
	}
}

func TestClassifyPublishError(t *testing.T) {
	api := func(code jetstream.ErrorCode) error {
		return fmt.Errorf("nats: %w", &jetstream.APIError{Code: 400, ErrorCode: code, Description: "x"})
	}
	for name, tc := range map[string]struct {
		err  error
		want error // nil = transient
	}{
		"no stream response":   {jetstream.ErrNoStreamResponse, messaging.ErrBrokerUnusable},
		"stream mismatch":      {api(errCodeStreamNotMatch), messaging.ErrBrokerUnusable},
		"stream not found":     {api(jetstream.JSErrCodeStreamNotFound), messaging.ErrBrokerUnusable},
		"jetstream disabled":   {jetstream.ErrJetStreamNotEnabled, messaging.ErrBrokerUnusable},
		"bad subject":          {nats.ErrBadSubject, messaging.ErrBrokerUnusable},
		"max payload":          {nats.ErrMaxPayload, messaging.ErrMessageRejected},
		"message too large":    {api(jetstream.JSErrCodeStreamMessageExceedsMaximum), messaging.ErrMessageRejected},
		"timeout":              {context.DeadlineExceeded, nil},
		"connection closed":    {nats.ErrConnectionClosed, nil},
		"stream full":          {api(10077), nil},
		"other api error":      {api(jetstream.JSErrCodeBadRequest), nil},
		"wrapped no responder": {fmt.Errorf("natsjs: publish x: %w", jetstream.ErrNoStreamResponse), messaging.ErrBrokerUnusable},
	} {
		got := ClassifyPublishError(tc.err)
		if !errors.Is(got, tc.err) {
			t.Errorf("%s: classified error %v does not wrap the original", name, got)
		}
		unusable, rejected := errors.Is(got, messaging.ErrBrokerUnusable), errors.Is(got, messaging.ErrMessageRejected)
		switch tc.want {
		case nil:
			if unusable || rejected {
				t.Errorf("%s: %v must be transient", name, got)
			}
		default:
			if !errors.Is(got, tc.want) || (unusable && rejected) {
				t.Errorf("%s: got %v, want %v", name, got, tc.want)
			}
		}
	}
	if ClassifyPublishError(nil) != nil {
		t.Error("nil error classified")
	}
}
