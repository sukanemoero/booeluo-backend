// Package natsjs is the NATS JetStream adapter of the processing engine,
// built on the official github.com/nats-io/nats.go client and its jetstream
// package: connection setup (bounded reconnects, optional TLS, credentials
// from validated configuration), the JetStream topology with explicit
// provisioning and compatibility checks, and an outbox publisher that waits
// for PubAck.
package natsjs

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// Fixed client settings.
const (
	pingInterval   = 20 * time.Second
	maxPingsOut    = 3
	drainTimeout   = 10 * time.Second
	reconnectJit   = 500 * time.Millisecond
	reconnectJitTL = time.Second
	// apiTimeout bounds JetStream API calls that have no caller deadline.
	apiTimeout = 10 * time.Second
)

// TLSConfig builds the client TLS configuration, or returns nil when TLS is
// not enabled (nats:// URL). It uses the material resolved by config.Load
// (files, inline PEM or a TLS directory; cfg.TLS.Material). TLS 1.2 is the
// minimum version.
func TLSConfig(cfg config.NATSConfig) (*tls.Config, error) {
	if !cfg.TLSEnabled() {
		if cfg.TLS.Configured() {
			return nil, errors.New("natsjs: TLS settings require a tls:// URL")
		}
		return nil, nil
	}
	m := cfg.TLS.Material
	tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.TLS.ServerName}
	pool, err := m.CertPool()
	if err != nil {
		return nil, fmt.Errorf("natsjs: TLS CA: %w", err)
	}
	tc.RootCAs = pool
	cert, ok, err := m.KeyPair()
	if err != nil {
		// The error never includes key material.
		return nil, fmt.Errorf("natsjs: TLS client certificate: %w", err)
	}
	if ok {
		if m.CertFile != "" && m.KeyFile != "" {
			certFile, keyFile := m.CertFile, m.KeyFile
			tc.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				loaded, lerr := tls.LoadX509KeyPair(certFile, keyFile)
				if lerr != nil {
					return &cert, nil
				}
				return &loaded, nil
			}
		} else {
			tc.Certificates = []tls.Certificate{cert}
		}
	}
	return tc, nil
}

// Options returns the nats.go options for a connection named name (the
// role). Credentials are passed to the client directly and never appear in
// the URL or in errors.
func Options(cfg config.NATSConfig, name string) ([]nats.Option, error) {
	if name == "" {
		return nil, errors.New("natsjs: connection name is required")
	}
	hasClientCert := cfg.TLSEnabled() && len(cfg.TLS.Material.Cert) > 0 && !cfg.TLS.Material.Key.Empty()
	if !hasClientCert && (cfg.Password.Empty() || cfg.User == "") {
		return nil, errors.New("natsjs: user and password are required when TLS client cert auth is not configured")
	}
	if cfg.ConnectTimeout <= 0 || cfg.ReconnectWait <= 0 || cfg.MaxReconnects < 1 {
		return nil, errors.New("natsjs: connect timeout, reconnect wait and max reconnects must be positive")
	}
	opts := []nats.Option{
		nats.Name(name),
		nats.Timeout(cfg.ConnectTimeout),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.ReconnectJitter(reconnectJit, reconnectJitTL),
		nats.MaxReconnects(cfg.MaxReconnects),
		// No client-side buffering while disconnected: a publish fails
		// fast and the outbox row is retried from the database.
		nats.ReconnectBufSize(-1),
		nats.PingInterval(pingInterval),
		nats.MaxPingsOutstanding(maxPingsOut),
		nats.DrainTimeout(drainTimeout),
		// P0 connects to exactly the configured server.
		nats.IgnoreDiscoveredServers(),
	}
	if cfg.User != "" && !cfg.Password.Empty() {
		opts = append(opts, nats.UserInfo(cfg.User, cfg.Password.Reveal()))
	}
	tc, err := TLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	if tc != nil {
		opts = append(opts, nats.Secure(tc))
	}
	return opts, nil
}

// Conn is an open NATS connection with its JetStream context.
type Conn struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	closed chan struct{}
	once   sync.Once
}

// Connect opens a connection named name (the role). The initial connection
// attempt is bounded by the configured connect timeout and is not retried:
// a role that cannot reach NATS at startup exits non-zero and is restarted
// by the container runtime. After a lost connection the client reconnects at
// most max_reconnects times, then the connection is closed (see Closed).
func Connect(ctx context.Context, cfg config.NATSConfig, name string, log *slog.Logger) (*Conn, error) {
	if log == nil {
		log = slog.Default()
	}
	opts, err := Options(cfg, name)
	if err != nil {
		return nil, err
	}
	c := &Conn{closed: make(chan struct{})}
	opts = append(opts,
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			// err is nil for a deliberate Close.
			if err != nil {
				log.Warn("nats disconnected", "error", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Info("nats reconnected", "server", nc.ConnectedUrlRedacted())
		}),
		nats.ClosedHandler(func(*nats.Conn) {
			c.once.Do(func() { close(c.closed) })
		}),
	)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("natsjs: connect: %w", err)
	}
	js, err := jetstream.New(nc, jetstream.WithDefaultTimeout(apiTimeout))
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("natsjs: jetstream: %w", err)
	}
	c.nc, c.js = nc, js
	log.Info("nats connected", "server", nc.ConnectedUrlRedacted(), "tls", cfg.TLSEnabled())
	return c, nil
}

// JetStream returns the JetStream context.
func (c *Conn) JetStream() jetstream.JetStream { return c.js }

// Connected reports whether the connection is currently established (not
// disconnected, reconnecting or closed). Used for role readiness.
func (c *Conn) Connected() bool { return c.nc != nil && c.nc.IsConnected() }

// Closed is closed when the connection is permanently closed (reconnect
// attempts exhausted or Close called).
func (c *Conn) Closed() <-chan struct{} { return c.closed }

// Wait blocks until ctx is done (returns nil) or the connection is closed
// permanently (returns an error), so a composition root can run it as a
// lifecycle task that stops the process when NATS is lost for good.
func (c *Conn) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-c.closed:
		if err := c.nc.LastError(); err != nil {
			return fmt.Errorf("natsjs: connection closed: %w", err)
		}
		return errors.New("natsjs: connection closed")
	}
}

// Close flushes pending data (bounded) and closes the connection.
func (c *Conn) Close() {
	if c.nc == nil {
		return
	}
	if !c.nc.IsClosed() {
		_ = c.nc.FlushTimeout(drainTimeout)
	}
	c.nc.Close()
}
