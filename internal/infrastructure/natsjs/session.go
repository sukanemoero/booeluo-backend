package natsjs

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
)

// Session is one publishing connection to a messaging backend for the
// multi-backend outbox (outbox.Session): its own connection, credentials
// and TLS identity, verified against the topology before use.
type Session struct {
	*Publisher
	conn *Conn
}

// OpenSession connects to the backend described by cfg (a complete,
// independent connection; see config.NATSBackendConfig), verifies the
// topology without changing it and returns the session. name identifies
// the connection (role and backend). An authentication, TLS or topology
// failure is returned and nothing is published.
func OpenSession(ctx context.Context, cfg config.NATSConfig, name string, topo Topology, log *slog.Logger) (*Session, error) {
	conn, err := Connect(ctx, cfg, name, log)
	if err != nil {
		return nil, err
	}
	if err := NewProvisioner(conn.JetStream(), log).Verify(ctx, topo); err != nil {
		conn.Close()
		return nil, fmt.Errorf("jetstream topology not ready (run migrate -provision-nats): %w", err)
	}
	return &Session{Publisher: NewPublisher(conn.JetStream()), conn: conn}, nil
}

// Connected reports whether the connection is established.
func (s *Session) Connected() bool { return s.conn.Connected() }

// Done is closed when the connection is permanently closed.
func (s *Session) Done() <-chan struct{} { return s.conn.Closed() }

// Close closes the connection.
func (s *Session) Close() { s.conn.Close() }

// Conn returns the underlying connection (health checks).
func (s *Session) Conn() *Conn { return s.conn }
