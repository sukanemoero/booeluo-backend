package natsjs

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// Health check names and codes of the NATS JetStream adapter.
const (
	CheckNATS      = "nats"
	CheckJetStream = "jetstream"

	CodeNATSDisconnected     = "nats_disconnected"
	CodeStreamMissing        = "stream_missing"
	CodeStreamDrift          = "stream_drift"
	CodeJetStreamUnavailable = "jetstream_unavailable"
)

// NewConnectionCheck returns the "nats" checker: the connection is
// established (not disconnected, reconnecting or closed).
func NewConnectionCheck(c *Conn) health.Checker {
	return health.CheckFunc(CheckNATS, func(context.Context) health.Result {
		if !c.Connected() {
			return health.Failing(CodeNATSDisconnected, errors.New("nats: not connected"))
		}
		return health.OK()
	})
}

// NewTopologyCheck returns the "jetstream" checker: every stream and
// consumer of t exists with a compatible configuration (verify only,
// nothing is created): stream_missing, stream_drift (incompatible stream
// or consumer) or jetstream_unavailable.
func NewTopologyCheck(c *Conn, t Topology) health.Checker {
	p := NewProvisioner(c.JetStream(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	return health.CheckFunc(CheckJetStream, func(ctx context.Context) health.Result {
		err := p.Verify(ctx, t)
		switch {
		case err == nil:
			return health.OK()
		case errors.Is(err, ErrIncompatible):
			return health.Failing(CodeStreamDrift, err)
		case errors.Is(err, ErrMissing):
			return health.Failing(CodeStreamMissing, err)
		}
		return health.Failing(CodeJetStreamUnavailable, err)
	})
}
