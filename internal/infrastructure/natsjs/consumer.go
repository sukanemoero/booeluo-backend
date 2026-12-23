package natsjs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// maxTermReason bounds the reason sent with a Term acknowledgement.
const maxTermReason = 256

// PullConsumer fetches deliveries from an existing durable pull consumer.
// It never creates or changes the consumer (see Provisioner).
type PullConsumer struct {
	c jetstream.Consumer
}

// NewPullConsumer binds the durable consumer name on stream. The consumer
// must already exist (provisioned by `migrate -provision-nats`).
func NewPullConsumer(ctx context.Context, js jetstream.JetStream, stream, name string) (*PullConsumer, error) {
	c, err := js.Consumer(ctx, stream, name)
	if err != nil {
		return nil, fmt.Errorf("natsjs: consumer %s on stream %s: %w", name, stream, err)
	}
	return &PullConsumer{c: c}, nil
}

// Fetch requests at most max messages and waits until max arrived or ctx is
// done (its deadline is the pull request's expiry; it must be below the
// consumer's MaxRequestExpires). Messages received before cancellation are
// returned; a canceled or expired wait is not an error.
func (p *PullConsumer) Fetch(ctx context.Context, max int) ([]messaging.Delivery, error) {
	if max < 1 {
		return nil, errors.New("natsjs: fetch size must be positive")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil
	}
	batch, err := p.c.Fetch(max, jetstream.FetchContext(ctx))
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil
		}
		return nil, fmt.Errorf("natsjs: fetch: %w", err)
	}
	var out []messaging.Delivery
	for m := range batch.Messages() {
		out = append(out, &delivery{m: m})
	}
	if err := batch.Error(); err != nil && !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrTimeout) {
		return out, fmt.Errorf("natsjs: fetch: %w", err)
	}
	return out, nil
}

// delivery adapts a jetstream.Msg to messaging.Delivery.
type delivery struct {
	m jetstream.Msg
}

func (d *delivery) Subject() string { return d.m.Subject() }
func (d *delivery) Data() []byte    { return d.m.Data() }

func (d *delivery) NumDelivered() uint64 {
	md, err := d.m.Metadata()
	if err != nil {
		return 0
	}
	return md.NumDelivered
}

// Ack waits for the server's confirmation (bounded by ctx), so a lost ack
// is reported to the caller instead of silently causing a redelivery.
func (d *delivery) Ack(ctx context.Context) error {
	if err := d.m.DoubleAck(ctx); err != nil {
		return fmt.Errorf("natsjs: ack: %w", err)
	}
	return nil
}

func (d *delivery) Nak(_ context.Context, delay time.Duration) error {
	var err error
	if delay > 0 {
		err = d.m.NakWithDelay(delay)
	} else {
		err = d.m.Nak()
	}
	if err != nil {
		return fmt.Errorf("natsjs: nak: %w", err)
	}
	return nil
}

func (d *delivery) Term(_ context.Context, reason string) error {
	if err := d.m.TermWithReason(safeReason(reason)); err != nil {
		return fmt.Errorf("natsjs: term: %w", err)
	}
	return nil
}

func (d *delivery) InProgress(_ context.Context) error {
	if err := d.m.InProgress(); err != nil {
		return fmt.Errorf("natsjs: in progress: %w", err)
	}
	return nil
}

// safeReason makes reason a single bounded line of valid UTF-8 (it is sent
// in a protocol header-like payload and shown in advisories).
func safeReason(reason string) string {
	reason = strings.ToValidUTF8(reason, "?")
	reason = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, reason)
	if len(reason) > maxTermReason {
		cut := maxTermReason
		for cut > 0 && !utf8.RuneStart(reason[cut]) {
			cut--
		}
		reason = reason[:cut]
	}
	if reason == "" {
		reason = "terminated"
	}
	return reason
}
