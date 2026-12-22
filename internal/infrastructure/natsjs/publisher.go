package natsjs

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Publisher publishes outbox messages to JetStream and waits for PubAck.
type Publisher struct {
	js jetstream.JetStream
}

// NewPublisher returns a Publisher using js.
func NewPublisher(js jetstream.JetStream) *Publisher { return &Publisher{js: js} }

// Publish publishes payload on subject with the Nats-Msg-Id header set to
// msgID and returns only after the stream acknowledged it durably (PubAck).
// The publish also requires the subject's topology stream
// (Nats-Expected-Stream), so a message is never acknowledged by an
// unexpected stream. A PubAck with Duplicate set means the stream already
// holds a message with this ID from an earlier attempt; the publish is still
// successful. Any error means the outcome is unknown or failed and the
// caller must retry with the same msgID.
func (p *Publisher) Publish(ctx context.Context, subject, msgID string, payload []byte) (messaging.PublishAck, error) {
	if msgID == "" {
		return messaging.PublishAck{}, errors.New("natsjs: message id is required")
	}
	stream, ok := StreamForSubject(subject)
	if !ok {
		return messaging.PublishAck{}, fmt.Errorf("natsjs: subject %q is not captured by the topology: %w", subject, messaging.ErrMessageRejected)
	}
	msg := &nats.Msg{Subject: subject, Data: payload, Header: nats.Header{}}
	ack, err := p.js.PublishMsg(ctx, msg, jetstream.WithMsgID(msgID), jetstream.WithExpectStream(stream))
	if err != nil {
		return messaging.PublishAck{}, ClassifyPublishError(fmt.Errorf("natsjs: publish %s: %w", subject, err))
	}
	return messaging.PublishAck{Stream: ack.Stream, Sequence: ack.Sequence, Duplicate: ack.Duplicate}, nil
}

// JetStream API error codes used by ClassifyPublishError that the client
// library does not export.
const (
	errCodeStreamNotMatch      = 10060 // Nats-Expected-Stream does not match
	errCodeMessageSizeExceeded = 10054 // also exported as JSErrCodeStreamMessageExceedsMaximum
)

// ClassifyPublishError wraps err with its class:
//
//   - messaging.ErrBrokerUnusable (stop the publisher, count no attempt):
//     no stream answers for the subject (jetstream.ErrNoStreamResponse:
//     stream missing or JetStream unavailable), the subject is captured by a
//     different stream than expected, stream not found, JetStream not
//     enabled, invalid subject. These are configuration or topology errors
//     that retrying rows cannot fix; a restart re-verifies the topology.
//   - messaging.ErrMessageRejected (mark only this row dead): the message
//     exceeds the server's max payload or the stream's max message size.
//   - otherwise transient (timeouts, cancellation, lost or closed
//     connection, full stream, other API errors): retried with backoff.
//
// err is returned unchanged when it is transient.
func ClassifyPublishError(err error) error {
	if err == nil {
		return nil
	}
	var apiErr *jetstream.APIError
	switch {
	case errors.Is(err, jetstream.ErrNoStreamResponse), errors.Is(err, nats.ErrBadSubject),
		errors.Is(err, jetstream.ErrStreamNotFound), errors.Is(err, jetstream.ErrJetStreamNotEnabled),
		errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount):
		return fmt.Errorf("%w: %w", messaging.ErrBrokerUnusable, err)
	case errors.Is(err, nats.ErrMaxPayload):
		return fmt.Errorf("%w: %w", messaging.ErrMessageRejected, err)
	case errors.As(err, &apiErr):
		switch apiErr.ErrorCode {
		case errCodeStreamNotMatch, jetstream.JSErrCodeStreamNotFound,
			jetstream.JSErrCodeJetStreamNotEnabled, jetstream.JSErrCodeJetStreamNotEnabledForAccount:
			return fmt.Errorf("%w: %w", messaging.ErrBrokerUnusable, err)
		case errCodeMessageSizeExceeded:
			return fmt.Errorf("%w: %w", messaging.ErrMessageRejected, err)
		}
	}
	return err
}
