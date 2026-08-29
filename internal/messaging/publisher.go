package messaging

import "context"

type Publisher interface {
	Publish(ctx context.Context, subject string, payload []byte) error
}

type EnvelopePublisher interface {
	PublishEnvelope(ctx context.Context, envelope Envelope) error
}

