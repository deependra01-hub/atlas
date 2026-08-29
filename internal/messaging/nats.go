package messaging

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

type JetStreamConfig struct {
	URL         string
	StreamName  string
	DurableName string
	Subjects    []string
}

type JetStreamClient struct {
	conn  *nats.Conn
	js    nats.JetStreamContext
	cfg   JetStreamConfig
}

func Connect(_ context.Context, cfg JetStreamConfig) (*JetStreamClient, error) {
	if cfg.URL == "" {
		return nil, errors.New("nats url must not be empty")
	}
	if cfg.StreamName == "" {
		cfg.StreamName = "ATLASFLOW"
	}
	if len(cfg.Subjects) == 0 {
		cfg.Subjects = []string{
			SubjectTasksHigh,
			SubjectTasksNormal,
			SubjectTasksLow,
			SubjectTaskAssignments + ".*",
			SubjectTaskStarted,
			SubjectTaskCompleted,
			SubjectTaskFailed,
			SubjectTaskRetry,
			SubjectWorkerRegistered,
			SubjectWorkerFailed,
			SubjectWorkflowEvents,
			SubjectWorkflowDeadLetter,
		}
	}

	conn, err := nats.Connect(cfg.URL,
		nats.Name("atlasflow"),
		nats.Timeout(5*time.Second),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to nats: %w", err)
	}

	js, err := conn.JetStream()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("create jetstream context: %w", err)
	}

	client := &JetStreamClient{conn: conn, js: js, cfg: cfg}
	if err := client.ensureStream(); err != nil {
		conn.Close()
		return nil, err
	}
	return client, nil
}

func (c *JetStreamClient) Close() {
	if c == nil || c.conn == nil {
		return
	}
	c.conn.Close()
}

func (c *JetStreamClient) Publish(ctx context.Context, subject string, payload []byte) error {
	if c == nil || c.js == nil {
		return errors.New("jetstream client is not initialized")
	}
	_, err := c.js.PublishMsg(&nats.Msg{Subject: subject, Data: payload}, nats.Context(ctx))
	if err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}

func (c *JetStreamClient) PublishEnvelope(ctx context.Context, envelope Envelope) error {
	data, err := envelope.Bytes()
	if err != nil {
		return err
	}
	return c.Publish(ctx, envelope.Subject, data)
}

func (c *JetStreamClient) SubscribeSync(subject, durable string, opts ...nats.SubOpt) (*nats.Subscription, error) {
	if c == nil || c.js == nil {
		return nil, errors.New("jetstream client is not initialized")
	}
	subOpts := []nats.SubOpt{
		nats.ManualAck(),
		nats.AckExplicit(),
		nats.BindStream(c.cfg.StreamName),
	}
	if durable != "" {
		subOpts = append(subOpts, nats.Durable(durable))
	}
	subOpts = append(subOpts, opts...)
	sub, err := c.js.SubscribeSync(subject, subOpts...)
	if err != nil {
		return nil, fmt.Errorf("subscribe %s: %w", subject, err)
	}
	return sub, nil
}

func (c *JetStreamClient) ensureStream() error {
	if c == nil || c.js == nil {
		return errors.New("jetstream client is not initialized")
	}
	_, err := c.js.StreamInfo(c.cfg.StreamName)
	if err == nil {
		return nil
	}
	_, err = c.js.AddStream(&nats.StreamConfig{
		Name:      c.cfg.StreamName,
		Subjects:  c.cfg.Subjects,
		Retention: nats.LimitsPolicy,
		Storage:   nats.FileStorage,
		Replicas:  1,
	})
	if err != nil {
		return fmt.Errorf("ensure stream %s: %w", c.cfg.StreamName, err)
	}
	return nil
}
