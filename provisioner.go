package natswrapper

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

type Provisioner interface {
	Provision(ctx context.Context) error
	Close() error
}

type provisioner struct {
	cfg        ProvisionerConfig
	connection *jetStreamConnection
}

func NewProvisioner(cfg ProvisionerConfig, logger *zap.Logger) (Provisioner, error) {
	ctx := context.Background()

	connection, err := newJetStreamConnection(ctx, cfg.JetStream, logger)
	if err != nil {
		return nil, err
	}

	return &provisioner{
		cfg:        cfg,
		connection: connection,
	}, nil
}

func (p *provisioner) Provision(ctx context.Context) error {
	if err := p.cfg.validate(); err != nil {
		return err
	}

	requestCtx, cancel := p.connection.operationContext(ctx)
	defer cancel()

	for _, stream := range p.cfg.Streams {
		if _, err := p.connection.js.CreateOrUpdateStream(requestCtx, workStreamConfig(stream.Stream)); err != nil {
			return err
		}

		if stream.DLQ != nil {
			if _, err := p.connection.js.CreateOrUpdateStream(requestCtx, dlqStreamConfig(stream.Stream, *stream.DLQ)); err != nil {
				return err
			}
		}

		for _, consumer := range stream.Consumers {
			if _, err := ensurePullConsumer(requestCtx, p.connection.js, stream.Stream.Name, consumer, stream.DLQ != nil); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *provisioner) Close() error {
	return p.connection.Close()
}

func workStreamConfig(cfg StreamConfig) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              cfg.Name,
		Subjects:          cfg.Subjects,
		Retention:         jetstream.WorkQueuePolicy,
		Storage:           jetstream.FileStorage,
		Replicas:          cfg.Replicas,
		Duplicates:        cfg.DuplicateWindow,
		MaxMsgs:           -1,
		MaxMsgsPerSubject: -1,
		MaxBytes:          -1,
		MaxAge:            0,
	}
}

func dlqStreamConfig(work StreamConfig, cfg DLQConfig) jetstream.StreamConfig {
	dlq := workStreamConfig(StreamConfig{
		Name:            cfg.Name,
		Replicas:        cfg.Replicas,
		DuplicateWindow: cfg.DuplicateWindow,
	})
	dlq.Subjects = make([]string, len(work.Subjects))
	for i, subject := range work.Subjects {
		dlq.Subjects[i] = dlqSubject(subject)
	}
	dlq.MaxConsumers = 1
	dlq.MaxAge = 30 * 24 * time.Hour

	return dlq
}

func ensurePullConsumer(
	ctx context.Context,
	js jetstream.JetStream,
	stream string,
	cfg ConsumerProvisionConfig,
	hasDLQ bool,
) (jetstream.Consumer, error) {
	return js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable:    cfg.Durable,
		AckPolicy:  jetstream.AckExplicitPolicy,
		MaxDeliver: deliveryLimit(cfg.MaxDeliver, hasDLQ),
		AckWait:    cfg.AckWait,
	})
}
