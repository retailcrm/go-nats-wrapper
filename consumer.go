package natswrapper

import (
	"context"
	"math/rand/v2"
	"time"

	natsdriver "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

type PullConsumer interface {
	NextMessage(ctx context.Context) (jetstream.Msg, error)
	Ack(ctx context.Context, message jetstream.Msg) error
	Nack(ctx context.Context, message jetstream.Msg) error
	Close() error
}

type pullConsumer struct {
	cfg        PullConsumerConfig
	connection *jetStreamConnection
	consumer   jetstream.Consumer
	messages   jetstream.MessagesContext
	publisher  StreamPublisher
	logger     *zap.Logger
}

func NewPullConsumer(cfg PullConsumerConfig, logger *zap.Logger) (PullConsumer, error) {
	ctx := context.Background()

	connection, err := newJetStreamConnection(ctx, cfg.JetStream, logger)
	if err != nil {
		return nil, err
	}

	requestCtx, cancel := connection.operationContext(ctx)
	defer cancel()

	consumer, err := connection.js.Consumer(requestCtx, cfg.Stream, cfg.Consumer)
	if err != nil {
		_ = connection.Close()

		return nil, err
	}

	if logger == nil {
		logger = zap.NewNop()
	}

	cons := &pullConsumer{
		cfg:        cfg,
		connection: connection,
		consumer:   consumer,
		logger:     logger.With(zap.String("subsystem", cfg.Consumer)),
	}

	if cfg.DLQSubject != "" {
		cons.publisher = &streamPublisher{connection: connection}
	}

	return cons, nil
}

func (c *pullConsumer) NextMessage(ctx context.Context) (jetstream.Msg, error) {
	if c.messages == nil {
		messages, err := c.consumer.Messages(jetstream.PullMaxMessages(c.cfg.PullMaxMessages))
		if err != nil {
			return nil, err
		}

		c.messages = messages
	}

	return c.messages.Next(jetstream.NextContext(ctx))
}

func (c *pullConsumer) Ack(_ context.Context, message jetstream.Msg) error {
	if message == nil {
		return ErrMessageRequired
	}

	return message.Ack()
}

func (c *pullConsumer) Nack(ctx context.Context, message jetstream.Msg) error {
	if message == nil {
		return ErrMessageRequired
	}

	if meta, err := message.Metadata(); err == nil && meta != nil {
		if meta.NumDelivered >= uint64(c.cfg.MaxDeliver) {
			c.logger.Debug(
				"message delivery limit reached",
				zap.ByteString("message", message.Data()),
			)

			if c.publisher != nil {
				c.logger.Warn(
					"publishing a message to dlq",
					zap.String("dlq_subject", c.cfg.DLQSubject),
				)

				if err = c.publishToDLQ(ctx, message); err != nil {
					return err
				}
			}

			c.logger.Warn(
				"acknowledging a message after reaching the delivery limit",
				zap.Uint64("num_delivered", meta.NumDelivered),
				zap.Int("max_deliver", c.cfg.MaxDeliver),
			)

			return message.Ack()
		}
	}

	return message.NakWithDelay(c.nakDelay())
}

func (c *pullConsumer) nakDelay() time.Duration {
	if c.cfg.NakDelayJitter <= 0 {
		return c.cfg.NakDelay
	}

	jitter := time.Duration(rand.Int64N(int64(c.cfg.NakDelayJitter) + 1))

	return c.cfg.NakDelay + jitter
}

func (c *pullConsumer) publishToDLQ(ctx context.Context, message jetstream.Msg) error {
	_, err := c.publisher.PublishMsg(ctx, &natsdriver.Msg{
		Subject: c.cfg.DLQSubject,
		Header:  message.Headers(),
		Data:    message.Data(),
	})

	return err
}

func (c *pullConsumer) Close() error {
	if c.messages != nil {
		c.messages.Stop()
	}

	return c.connection.Close()
}
