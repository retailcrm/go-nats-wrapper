package natswrapper

import (
	"context"
	"errors"
	"fmt"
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
	cfg                PullConsumerConfig
	businessDeliveries uint64
	connection         *jetStreamConnection
	consumer           jetstream.Consumer
	messages           jetstream.MessagesContext
	publisher          StreamPublisher
	logger             *zap.Logger
}

func NewPullConsumer(cfg PullConsumerConfig, logger *zap.Logger) (PullConsumer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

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

	limit, err := businessDeliveryLimit(consumer.CachedInfo().Config.MaxDeliver, cfg.DLQStream != "")
	if err != nil {
		_ = connection.Close()

		return nil, fmt.Errorf("consumer %s/%s: %w", cfg.Stream, cfg.Consumer, err)
	}

	if logger == nil {
		logger = zap.NewNop()
	}

	cons := &pullConsumer{
		cfg:                cfg,
		businessDeliveries: limit,
		connection:         connection,
		consumer:           consumer,
		logger:             logger.With(zap.String("subsystem", cfg.Consumer)),
	}

	if cfg.DLQStream != "" {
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

	for {
		msg, err := c.messages.Next(jetstream.NextContext(ctx))
		if err != nil || c.publisher == nil {
			return msg, err
		}

		meta, err := msg.Metadata()
		if err != nil {
			return nil, fmt.Errorf("read delivery metadata: %w", err)
		}
		if meta == nil || meta.NumDelivered == 0 {
			return nil, errors.New("missing delivery count")
		}
		if meta.NumDelivered <= c.businessDeliveries {
			return msg, nil
		}

		if err := c.transferToDLQ(ctx, msg, meta); err != nil {
			return nil, err
		}
	}
}

func (c *pullConsumer) Ack(_ context.Context, message jetstream.Msg) error {
	if message == nil {
		return ErrMessageRequired
	}

	return message.Ack()
}

func (c *pullConsumer) Nack(_ context.Context, message jetstream.Msg) error {
	if message == nil {
		return ErrMessageRequired
	}

	// With a DLQ even the last business delivery must be retried.
	if c.publisher == nil {
		meta, err := message.Metadata()
		if err == nil && meta != nil && meta.NumDelivered >= c.businessDeliveries {
			c.logger.Warn("acknowledging message at delivery limit without DLQ",
				zap.Uint64("num_delivered", meta.NumDelivered))
			return message.Ack()
		}
	}
	return message.NakWithDelay(c.nakDelay())
}

func (c *pullConsumer) transferToDLQ(ctx context.Context, msg jetstream.Msg, meta *jetstream.MsgMetadata) error {
	attempt := meta.NumDelivered - c.businessDeliveries
	if attempt > dlqDeliveries {
		return fmt.Errorf("unexpected DLQ delivery %d for %s/%s", meta.NumDelivered, meta.Stream, meta.Consumer)
	}

	err := c.publishToDLQ(ctx, msg, meta)
	if err == nil {
		ackCtx, cancel := c.connection.operationContext(ctx)
		defer cancel()

		if err := msg.DoubleAck(ackCtx); err != nil {
			return fmt.Errorf("DLQ publication confirmed, original ack uncertain for %s sequence %d: %w", meta.Stream, meta.Sequence.Stream, err)
		}
		return nil
	}

	if attempt < dlqDeliveries {
		c.logger.Warn("DLQ publication failed, retrying after delay", zap.Uint64("attempt", attempt), zap.Error(err))

		return msg.NakWithDelay(c.nakDelay())
	}

	// Leave the original unacknowledged for operator recovery.
	c.logger.Error(
		"DLQ delivery attempts exhausted",
		zap.String("stream", meta.Stream),
		zap.String("consumer", meta.Consumer),
		zap.String("subject", msg.Subject()),
		zap.Uint64("stream_seq", meta.Sequence.Stream),
		zap.Uint64("num_delivered", meta.NumDelivered),
		zap.Error(err),
	)

	return nil
}

func (c *pullConsumer) nakDelay() time.Duration {
	if c.cfg.NakDelayJitter <= 0 {
		return c.cfg.NakDelay
	}

	jitter := time.Duration(rand.Int64N(int64(c.cfg.NakDelayJitter) + 1))

	return c.cfg.NakDelay + jitter
}

func (c *pullConsumer) publishToDLQ(ctx context.Context, message jetstream.Msg, meta *jetstream.MsgMetadata) error {
	infoCtx, cancel := c.connection.operationContext(ctx)
	stream, err := c.connection.js.Stream(infoCtx, meta.Stream)
	cancel()
	if err != nil {
		return fmt.Errorf("read source stream %q for DLQ: %w", meta.Stream, err)
	}

	id, err := dlqMessageID(stream.CachedInfo(), meta)
	if err != nil {
		return err
	}

	_, err = c.publisher.PublishMsg(
		ctx,
		&natsdriver.Msg{
			Subject: dlqSubject(message.Subject()),
			Header:  applicationHeaders(message.Headers()),
			Data:    message.Data(),
		},
		jetstream.WithRetryAttempts(0),
		jetstream.WithExpectStream(c.cfg.DLQStream),
		jetstream.WithMsgID(id),
	)

	return err
}

func (c *pullConsumer) Close() error {
	if c.messages != nil {
		c.messages.Stop()
	}

	return c.connection.Close()
}
