package natswrapper

import (
	"context"
	"errors"
	"testing"
	"time"

	natsdriver "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/retailcrm/go-nats-wrapper/natstest"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type sourceJetStream struct {
	jetstream.JetStream
}

func (sourceJetStream) Stream(context.Context, string) (jetstream.Stream, error) {
	return sourceStream{}, nil
}

type sourceStream struct {
	jetstream.Stream
}

func (sourceStream) CachedInfo() *jetstream.StreamInfo {
	return &jetstream.StreamInfo{Created: time.Unix(1, 0)}
}

type testMessages struct {
	jetstream.MessagesContext
	pending []jetstream.Msg
}

func (m *testMessages) Next(_ ...jetstream.NextOpt) (jetstream.Msg, error) {
	if len(m.pending) == 0 {
		return nil, jetstream.ErrNoMessages
	}
	msg := m.pending[0]
	m.pending = m.pending[1:]
	return msg, nil
}

func TestDeliverySequence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
	}{
		{"first transfer succeeds", 0},
		{"second transfer succeeds", 1},
		{"last transfer succeeds", 2},
		{"all transfers fail", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			messages := &testMessages{}
			publisher := &natstest.MockStreamPublisher{}
			core, logs := observer.New(zap.ErrorLevel)
			c := &pullConsumer{
				connection:         &jetStreamConnection{js: sourceJetStream{}, cfg: JetStreamConfig{OperationTimeout: time.Second}},
				cfg:                PullConsumerConfig{DLQStream: "EVENTS_DLQ", NakDelay: time.Minute},
				businessDeliveries: 3,
				messages:           messages, publisher: publisher, logger: zap.New(core),
			}
			payload := []byte("private payload")
			headers := natsdriver.Header{
				"X-Tag":                {"first", "second"},
				"Nats-Msg-Id":          {"original"},
				"nAtS-Expected-Stream": {"EVENTS"},
			}
			for delivery := 1; delivery <= 6; delivery++ {
				msg := &natstest.MockMessage{}
				messages.pending = append(messages.pending, msg)
				t.Cleanup(func() { msg.AssertExpectations(t) })
				meta := &jetstream.MsgMetadata{Stream: "EVENTS", Consumer: "worker", NumDelivered: uint64(delivery)}
				meta.Sequence.Stream = 42
				meta.Timestamp = time.Unix(2, 0)
				msg.On("Metadata").Return(meta, nil).Once()
				if delivery <= 3 {
					msg.On("NakWithDelay", time.Minute).Return(nil).Once()
					continue
				}

				msg.On("Subject").Return("events.created").Once()
				msg.On("Data").Return(payload).Once()
				msg.On("Headers").Return(headers).Once()
				call := publisher.On("PublishMsg", mock.Anything, &natsdriver.Msg{
					Subject: "dlq.events.created",
					Data:    payload,
					Header:  natsdriver.Header{"X-Tag": {"first", "second"}},
				}, mock.Anything, mock.Anything, mock.Anything).Once()
				if delivery > 3+tc.failures {
					call.Return(&jetstream.PubAck{Stream: "EVENTS_DLQ"}, nil)
					msg.On("DoubleAck", mock.Anything).Return(nil).Once().NotBefore(call)
					break
				}
				call.Return(nil, errors.New("dlq unavailable"))
				if delivery < 6 {
					msg.On("NakWithDelay", time.Minute).Return(nil).Once()
				} else {
					msg.On("Subject").Return("events.created").Once()
				}
			}
			next := &natstest.MockMessage{}
			next.On("Metadata").Return(&jetstream.MsgMetadata{NumDelivered: 1}, nil).Once()
			messages.pending = append(messages.pending, next)
			for range 3 {
				expected := messages.pending[0]
				got, err := c.NextMessage(t.Context())
				require.NoError(t, err)
				require.Same(t, expected, got)
				require.NoError(t, c.Nack(t.Context(), got))
				publisher.AssertNumberOfCalls(t, "PublishMsg", 0)
			}
			got, err := c.NextMessage(t.Context())
			require.NoError(t, err)
			require.Same(t, next, got)
			publisher.AssertExpectations(t)
			next.AssertExpectations(t)
			if tc.failures == 3 {
				require.Equal(t, 1, logs.Len())
				fields := logs.All()[0].ContextMap()
				require.Equal(t, "EVENTS", fields["stream"])
				require.Equal(t, "worker", fields["consumer"])
				require.Equal(t, "events.created", fields["subject"])
				require.Equal(t, uint64(42), fields["stream_seq"])
				require.Equal(t, uint64(6), fields["num_delivered"])
				require.Equal(t, "dlq unavailable", fields["error"])
				require.NotContains(t, fields, "payload")
			} else {
				require.Zero(t, logs.Len())
			}
		})
	}
}

func TestNextMessageMetadataUnavailable(t *testing.T) {
	msg := &natstest.MockMessage{}
	cause := errors.New("metadata unavailable")
	msg.On("Metadata").Return(nil, cause).Once()
	c := &pullConsumer{publisher: &natstest.MockStreamPublisher{}, messages: &testMessages{pending: []jetstream.Msg{msg}}}
	got, err := c.NextMessage(t.Context())
	require.ErrorIs(t, err, cause)
	require.Nil(t, got)
	msg.AssertExpectations(t)
}

func TestNackWithoutDLQ(t *testing.T) {
	c := &pullConsumer{
		cfg:                PullConsumerConfig{NakDelay: time.Minute, NakDelayJitter: time.Minute},
		businessDeliveries: 3,
		logger:             zap.NewNop(),
	}
	require.ErrorIs(t, c.Nack(t.Context(), nil), ErrMessageRequired)
	for _, count := range []uint64{2, 3} {
		msg := &natstest.MockMessage{}
		msg.On("Metadata").Return(&jetstream.MsgMetadata{NumDelivered: count}, nil).Once()
		if count == 3 {
			msg.On("Ack").Return(nil).Once()
		} else {
			msg.On("NakWithDelay", mock.MatchedBy(func(d time.Duration) bool {
				return d >= time.Minute && d <= 2*time.Minute
			})).Return(nil).Once()
		}
		require.NoError(t, c.Nack(t.Context(), msg))
		msg.AssertExpectations(t)
	}
}

func TestInvalidPullConsumerConfig(t *testing.T) {
	for _, cfg := range []PullConsumerConfig{
		{},
		{NakDelay: -1},
		{NakDelay: time.Second, NakDelayJitter: -1},
	} {
		_, err := NewPullConsumer(cfg, nil)
		require.Error(t, err)
	}
}

func TestDLQDoubleAckTimeout(t *testing.T) {
	msg := &natstest.MockMessage{}
	publisher := &natstest.MockStreamPublisher{}
	c := &pullConsumer{
		cfg:                PullConsumerConfig{DLQStream: "FAILED"},
		connection:         &jetStreamConnection{js: sourceJetStream{}, cfg: JetStreamConfig{OperationTimeout: time.Second}},
		businessDeliveries: 3,
		publisher:          publisher,
	}
	msg.On("Subject").Return("events.created").Once()
	msg.On("Data").Return([]byte("data")).Once()
	msg.On("Headers").Return(natsdriver.Header{}).Once()
	call := publisher.On("PublishMsg", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(&jetstream.PubAck{Stream: "FAILED"}, nil).Once()
	msg.On("DoubleAck", mock.MatchedBy(func(ctx context.Context) bool {
		_, ok := ctx.Deadline()
		return ok
	})).Return(context.DeadlineExceeded).Once().NotBefore(call)

	err := c.transferToDLQ(t.Context(), msg, &jetstream.MsgMetadata{
		Stream: "EVENTS", NumDelivered: 4, Timestamp: time.Unix(2, 0), Sequence: jetstream.SequencePair{Stream: 42},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	msg.AssertExpectations(t)
	publisher.AssertExpectations(t)
}
