package natswrapper

import (
	"testing"
	"time"

	natsdriver "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestApplicationHeadersPreservesOriginal(t *testing.T) {
	headers := natsdriver.Header{
		"Nats-Rollup": {"sub"},
		"X-Nats-Tag":  {"first", "second"},
	}
	got := applicationHeaders(headers)
	require.Equal(t, natsdriver.Header{"X-Nats-Tag": {"first", "second"}}, got)

	got["X-Nats-Tag"][0] = "changed"
	require.Equal(t, []string{"first", "second"}, headers["X-Nats-Tag"])
	require.Equal(t, []string{"sub"}, headers["Nats-Rollup"])
}

func TestDLQMessageID(t *testing.T) {
	info := &jetstream.StreamInfo{Created: time.Unix(1, 23)}
	meta := &jetstream.MsgMetadata{
		Stream: "EVENTS", Timestamp: time.Unix(2, 0),
		Sequence: jetstream.SequencePair{Stream: 42},
	}
	for delivery := uint64(4); delivery <= 6; delivery++ {
		meta.NumDelivered = delivery
		meta.Sequence.Consumer = delivery
		id, err := dlqMessageID(info, meta)
		require.NoError(t, err)
		require.Equal(t, "dlq:EVENTS@1000000023:42", id)
	}

	info.Created = time.Unix(3, 0)
	_, err := dlqMessageID(info, meta)
	require.Error(t, err)
	meta.Timestamp = time.Unix(4, 0)
	id, err := dlqMessageID(info, meta)
	require.NoError(t, err)
	require.Equal(t, "dlq:EVENTS@3000000000:42", id)
}
