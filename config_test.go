package natswrapper

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPullConsumerConfigValidateDelay(t *testing.T) {
	cfg := PullConsumerConfig{NakDelay: time.Second, NakDelayJitter: math.MaxInt64 - time.Second}
	require.NoError(t, cfg.validate())
	cfg.NakDelayJitter++
	require.ErrorContains(t, cfg.validate(), "NakDelayJitter")
}

func TestConsumerProvisionConfigValidate(t *testing.T) {
	cfg := ConsumerProvisionConfig{Durable: "worker"}
	require.Error(t, cfg.validate(true))
	cfg.MaxDeliver = -1
	require.Error(t, cfg.validate(false))
	cfg.MaxDeliver = math.MaxInt
	require.NoError(t, cfg.validate(false))
	require.Error(t, cfg.validate(true))
	cfg.MaxDeliver -= dlqDeliveries
	require.NoError(t, cfg.validate(true))
}

func TestProvisionerConfigValidateDLQ(t *testing.T) {
	cfg := ProvisionerConfig{Streams: []StreamProvisionConfig{{Stream: StreamConfig{Name: "TASKS", Subjects: []string{"tasks"}}}}}
	require.NoError(t, cfg.validate())
	cfg.Streams[0].DLQ = &DLQConfig{}
	require.ErrorContains(t, cfg.validate(), "DLQ")
	cfg.Streams[0].DLQ.Name = "TASKS"
	require.ErrorContains(t, cfg.validate(), "DLQ")
	cfg.Streams[0].DLQ.Name = "FAILED"
	require.NoError(t, cfg.validate())
}

func TestPullConsumerConfigDLQStream(t *testing.T) {
	cfg := PullConsumerConfig{Stream: "TASKS", DLQStream: "TASKS", NakDelay: time.Second}
	require.ErrorContains(t, cfg.validate(), "DLQStream")
	cfg.DLQStream = "FAILED"
	require.NoError(t, cfg.validate())
}

func TestProvisionerConfigReservedSubjects(t *testing.T) {
	for _, dlq := range []*DLQConfig{nil, {Name: "FAILED"}} {
		cfg := ProvisionerConfig{Streams: []StreamProvisionConfig{{Stream: StreamConfig{Name: "TASKS"}, DLQ: dlq}}}
		for _, subject := range []string{">", "*.created", "*.>", "*.*.created", "dlq.tasks", "dlq.*", "dlq.>"} {
			cfg.Streams[0].Stream.Subjects = []string{"tasks.created", subject}
			require.ErrorContains(t, cfg.validate(), "dlq.>", subject)
		}
		for _, subject := range []string{"tasks.*", "tasks.>", "tasks.dlq", "dlqueue.tasks", "dlq", "*"} {
			cfg.Streams[0].Stream.Subjects = []string{subject}
			require.NoError(t, cfg.validate(), subject)
		}
	}
}
