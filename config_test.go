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
	cfg := ProvisionerConfig{Streams: []StreamProvisionConfig{{Stream: StreamConfig{Name: "TASKS"}}}}
	require.NoError(t, cfg.validate())
	cfg.Streams[0].DLQ = &StreamConfig{}
	require.ErrorContains(t, cfg.validate(), "DLQ")
	cfg.Streams[0].DLQ.Name = "TASKS"
	require.ErrorContains(t, cfg.validate(), "DLQ")
	cfg.Streams[0].DLQ.Name = "FAILED"
	require.NoError(t, cfg.validate())
}
