package natswrapper

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestWorkStreamConfigDisablesRetentionLimits(t *testing.T) {
	cfg := workStreamConfig(StreamConfig{})

	require.Equal(t, jetstream.WorkQueuePolicy, cfg.Retention)
	require.Equal(t, jetstream.FileStorage, cfg.Storage)
	require.Equal(t, int64(-1), cfg.MaxMsgs)
	require.Equal(t, int64(-1), cfg.MaxMsgsPerSubject)
	require.Equal(t, int64(-1), cfg.MaxBytes)
	require.Zero(t, cfg.MaxAge)
}

func TestDLQStreamConfig(t *testing.T) {
	cfg := dlqStreamConfig(StreamConfig{
		Name:     "FAILED_TASKS",
		Subjects: []string{"tasks.failed"},
		Replicas: 3,
	})

	require.Equal(t, "FAILED_TASKS", cfg.Name)
	require.Equal(t, []string{"tasks.failed"}, cfg.Subjects)
	require.Equal(t, 3, cfg.Replicas)
	require.Equal(t, jetstream.WorkQueuePolicy, cfg.Retention)
	require.Equal(t, jetstream.FileStorage, cfg.Storage)
	require.Equal(t, 1, cfg.MaxConsumers)
	require.Equal(t, 30*24*time.Hour, cfg.MaxAge)
	require.Equal(t, int64(-1), cfg.MaxMsgs)
	require.Equal(t, int64(-1), cfg.MaxMsgsPerSubject)
	require.Equal(t, int64(-1), cfg.MaxBytes)
}
