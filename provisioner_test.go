package natswrapper

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestWorkStreamConfigDisablesRetentionLimits(t *testing.T) {
	cfg := workStreamConfig(StreamConfig{MaxAge: time.Hour})

	require.Equal(t, jetstream.WorkQueuePolicy, cfg.Retention)
	require.Equal(t, int64(-1), cfg.MaxMsgs)
	require.Equal(t, int64(-1), cfg.MaxMsgsPerSubject)
	require.Equal(t, int64(-1), cfg.MaxBytes)
	require.Zero(t, cfg.MaxAge)
}
