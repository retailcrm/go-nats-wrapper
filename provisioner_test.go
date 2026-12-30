package natswrapper

import (
	"context"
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

func TestDuplicateWindows(t *testing.T) {
	work := StreamConfig{Subjects: []string{"tasks"}}
	dlq := DLQConfig{Name: "FAILED_TASKS"}
	require.Zero(t, workStreamConfig(work).Duplicates)

	work.DuplicateWindow = time.Minute
	require.Equal(t, time.Minute, workStreamConfig(work).Duplicates)
	require.Zero(t, dlqStreamConfig(work, dlq).Duplicates)

	dlq.DuplicateWindow = 3 * time.Minute
	require.Equal(t, 3*time.Minute, dlqStreamConfig(work, dlq).Duplicates)
}

func TestDLQStreamConfig(t *testing.T) {
	work := StreamConfig{Subjects: []string{"tasks.created", "tasks.payment.*", "tasks.delivery.>"}}
	cfg := dlqStreamConfig(work, DLQConfig{
		Name:     "FAILED_TASKS",
		Replicas: 3,
	})

	require.Equal(t, "FAILED_TASKS", cfg.Name)
	require.Equal(t, []string{"dlq.tasks.created", "dlq.tasks.payment.*", "dlq.tasks.delivery.>"}, cfg.Subjects)
	require.Equal(t, "tasks.created", work.Subjects[0])
	require.Nil(t, cfg.SubjectTransform)
	require.Equal(t, 3, cfg.Replicas)
	require.Equal(t, jetstream.WorkQueuePolicy, cfg.Retention)
	require.Equal(t, jetstream.FileStorage, cfg.Storage)
	require.Equal(t, 1, cfg.MaxConsumers)
	require.Equal(t, 30*24*time.Hour, cfg.MaxAge)
	require.Equal(t, int64(-1), cfg.MaxMsgs)
	require.Equal(t, int64(-1), cfg.MaxMsgsPerSubject)
	require.Equal(t, int64(-1), cfg.MaxBytes)
}

type recordingJetStream struct {
	jetstream.JetStream
	streamCalls int
	limits      []int
}

func (js *recordingJetStream) CreateOrUpdateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	js.streamCalls++
	return nil, nil
}

func (js *recordingJetStream) CreateOrUpdateConsumer(_ context.Context, _ string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	js.limits = append(js.limits, cfg.MaxDeliver)
	return nil, nil
}

func TestProvisionRejectsMissingDurableBeforeApplyingChanges(t *testing.T) {
	js := &recordingJetStream{}
	p := provisioner{
		connection: &jetStreamConnection{js: js},
		cfg: ProvisionerConfig{Streams: []StreamProvisionConfig{
			{Stream: StreamConfig{Name: "FIRST", Subjects: []string{"first"}}},
			{
				Stream:    StreamConfig{Name: "TASKS", Subjects: []string{"tasks"}},
				Consumers: []ConsumerProvisionConfig{{MaxDeliver: 3}},
			},
		}},
	}

	require.ErrorContains(t, p.Provision(t.Context()), "TASKS")
	require.Zero(t, js.streamCalls)
	require.Empty(t, js.limits)
}

func TestProvisionReservesDLQDeliveriesOnlyOnce(t *testing.T) {
	js := &recordingJetStream{}
	p := provisioner{
		connection: &jetStreamConnection{js: js, cfg: JetStreamConfig{OperationTimeout: time.Second}},
		cfg: ProvisionerConfig{Streams: []StreamProvisionConfig{
			{
				Stream:    StreamConfig{Name: "EVENTS", Subjects: []string{"events"}},
				DLQ:       &DLQConfig{Name: "EVENTS_DLQ"},
				Consumers: []ConsumerProvisionConfig{{Durable: "events", MaxDeliver: 2}},
			},
			{
				Stream:    StreamConfig{Name: "TASKS", Subjects: []string{"tasks"}},
				Consumers: []ConsumerProvisionConfig{{Durable: "tasks", MaxDeliver: 2}},
			},
		}},
	}
	for range 2 {
		require.NoError(t, p.Provision(t.Context()))
	}
	require.Equal(t, []int{5, 2, 5, 2}, js.limits)
}

func TestProvisionRejectsMissingSubjectsBeforeApplyingChanges(t *testing.T) {
	for _, dlq := range []*DLQConfig{nil, {Name: "FAILED"}} {
		js := &recordingJetStream{}
		p := provisioner{
			connection: &jetStreamConnection{js: js},
			cfg: ProvisionerConfig{Streams: []StreamProvisionConfig{
				{Stream: StreamConfig{Name: "FIRST", Subjects: []string{"first"}}},
				{Stream: StreamConfig{Name: "TASKS"}, DLQ: dlq},
			}},
		}

		require.ErrorContains(t, p.Provision(t.Context()), `stream "TASKS" requires at least one subject`)
		require.Zero(t, js.streamCalls)
		require.Empty(t, js.limits)
	}
}
