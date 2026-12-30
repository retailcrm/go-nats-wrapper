package natswrapper

import (
	"errors"
	"fmt"
	"math"
	"time"
)

type ConnectionConfig struct {
	Host                string
	Port                int
	Name                string
	User                string
	Password            string
	TLSConfigCa         string
	TLSClientCert       string
	TLSClientKey        string
	ConnectTimeout      time.Duration
	ReconnectAttempts   int
	ReconnectInterval   time.Duration
	ReconnectBufferSize int
	OnClosed            func(error)
}

type JetStreamConfig struct {
	Connection       ConnectionConfig
	OperationTimeout time.Duration
}

type StreamConfig struct {
	Name            string
	Subjects        []string
	Replicas        int
	DuplicateWindow time.Duration // Zero uses the JetStream default.
}

// DLQConfig inherits subjects from the work stream with a dlq. prefix.
type DLQConfig struct {
	Name            string
	Replicas        int
	DuplicateWindow time.Duration // Zero uses the JetStream default.
}

type PullConsumerConfig struct {
	JetStream       JetStreamConfig
	Stream          string
	Consumer        string
	DLQStream       string
	NakDelay        time.Duration
	NakDelayJitter  time.Duration
	PullMaxMessages int
}

func (c PullConsumerConfig) validate() error {
	if c.DLQStream != "" && c.DLQStream == c.Stream {
		return errors.New("DLQStream must differ from Stream")
	}
	if c.NakDelay <= 0 {
		return errors.New("NakDelay must be positive")
	}
	if c.NakDelayJitter < 0 {
		return errors.New("NakDelayJitter must be non-negative")
	}
	if c.NakDelayJitter > math.MaxInt64-c.NakDelay {
		return errors.New("NakDelay + NakDelayJitter overflows time.Duration")
	}

	return nil
}

type StreamPublisherConfig struct {
	JetStream JetStreamConfig
}

type ProvisionerConfig struct {
	JetStream JetStreamConfig
	Streams   []StreamProvisionConfig
}

func (c ProvisionerConfig) validate() error {
	for _, stream := range c.Streams {
		if len(stream.Stream.Subjects) == 0 {
			return fmt.Errorf("stream %q requires at least one subject", stream.Stream.Name)
		}
		for _, subject := range stream.Stream.Subjects {
			if overlapsDLQNamespace(subject) {
				return fmt.Errorf("stream %q subject %q overlaps reserved %s namespace", stream.Stream.Name, subject, dlqSubject(">"))
			}
		}

		if dlq := stream.DLQ; dlq != nil && (dlq.Name == "" || dlq.Name == stream.Stream.Name) {
			return fmt.Errorf("stream %q requires a separate DLQ stream name", stream.Stream.Name)
		}

		for i, consumer := range stream.Consumers {
			if err := consumer.validate(stream.DLQ != nil); err != nil {
				return fmt.Errorf("stream %q consumer[%d]: %w", stream.Stream.Name, i, err)
			}
		}
	}

	return nil
}

type StreamProvisionConfig struct {
	Stream    StreamConfig
	DLQ       *DLQConfig
	Consumers []ConsumerProvisionConfig
}

type ConsumerProvisionConfig struct {
	Durable    string
	MaxDeliver int // Business deliveries only. Provision adds three for streams with a DLQ.
	AckWait    time.Duration
}

func (c ConsumerProvisionConfig) validate(hasDLQ bool) error {
	// Without a durable name JetStream generates a new consumer on each run.
	if c.Durable == "" {
		return errors.New("durable consumer name is required")
	}
	if c.MaxDeliver <= 0 || (hasDLQ && c.MaxDeliver > math.MaxInt-dlqDeliveries) {
		return fmt.Errorf("invalid business delivery count %d", c.MaxDeliver)
	}

	return nil
}
