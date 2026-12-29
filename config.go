package natswrapper

import "time"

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
	Name     string
	Subjects []string
	Replicas int
}

type PullConsumerConfig struct {
	JetStream       JetStreamConfig
	Stream          string
	Consumer        string
	DLQSubject      string
	NakDelay        time.Duration
	NakDelayJitter  time.Duration
	PullMaxMessages int
}

type StreamPublisherConfig struct {
	JetStream JetStreamConfig
}

type ProvisionerConfig struct {
	JetStream JetStreamConfig
	Streams   []StreamProvisionConfig
}

type StreamProvisionConfig struct {
	Stream    StreamConfig
	DLQ       *StreamConfig
	Consumers []ConsumerProvisionConfig
}

type ConsumerProvisionConfig struct {
	Durable    string
	MaxDeliver int // Business deliveries only. Provision adds three for streams with a DLQ.
	AckWait    time.Duration
}
