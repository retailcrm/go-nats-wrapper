# go-nats-wrapper

Reusable helpers for NATS JetStream.

## Main Usage Scenarios

The wrapper is intended for services that use NATS JetStream as a reliable
background task queue. A typical scenario: a client application publishes a task
to a stream, and a consumer reads it from the queue and passes it further - to an
external service, business logic handler, or another asynchronous process.

### Queue Provisioning

`Provisioner` creates or updates JetStream resources from the service
configuration:

* work queue stream with the specified subjects;
* durable pull consumer for workers;
* separate DLQ stream if the queue needs a dead letter queue.

This allows queue definitions to be kept in the application config and NATS
resources to be provisioned with a separate command before starting the API,
producers, and workers.

Keep resource names and configuration in version control with the application.
Each configured consumer requires a stable `Durable` name. `Provision` rejects
missing names before applying changes. Repeating the command with the same
configuration updates resources in place and preserves consumer progress.

### Publishing Tasks to a Stream

`StreamPublisher` publishes a payload to a subject and returns a JetStream ack:
stream, sequence, and the duplicate flag. This scenario fits APIs or dispatchers
that need to quickly persist a task in the queue and avoid doing long-running
work synchronously with the request.

Publisher can be used to:

* put an incoming command or event into the subject of the required queue;
* split one incoming task into several internal tasks for different handlers;
* hand off work from a synchronous process to background worker processes.

If the message needs NATS headers, use `PublishMsg`. JetStream publish options
can still be passed together with custom headers.

Tests in downstream services can use mocks from
`github.com/retailcrm/go-nats-wrapper/natstest`: `MockStreamPublisher`,
`MockPullConsumer`, and `MockMessage`.

### Pull-Based Task Processing by Workers

`PullConsumer` hides message retrieval from a durable consumer and gives the
worker three basic operations:

* `NextMessage` - receive the next task;
* `Ack` - acknowledge successful processing;
* `Nack` - return the task to the queue with a `NakDelay` delay.

This scenario is designed for independent worker processes that can be scaled
horizontally. Multiple instances read from one durable consumer, and JetStream
distributes tasks between them.

### Retry and DLQ

Set `ConsumerProvisionConfig.MaxDeliver` to the positive number of business
deliveries **N**. Configure `StreamProvisionConfig.DLQ` and the worker's
`DLQStream` together. At startup the worker reads the server limit once
from `CachedInfo()` and subtracts three when `DLQStream` is set. The server
limit must be finite and leave at least one business delivery.

| Configuration | JetStream MaxDeliver | After the Nth business failure |
| --- | --- | --- |
| With DLQ | N + 3 | Nack with delay. Only the wrapper handles the next three deliveries. |
| Without DLQ | N | Acknowledge the original message. |

For example, with N = 3 the worker receives deliveries 1–3. On deliveries 4–6,
`NextMessage` makes one DLQ publish attempt per delivery, with client retries
disabled. The wrapper sets `Nats-Expected-Stream` to `DLQStream` and calls
`DoubleAck` on the original only after receiving a successful `PubAck` from
that stream. If `DoubleAck` fails, `NextMessage` returns an error. The server
may have received the ACK, so the wrapper sends no further acknowledgement.
Redelivery is possible.

JetStream checks the expected stream and the Go client validates the `PubAck`.
After each of the first two publish errors the wrapper requests a delayed retry.
After the third failure it logs an error and leaves the original unacknowledged
in the work stream. `NextMessage` continues looking for business deliveries.

Explicit retries use a positive `NakDelay` plus optional random jitter in
[0, `NakDelayJitter`]. If a worker stops before sending an ACK or NAK,
JetStream redelivers after `AckWait`. Set it long enough to cover processing
and the stream lookup, DLQ publish and acknowledgement timeouts. Each delivery counts even if a worker crashes.

**Upgrade order.** Stop old workers, run provisioning, then start new workers.
Old workers could process the additional deliveries as business tasks.
Remove `MaxDeliver` from `PullConsumerConfig`. Restart workers after changing
the server limit. A stale but valid limit can change how many deliveries
reach the business handler.

Every work stream must explicitly list at least one subject in `StreamConfig.Subjects`.
Set `DLQStream` to the name in `StreamProvisionConfig.DLQ.Name`.
The provisioner prefixes each work stream subject pattern with `dlq.`.
For example, `tasks.*` becomes `dlq.tasks.*`, and the worker transfers
`tasks.created` to `dlq.tasks.created`. Work streams cannot overlap `dlq.>`,
even when they have no DLQ.

Each DLQ transfer uses `Nats-Msg-Id` of the form
`dlq:<source stream name>@<creation time in Unix nanoseconds>:<source stream sequence>`.
Workers need permission to request `$JS.API.STREAM.INFO.<source stream name>`
on each transfer attempt. A failed lookup counts as a failed attempt.
Retries within the DLQ duplicate window reuse the same ID, even across workers.
Recreating the source stream changes its creation time and therefore the ID.

Set `StreamConfig.DuplicateWindow` and `DLQConfig.DuplicateWindow` independently
to control how long each stream tracks `Nats-Msg-Id` values. Leave either field
at zero to use the JetStream default for that stream.

When configured, the DLQ uses the supplied stream name and WorkQueue retention.
It allows one consumer, and the provisioner creates none for the DLQ.
Messages expire 30 days after publication to the DLQ. There are no limits on
message count, per-subject count, or total bytes.

Before updating an existing DLQ, archive any messages older than 30 days that you need to keep.

### Connection Management

All components use the same JetStream connection configuration: client name,
connection timeout, reconnect policy, reconnect buffer size, user/password, and
TLS files. For long-running workers, `OnClosed` can be provided: the callback is
called after an established connection is closed if reconnect did not help. In
the application, this is convenient to use as a fatal signal for a supervisor or
error observer.

## Usage Examples

```go
connection := natswrapper.ConnectionConfig{
	Host:                "queue",
	Port:                4222,
	Name:                "service-name",
	ConnectTimeout:      3 * time.Second,
	ReconnectAttempts:   3,
	ReconnectInterval:   time.Second,
	ReconnectBufferSize: 8 << 20,
	OnClosed: func(err error) {
		// Trigger application shutdown or error reporting.
	},
}

jetStream := natswrapper.JetStreamConfig{
	Connection:       connection,
	OperationTimeout: 15 * time.Second,
}

provisioner, err := natswrapper.NewProvisioner(natswrapper.ProvisionerConfig{
	JetStream: jetStream,
	Streams: []natswrapper.StreamProvisionConfig{
		{
			Stream: natswrapper.StreamConfig{
				Name:     "SERVICE_NAME_TASKS",
				Subjects: []string{"service-name.tasks"},
			},
			DLQ: &natswrapper.DLQConfig{
				Name: "SERVICE_NAME_TASKS_DLQ",
			},
			Consumers: []natswrapper.ConsumerProvisionConfig{
				{
					Durable:    "SERVICE_NAME_TASKS",
					MaxDeliver: 3,
					AckWait:    30 * time.Second,
				},
			},
		},
	},
}, logger)
if err != nil {
	return err
}
defer provisioner.Close()

if err := provisioner.Provision(ctx); err != nil {
	return err
}

publisher, err := natswrapper.NewStreamPublisher(natswrapper.StreamPublisherConfig{
	JetStream: jetStream,
}, logger)
if err != nil {
	return err
}
defer publisher.Close()

_, err = publisher.Publish(ctx, "service-name.tasks", payload)

_, err = publisher.PublishMsg(
	ctx,
	&nats.Msg{
		Subject: "service-name.tasks",
		Data:    payload,
		Header: nats.Header{
			"X-Request-Id": []string{requestID},
		},
	},
)

consumer, err := natswrapper.NewPullConsumer(natswrapper.PullConsumerConfig{
	JetStream:                jetStream,
	Stream:                   "SERVICE_NAME_TASKS",
	Consumer:                 "SERVICE_NAME_TASKS",
	DLQStream:                "SERVICE_NAME_TASKS_DLQ",
	NakDelay:                 30 * time.Second,
	NakDelayJitter:           time.Minute,
	PullMaxMessages:          100,
}, logger)
```
