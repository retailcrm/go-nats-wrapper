package natswrapper

import (
	"fmt"
	"slices"
	"strings"

	natsdriver "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const dlqPrefix = "dlq."

func hasDLQPrefix(subject string) bool {
	return strings.HasPrefix(subject, dlqPrefix)
}

func dlqSubject(subject string) string {
	return dlqPrefix + subject
}

func overlapsDLQNamespace(pattern string) bool {
	return hasDLQPrefix(pattern) || pattern == ">" || strings.HasPrefix(pattern, "*.")
}

func applicationHeaders(headers natsdriver.Header) natsdriver.Header {
	result := make(natsdriver.Header, len(headers))

	for key, values := range headers {
		if strings.HasPrefix(strings.ToLower(key), "nats-") {
			continue
		}

		result[key] = slices.Clone(values)
	}

	return result
}

func dlqMessageID(info *jetstream.StreamInfo, meta *jetstream.MsgMetadata) (string, error) {
	if info == nil || info.Created.IsZero() || meta.Sequence.Stream == 0 {
		return "", fmt.Errorf("missing stream creation time or sequence for %q", meta.Stream)
	}

	// A delivery from a deleted stream must not use its replacement's ID.
	if meta.Timestamp.Before(info.Created) {
		return "", fmt.Errorf("message predates current stream %q", meta.Stream)
	}

	return fmt.Sprintf("dlq:%s@%d:%d", meta.Stream, info.Created.UnixNano(), meta.Sequence.Stream), nil
}
