package natswrapper

import (
	"slices"
	"strings"

	natsdriver "github.com/nats-io/nats.go"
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
