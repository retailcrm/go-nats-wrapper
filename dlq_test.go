package natswrapper

import (
	"testing"

	natsdriver "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

func TestApplicationHeadersPreservesOriginal(t *testing.T) {
	headers := natsdriver.Header{
		"Nats-Rollup": {"sub"},
		"X-Nats-Tag":  {"first", "second"},
	}
	got := applicationHeaders(headers)
	require.Equal(t, natsdriver.Header{"X-Nats-Tag": {"first", "second"}}, got)

	got["X-Nats-Tag"][0] = "changed"
	require.Equal(t, []string{"first", "second"}, headers["X-Nats-Tag"])
	require.Equal(t, []string{"sub"}, headers["Nats-Rollup"])
}
