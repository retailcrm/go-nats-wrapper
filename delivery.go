package natswrapper

import (
	"fmt"
	"math"
)

const dlqDeliveries = 3

func deliveryLimit(n int, hasDLQ bool) (int, error) {
	if n <= 0 || (hasDLQ && n > math.MaxInt-dlqDeliveries) {
		return 0, fmt.Errorf("invalid business delivery count %d", n)
	}

	if hasDLQ {
		return n + dlqDeliveries, nil
	}

	return n, nil
}

func businessDeliveryLimit(maxDeliver int, hasDLQ bool) (uint64, error) {
	reserved := 0

	if hasDLQ {
		reserved = dlqDeliveries
	}

	if maxDeliver <= reserved {
		return 0, fmt.Errorf("MaxDeliver must exceed %d, got %d", reserved, maxDeliver)
	}

	return uint64(maxDeliver - reserved), nil
}
