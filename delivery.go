package natswrapper

import "fmt"

const dlqDeliveries = 3

func deliveryLimit(n int, hasDLQ bool) int {
	if hasDLQ {
		return n + dlqDeliveries
	}

	return n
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
