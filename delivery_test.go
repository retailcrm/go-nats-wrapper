package natswrapper

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeliveryLimit(t *testing.T) {
	for _, tc := range []struct {
		n    int
		dlq  bool
		want int
	}{
		{1, true, 4},
		{3, true, 6},
		{3, false, 3},
		{0, true, 0},
		{-1, false, 0},
	} {
		limit, err := deliveryLimit(tc.n, tc.dlq)
		if tc.want == 0 {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, limit)
	}
}

func TestBusinessDeliveryLimit(t *testing.T) {
	for _, tc := range []struct {
		maxDeliver int
		dlq        bool
		want       uint64
	}{
		{6, true, 3},
		{4, true, 1},
		{3, false, 3},
		{1, false, 1},
		{3, true, 0},
		{2, true, 0},
		{0, false, 0},
		{-1, false, 0},
		{-1, true, 0},
	} {
		got, err := businessDeliveryLimit(tc.maxDeliver, tc.dlq)
		if tc.want == 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.want, got)
	}
}
