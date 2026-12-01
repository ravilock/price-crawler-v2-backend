package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHoldPrice(t *testing.T) {
	cases := []struct {
		name      string
		candidate int64
		earlier   []int64
		hold      bool
	}{
		{"fewer than five", 1, []int64{100, 100, 100, 100}, false},
		{"exact threshold", 80, []int64{100, 100, 100, 100, 100}, true},
		{"above threshold", 81, []int64{100, 100, 100, 100, 100}, false},
		{"even median exact threshold", 82, []int64{200, 102, 50, 104, 100, 103}, true},
		{"even median above threshold", 83, []int64{200, 102, 50, 104, 100, 103}, false},
		{"large values", 7205759403792792, []int64{9007199254740990, 9007199254740990, 9007199254740990, 9007199254740990, 9007199254740990}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.hold, holdPrice(tc.candidate, tc.earlier))
		})
	}
}
