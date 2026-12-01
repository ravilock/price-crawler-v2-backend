package catalog

import (
	"math/big"
	"sort"
)

// holdPrice applies the 20% threshold to earlier published prices.
// The caller supplies at most the seven most recent eligible prices.
func holdPrice(candidate int64, earlier []int64) bool {
	if len(earlier) < 5 {
		return false
	}
	prices := append([]int64(nil), earlier...)
	sort.Slice(prices, func(i, j int) bool { return prices[i] < prices[j] })
	middle := len(prices) / 2
	// Compare 5*candidate with 4*median without rounding or overflow.
	left := new(big.Int).Mul(big.NewInt(candidate), big.NewInt(10))
	medianTwice := new(big.Int).SetInt64(prices[middle])
	if len(prices)%2 == 0 {
		medianTwice.Add(medianTwice, big.NewInt(prices[middle-1]))
	} else {
		medianTwice.Mul(medianTwice, big.NewInt(2))
	}
	right := medianTwice.Mul(medianTwice, big.NewInt(4))
	return left.Cmp(right) <= 0
}
