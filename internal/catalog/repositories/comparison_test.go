package repositories

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCurrentSourcePrefersCurrentApprovalAndDropsHistoryOnly(t *testing.T) {
	require.True(t, CurrentSource(true, false, false), "a published decision is a current source")
	require.True(t, CurrentSource(false, true, true), "a current approval wins over a history-only approval")
	require.False(t, CurrentSource(true, false, true), "a history-only approval removes a published decision")
	require.False(t, CurrentSource(false, false, false), "a held observation without approval is not a source")
}

func TestCurrentPriceFreshnessBoundary(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		collected time.Time
		want      string
	}{
		{name: "just inside", collected: now.Add(-CurrentPriceWindow + time.Second), want: FreshnessCurrent},
		{name: "exactly at window", collected: now.Add(-CurrentPriceWindow), want: FreshnessExpired},
		{name: "beyond window", collected: now.Add(-CurrentPriceWindow - time.Second), want: FreshnessExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evaluation := CurrentPriceEvaluation{CurrentSource: true, CollectedAt: tc.collected}
			require.Equal(t, tc.want, evaluation.Freshness(now))
		})
	}
}

func TestCurrentPriceEligibilityRequirements(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	price := int64(1000)
	for _, tc := range []struct {
		name       string
		evaluation CurrentPriceEvaluation
		want       bool
	}{
		{name: "eligible", evaluation: CurrentPriceEvaluation{CurrentSource: true, Availability: "available", PriceCents: &price, CollectedAt: now.Add(-time.Hour)}, want: true},
		{name: "not a current source", evaluation: CurrentPriceEvaluation{Availability: "available", PriceCents: &price, CollectedAt: now.Add(-time.Hour)}, want: false},
		{name: "unavailable", evaluation: CurrentPriceEvaluation{CurrentSource: true, Availability: "unavailable", PriceCents: &price, CollectedAt: now.Add(-time.Hour)}, want: false},
		{name: "no price", evaluation: CurrentPriceEvaluation{CurrentSource: true, Availability: "available", CollectedAt: now.Add(-time.Hour)}, want: false},
		{name: "future observation", evaluation: CurrentPriceEvaluation{CurrentSource: true, Availability: "available", PriceCents: &price, CollectedAt: now.Add(time.Minute)}, want: false},
		{name: "expired observation", evaluation: CurrentPriceEvaluation{CurrentSource: true, Availability: "available", PriceCents: &price, CollectedAt: now.Add(-CurrentPriceWindow - time.Minute)}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.evaluation.Eligible(now))
		})
	}
}
