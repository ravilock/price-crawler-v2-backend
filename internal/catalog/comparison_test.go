package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestComparePublishedRows(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	price := int64(100)
	first, second := bson.NewObjectID(), bson.NewObjectID()
	row := func(id bson.ObjectID, when time.Time, status string, amount *int64) publishedRow {
		var r publishedRow
		r.Offer.ID = id
		r.Observation.CollectedAt = when
		r.Observation.Availability = status
		r.Observation.PriceCents = amount
		r.Observation.PaymentCondition = "pix"
		return r
	}
	result := compareRows([]publishedRow{
		row(first, now.Add(-time.Hour), "available", &price),
		row(first, now.Add(-2*time.Hour), "available", &price),
		row(second, now.Add(-time.Hour), "available", &price),
	}, now)
	require.Len(t, result.Offers, 2)
	require.Equal(t, []string{first.Hex(), second.Hex()}, result.BestOfferIDs)

	result = compareRows([]publishedRow{
		row(first, now.Add(-24*time.Hour), "available", &price),
		row(second, now.Add(-time.Hour), "unknown", &price),
	}, now)
	require.Empty(t, result.BestOfferIDs)
	require.Equal(t, "expired", result.Offers[0].Freshness)
	require.False(t, result.Offers[1].Eligible)
}
