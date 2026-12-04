package repositories

import (
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestOperatorOfferFilters(t *testing.T) {
	paused, err := operatorOfferFilters(catalog.OperatorOfferQuery{Status: "paused"})
	require.NoError(t, err)
	require.Equal(t, bson.M{"paused": true}, paused)

	active, err := operatorOfferFilters(catalog.OperatorOfferQuery{Status: "active"})
	require.NoError(t, err)
	require.Equal(t, bson.M{"active": true, "paused": bson.M{"$ne": true}}, active)

	// An inactive offer is not paused; paused takes precedence.
	inactive, err := operatorOfferFilters(catalog.OperatorOfferQuery{Status: "inactive"})
	require.NoError(t, err)
	require.Equal(t, bson.M{"active": false, "paused": bson.M{"$ne": true}}, inactive)

	_, err = operatorOfferFilters(catalog.OperatorOfferQuery{Status: "other"})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = operatorOfferFilters(catalog.OperatorOfferQuery{Freshness: "other"})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
}
