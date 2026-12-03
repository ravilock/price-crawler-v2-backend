package repositories

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCursorScope(t *testing.T) {
	product := "0123456789abcdef01234567"
	cursor := encodeCursor(pageCursor{Route: "history", Product: product, Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), ID: "00000000-0000-4000-8000-000000000001"})
	_, err := decodeCursor(*cursor, "history", product)
	require.NoError(t, err)
	_, err = decodeCursor(*cursor, "history", "1123456789abcdef01234567")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = decodeCursor(*cursor, "products", "")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = decodeCursor("not-valid", "products", "")
	require.ErrorIs(t, err, ErrInvalidInput)
	longTitle := strings.Repeat("x", 1000)
	listCursor := encodeCursor(pageCursor{Route: "products", Title: longTitle, ID: product})
	decoded, err := decodeCursor(*listCursor, "products", "")
	require.NoError(t, err)
	require.Equal(t, longTitle, decoded.Title)
	offerCursor := encodeCursor(pageCursor{Route: "operator_offers", ID: product})
	_, err = decodeCursor(*offerCursor, "operator_offers", "")
	require.NoError(t, err)
	_, err = decodeCursor(*offerCursor, "operator_sources", "")
	require.ErrorIs(t, err, ErrInvalidInput)
	sourceCursor := encodeCursor(pageCursor{Route: "operator_sources", ID: "test-source"})
	_, err = decodeCursor(*sourceCursor, "operator_sources", "")
	require.NoError(t, err)
}

func TestPublishedRowDecodesProductIdentity(t *testing.T) {
	id := bson.NewObjectID()
	data, err := bson.Marshal(bson.M{
		"_id": id, "title_normalized": "example", "variant": bson.M{"description": "blue"},
		"packaging": bson.M{"description": "single", "unit_count": int32(1)},
	})
	require.NoError(t, err)
	var row publishedRow
	require.NoError(t, bson.Unmarshal(data, &row))
	require.Equal(t, id.Hex(), publicProduct(row.Product, nil).ID)
	require.Equal(t, "blue", row.Product.Variant.Description)
	require.EqualValues(t, 1, row.Product.Packaging.UnitCount)
}
