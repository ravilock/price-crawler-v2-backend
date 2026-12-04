package repositories

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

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
