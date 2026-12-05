package repositories

import (
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"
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

func dget(t *testing.T, doc bson.D, key string) any {
	t.Helper()
	for _, element := range doc {
		if element.Key == key {
			return element.Value
		}
	}
	t.Fatalf("missing key %q", key)
	return nil
}

func TestProductMatchBuildsSearchPredicate(t *testing.T) {
	require.Empty(t, productMatch(catalog.CatalogQuery{}))

	q := productMatch(catalog.CatalogQuery{Q: "Padrão"})
	conditions := dget(t, q, "$and").(bson.A)
	require.Len(t, conditions, 1)
	orConditions := dget(t, conditions[0].(bson.D), "$or").(bson.A)
	require.Len(t, orConditions, 4)
	// The folded query keeps no accents and no case.
	title := dget(t, orConditions[0].(bson.D), "search.title").(bson.D)
	require.Equal(t, "padrao", dget(t, title, "$regex"))
	require.Equal(t, "Padrão", dget(t, orConditions[3].(bson.D), "gtin"))

	both := productMatch(catalog.CatalogQuery{Q: "pla", Brand: "Marca"})
	require.Len(t, dget(t, both, "$and").(bson.A), 2)
	brand := dget(t, dget(t, both, "$and").(bson.A)[1].(bson.D), "search.brand").(bson.D)
	require.Equal(t, "marca", dget(t, brand, "$regex"))

	literal := productMatch(catalog.CatalogQuery{Brand: "CrÉa.*"})
	brand = dget(t, dget(t, literal, "$and").(bson.A)[0].(bson.D), "search.brand").(bson.D)
	require.Equal(t, `crea\.\*`, dget(t, brand, "$regex"))
}

func TestMatchedAndEligibleExpressions(t *testing.T) {
	require.Equal(t, true, dget(t, matchedExpression("", ""), "$literal"))

	matched := matchedExpression("robocore", "available")
	conditions := dget(t, matched, "$and").(bson.A)
	require.Len(t, conditions, 2)
	require.Equal(t, "robocore", dget(t, conditions[0].(bson.D), "$eq").(bson.A)[1])
	require.Equal(t, "available", dget(t, conditions[1].(bson.D), "$eq").(bson.A)[1])

	eligible := eligibleExpression(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	require.Len(t, dget(t, eligible, "$and").(bson.A), 5)
}

func TestCatalogFiltersAndContinuation(t *testing.T) {
	require.Equal(t, "availability=available&brand=marca&q=padrao&store=robocore",
		catalogFilters(catalog.CatalogQuery{Q: "Padrão", Brand: "Marca", Store: "robocore", Availability: "available"}))

	id := bson.NewObjectID()
	price := int64(1000)
	best := dget(t, productContinuation("best_price", requests.CursorPosition{Title: "b", ID: id.Hex(), Price: &price}), "$match").(bson.D)
	require.NotNil(t, dget(t, best, "$or"))

	byTitle := dget(t, productContinuation("", requests.CursorPosition{Title: "b", ID: id.Hex()}), "$match").(bson.D)
	require.NotNil(t, dget(t, byTitle, "$or"))
}
