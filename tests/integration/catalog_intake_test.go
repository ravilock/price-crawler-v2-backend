//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCatalogProductIntake(t *testing.T) {
	db := catalogAdmin(t)
	store := catalog.NewPublicStore(db)
	id := bson.NewObjectID()
	t.Cleanup(func() { _, _ = db.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": id}) })
	gtin := "00012345600012"
	input := catalog.ProductInput{Title: "  TEST Product ", GTIN: &gtin, Variant: catalog.Variant{Description: "Blue"}, Packaging: catalog.Packaging{Description: "One box", UnitCount: 1}}
	product, created, err := store.CreateProduct(t.Context(), id.Hex(), input)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "test product", product.Title)
	require.Equal(t, gtin, product.GTIN)
	cursor := ""
	found := false
	for {
		page, err := store.ListOperatorProducts(t.Context(), cursor, 2)
		require.NoError(t, err)
		for _, item := range page.Items {
			if item.ID == id.Hex() {
				found = true
				require.Equal(t, gtin, item.GTIN)
			}
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
	}
	require.True(t, found)
	input.Title = "test product"
	_, created, err = store.CreateProduct(t.Context(), id.Hex(), input)
	require.NoError(t, err)
	require.False(t, created)
	input.Packaging.UnitCount = 2
	_, _, err = store.CreateProduct(t.Context(), id.Hex(), input)
	require.ErrorIs(t, err, catalog.ErrProductConflict)
	count, err := db.Collection("product_identities").CountDocuments(t.Context(), bson.M{"_id": id})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestCatalogLinkIntake(t *testing.T) {
	db := catalogAdmin(t)
	store := catalog.NewPublicStore(db)
	productID, offerID, actorID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = db.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
		_, _ = db.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": productID})
	})
	brand, model := "Example", "A1"
	_, _, err := store.CreateProduct(t.Context(), productID.Hex(), catalog.ProductInput{Title: "Link test", Brand: &brand, Model: &model, Variant: catalog.Variant{Description: "blue"}, Packaging: catalog.Packaging{Description: "box", UnitCount: 1}})
	require.NoError(t, err)
	now := time.Now().UTC()
	_, err = db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": "link-test", "normalized_url": "https://link.test/" + offerID.Hex(), "active": true, "created_at": now, "updated_at": now})
	require.NoError(t, err)
	input := catalog.LinkInput{ProductID: productID.Hex(), EvidenceMethod: "brand_model", EvidenceReference: "verified record", ObservedBrand: "example", ObservedModel: "a1"}
	input.ObservedModel = "other"
	require.ErrorIs(t, store.ApproveLink(t.Context(), offerID.Hex(), actorID, input), catalog.ErrIdentityMismatch)
	var before bson.M
	require.NoError(t, db.Collection("catalog_offers").FindOne(t.Context(), bson.M{"_id": offerID}).Decode(&before))
	require.NotContains(t, before, "link")
	input.ObservedModel = "a1"
	require.NoError(t, store.ApproveLink(t.Context(), offerID.Hex(), actorID, input))
	_, err = db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"_id": offerID}, bson.M{"$set": bson.M{"link.variant": "blue", "link.packaging": "box", "link.unit_count": int32(1)}})
	require.NoError(t, err)
	input.ObservedVariant.Description = "Different description"
	input.ObservedPackaging = catalog.Packaging{Description: "Different package", UnitCount: 2}
	require.NoError(t, store.ApproveLink(t.Context(), offerID.Hex(), bson.NewObjectID(), input))
	input.EvidenceReference = "different record"
	require.ErrorIs(t, store.ApproveLink(t.Context(), offerID.Hex(), actorID, input), catalog.ErrLinkConflict)
}
