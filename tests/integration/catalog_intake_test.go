//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCatalogProductIntake(t *testing.T) {
	db := catalogAdmin(t)
	store := services.NewOperator(repositories.NewPublicStore(db))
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
		page, err := store.ListOperatorProducts(t.Context(), catalog.OperatorProductQuery{Cursor: cursor, Limit: 2})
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

func TestOfferRegistrationCapacity(t *testing.T) {
	db := catalogAdmin(t)
	store := services.NewOperator(repositories.NewPublicStore(monitoringDatabase(t)))
	sourceID := "intake-test-source"
	t.Cleanup(func() {
		_, _ = db.Collection("collection_attempts").DeleteMany(context.Background(), bson.M{"source_id": sourceID})
		_, _ = db.Collection("catalog_offers").DeleteMany(context.Background(), bson.M{"source_id": sourceID})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": sourceID})
	})
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), bson.M{"_id": sourceID, "scope": "test", "host": "intake.test", "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/products"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://intake.test/products/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(1), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	_, err = store.RegisterOffer(t.Context(), sourceID, "https://outside.test/products/1")
	require.ErrorIs(t, err, catalog.ErrURLNotApproved)
	count, err := db.Collection("catalog_offers").CountDocuments(t.Context(), bson.M{"source_id": sourceID})
	require.NoError(t, err)
	require.Zero(t, count)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.RegisterOffer(t.Context(), sourceID, fmt.Sprintf("https://intake.test/products/%d", i))
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	var success, full int
	for err := range results {
		if err == nil {
			success++
		} else if errors.Is(err, catalog.ErrOfferLimit) {
			full++
		} else {
			require.NoError(t, err)
		}
	}
	require.Equal(t, 1, success)
	require.Equal(t, 1, full)
	var saved struct {
		URL string `bson:"normalized_url"`
	}
	require.NoError(t, db.Collection("catalog_offers").FindOne(t.Context(), bson.M{"source_id": sourceID}).Decode(&saved))
	_, err = store.RegisterOffer(t.Context(), sourceID, saved.URL)
	var duplicate *catalog.DuplicateOfferError
	require.ErrorAs(t, err, &duplicate)
	require.NotEmpty(t, duplicate.ID)
	offerID, err := bson.ObjectIDFromHex(duplicate.ID)
	require.NoError(t, err)
	_, err = db.Collection("collection_attempts").InsertOne(t.Context(), bson.M{"_id": "00000000-0000-4000-8000-000000000099", "offer_id": offerID, "source_id": sourceID, "actor_id": bson.NewObjectID(), "started_at": time.Now().UTC(), "status": "failed", "reason": "source_unreachable"})
	require.NoError(t, err)
	detail, err := store.GetOffer(t.Context(), duplicate.ID)
	require.NoError(t, err)
	require.Equal(t, saved.URL, detail.URL)
	require.Equal(t, sourceID, detail.Source.ID)
	require.Equal(t, "failed", detail.LastCollection.Status)
	page, err := store.ListOffers(t.Context(), catalog.OperatorOfferQuery{Limit: 100})
	require.NoError(t, err)
	require.NotEmpty(t, page.Items)
	sources, err := store.ListSources(t.Context(), "", 100)
	require.NoError(t, err)
	require.Contains(t, sources.Items, catalog.OperatorSource{ID: sourceID, Name: "Controlled", Category: "test", Domain: "intake.test", ActiveOfferLimit: 1, State: "active"})
}

func TestCatalogLinkIntake(t *testing.T) {
	db := catalogAdmin(t)
	store := services.NewOperator(repositories.NewPublicStore(db))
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
