//go:build integration && e2e

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestReviewObservationPreviewEndToEnd drives the restricted review detail
// through the live API. A manager reads the saved observation preview, and a
// missing observation keeps the review accessible without a preview.
func TestReviewObservationPreviewEndToEnd(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "review-preview-e2e"
	domain := "review-preview-e2e.test"
	product := bson.NewObjectID()
	offer := bson.NewObjectID()
	observationID := "61000000-0000-4000-8000-0000000000aa"
	reviewID := "62000000-0000-4000-8000-0000000000aa"
	t.Cleanup(func() {
		background := context.Background()
		_, _ = db.Collection("catalog_reviews").DeleteOne(background, bson.M{"_id": reviewID})
		_, _ = db.Collection("price_observations").DeleteMany(background, bson.M{"offer_id": offer})
		_, _ = db.Collection("catalog_offers").DeleteOne(background, bson.M{"_id": offer})
		_, _ = db.Collection("product_identities").DeleteOne(background, bson.M{"_id": product})
		_, _ = db.Collection("catalog_sources").DeleteOne(background, bson.M{"_id": source})
	})
	insert := func(name string, doc bson.M) {
		t.Helper()
		_, err := db.Collection(name).InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	insert("catalog_sources", bson.M{"_id": source, "scope": "test", "host": domain, "store_name": "Review", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://" + domain + "/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	insert("product_identities", bson.M{"_id": product, "title_normalized": "review preview e2e", "variant": bson.M{"description": "one"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "created_at": now, "updated_at": now})
	insert("catalog_offers", bson.M{"_id": offer, "source_id": source, "normalized_url": "https://" + domain + "/1", "active": true, "created_at": now, "updated_at": now})
	insert("price_observations", bson.M{"_id": observationID, "offer_id": offer, "collected_at": now, "adapter_version": "test", "identity_evidence": bson.M{"title": "Filamento PLA", "brand": "Marca", "model": "PLA-1KG", "gtin": "00012345600012"}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(7990), "payment_condition": "pix"})
	insert("catalog_reviews", bson.M{"_id": reviewID, "kind": "identity", "offer_id": offer, "observation_id": observationID, "status": "pending", "reason": "review", "created_at": now})

	kc := newKeycloakFixture(t)
	manager := kc.provisionUser(t)
	kc.appRoles(t).assignOnly(t, manager, "manager")
	token := kc.signIn(t, manager)
	base := requiredSetting(t, "API_URL") + "/api/v1"

	status, body := stackAPICall(t, kc, token, http.MethodGet, base+"/operations/catalog/reviews/"+reviewID, "", nil)
	require.Equal(t, http.StatusOK, status, string(body))
	var review catalog.Review
	require.NoError(t, json.Unmarshal(body, &review))
	require.NotNil(t, review.ObservationPreview)
	require.Equal(t, "Filamento PLA", review.ObservationPreview.Identity.Title)
	require.Equal(t, "Marca", review.ObservationPreview.Identity.Brand)
	require.Equal(t, "PLA-1KG", review.ObservationPreview.Identity.Model)
	require.NotNil(t, review.ObservationPreview.Price)
	require.EqualValues(t, 7990, review.ObservationPreview.Price.AmountCents)
	require.Equal(t, "available", review.ObservationPreview.Availability)
	require.NotContains(t, string(body), "evidence")

	_, err := db.Collection("price_observations").DeleteOne(ctx, bson.M{"_id": observationID})
	require.NoError(t, err)
	status, body = stackAPICall(t, kc, token, http.MethodGet, base+"/operations/catalog/reviews/"+reviewID, "", nil)
	require.Equal(t, http.StatusOK, status, string(body))
	require.NotContains(t, string(body), "observationPreview")
}
