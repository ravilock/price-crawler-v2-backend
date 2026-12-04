//go:build integration && e2e

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestOperationsDashboardEndToEnd drives the operations reads through the live
// API: the dashboard counts, the filtered job list, and the filtered offer list
// for one source domain.
func TestOperationsDashboardEndToEnd(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "ops-end-to-end"
	domain := "ops-e2e.test"
	product := bson.NewObjectID()
	offer := bson.NewObjectID()
	t.Cleanup(func() {
		background := context.Background()
		_, _ = db.Collection("offer_publications").DeleteMany(background, bson.M{"offer_id": offer})
		_, _ = db.Collection("price_observations").DeleteMany(background, bson.M{"offer_id": offer})
		_, _ = db.Collection("catalog_jobs").DeleteMany(background, bson.M{"target": offer.Hex()})
		_, _ = db.Collection("catalog_offers").DeleteOne(background, bson.M{"_id": offer})
		_, _ = db.Collection("product_identities").DeleteOne(background, bson.M{"_id": product})
		_, _ = db.Collection("catalog_sources").DeleteOne(background, bson.M{"_id": source})
	})
	insert := func(name string, doc bson.M) {
		t.Helper()
		_, err := db.Collection(name).InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	insert("catalog_sources", bson.M{"_id": source, "scope": "test", "host": domain, "store_name": "Ops", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://" + domain + "/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	insert("product_identities", bson.M{"_id": product, "title_normalized": "ops e2e", "display_title": "Ops e2e", "variant": bson.M{"description": "one"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "search": bson.M{"title": "ops e2e"}, "created_at": now, "updated_at": now})
	insert("catalog_offers", bson.M{"_id": offer, "source_id": source, "normalized_url": "https://" + domain + "/1", "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "test", "actor_id": bson.NewObjectID(), "verified_at": now, "brand": "ops", "model": "one"}})
	insert("price_observations", bson.M{"_id": "61000000-0000-4000-8000-000000000001", "offer_id": offer, "collected_at": now, "adapter_version": "test", "identity_evidence": bson.M{"title": "Ops e2e", "title_search": "ops e2e"}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(1000), "payment_condition": "pix"})
	insert("offer_publications", bson.M{"_id": "61000000-0000-4000-8000-000000000001", "offer_id": offer, "collected_at": now, "decided_at": now, "decision": models.PublicationDecisionPublished, "reason": "accepted"})
	insert("catalog_jobs", bson.M{"_id": "72000000-0000-4000-8000-000000000001", "operation": models.JobOperationOfferCollection, "target": offer.Hex(), "open": false, "due_at": now, "origins": bson.A{"manual"}, "dispatch_state": models.JobDispatchSent, "attempt_count": int32(1), "outcome": models.JobOutcomeFailed, "listed_at": now})

	kc := newKeycloakFixture(t)
	manager := kc.provisionUser(t)
	kc.appRoles(t).assignOnly(t, manager, "manager")
	token := kc.signIn(t, manager)
	base := requiredSetting(t, "API_URL") + "/api/v1"

	status, body := stackAPICall(t, kc, token, http.MethodGet, base+"/operations/catalog/dashboard?status=failed&domain="+domain, "", nil)
	require.Equal(t, http.StatusOK, status, string(body))
	var dashboard catalog.OperatorDashboard
	require.NoError(t, json.Unmarshal(body, &dashboard))
	require.NotNil(t, dashboard.FailedCollections)
	require.GreaterOrEqual(t, dashboard.FailedCollections.Count, int64(1))
	require.Nil(t, dashboard.PendingReviews)

	status, body = stackAPICall(t, kc, token, http.MethodGet, base+"/operations/catalog/jobs?operation=product_retrieval&status=failed&domain="+domain, "", nil)
	require.Equal(t, http.StatusOK, status, string(body))
	var page catalog.JobPage
	require.NoError(t, json.Unmarshal(body, &page))
	require.NotEmpty(t, page.Items)
	require.Equal(t, "72000000-0000-4000-8000-000000000001", page.Items[0].ID)
	require.NotNil(t, page.Items[0].ListedAt)

	status, body = stackAPICall(t, kc, token, http.MethodGet, base+"/operations/catalog/offers?freshness=current&domain="+domain, "", nil)
	require.Equal(t, http.StatusOK, status, string(body))
	var offers catalog.OfferPage
	require.NoError(t, json.Unmarshal(body, &offers))
	require.Len(t, offers.Items, 1)
	require.Equal(t, offer.Hex(), offers.Items[0].ID)
}
