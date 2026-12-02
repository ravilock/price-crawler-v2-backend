//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type collectionProfile struct{ ID bson.ObjectID }

func (s collectionProfile) LoadOrCreate(context.Context, string, string, string) (profile.Profile, error) {
	return profile.Profile{ID: s.ID}, nil
}

func TestCollectionHTTPJourney(t *testing.T) {
	admin := catalogAdmin(t)
	app := monitoringDatabase(t)
	var conflicting atomic.Bool
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondary := ""
		if conflicting.Load() {
			secondary = ` data-stock-secondary="unavailable"`
		}
		_, _ = io.WriteString(w, `<article data-gtin="00012345600012" data-stock="available"`+secondary+` data-currency="BRL" data-price="12.34" data-payment="pix"></article>`)
	}))
	t.Cleanup(store.Close)
	sourceURL, err := url.Parse(store.URL)
	require.NoError(t, err)
	sourceID, productID, offerID, actorID := "http-collection-test", bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	unlinkedID := bson.NewObjectID()
	requestID := "40000000-0000-4000-8000-000000000001"
	conflictID := "40000000-0000-4000-8000-000000000002"
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "collection_attempts"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": offerID})
		}
		_, _ = admin.Collection("collection_evidence").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{requestID, conflictID}}})
		_, _ = admin.Collection("catalog_offers").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{offerID, unlinkedID}}})
		_, _ = admin.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": productID})
		_, _ = admin.Collection("source_request_state").DeleteOne(context.Background(), bson.M{"_id": sourceID})
		_, _ = admin.Collection("domain_request_state").DeleteOne(context.Background(), bson.M{"_id": sourceURL.Hostname()})
		_, _ = admin.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": sourceID})
	})
	now := time.Now().UTC()
	_, err = admin.Collection("catalog_sources").InsertOne(t.Context(), bson.M{"_id": sourceID, "scope": "test", "host": sourceURL.Hostname(), "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/products"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{store.URL + "/products/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	_, err = admin.Collection("product_identities").InsertOne(t.Context(), bson.M{"_id": productID, "title_normalized": "http collection", "gtin": "00012345600012", "variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "created_at": now, "updated_at": now})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": sourceID, "normalized_url": store.URL + "/products/1", "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": productID, "evidence_method": "gtin", "evidence_reference": "test", "actor_id": actorID, "verified_at": now, "gtin": "00012345600012"}})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": unlinkedID, "source_id": sourceID, "normalized_url": store.URL + "/products/2", "active": true, "created_at": now, "updated_at": now})
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "test", Name: "test", Email: "test@example.com", Roles: []string{"manager"}}, nil
	}
	server := httpapi.New(nil, logger)
	collection := services.NewCollectionService(repositories.NewCollection(app), repositories.NewSource(app), repositories.NewPublication(app, nil), repositories.NewDomainAdmission(app))
	httpapi.RegisterOperatorCollections(server, collection, verify, collectionProfile{ID: actorID}, logger)
	httpapi.RegisterPublicCatalog(server, services.NewPublic(repositories.NewPublicStore(app)))
	denied := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/"+unlinkedID.Hex()+"/collections", nil)
	denied.Header.Set("Authorization", "Bearer manager")
	denied.Header.Set("Idempotency-Key", requestID)
	deniedResponse := httptest.NewRecorder()
	server.ServeHTTP(deniedResponse, denied)
	require.Equal(t, http.StatusConflict, deniedResponse.Code)
	require.Contains(t, deniedResponse.Body.String(), "link_required")
	count, err := admin.Collection("collection_attempts").CountDocuments(t.Context(), bson.M{"_id": requestID})
	require.NoError(t, err)
	require.Zero(t, count)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/"+offerID.Hex()+"/collections", nil)
	req.Header.Set("Authorization", "Bearer manager")
	req.Header.Set("Idempotency-Key", requestID)
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var result catalog.CollectionResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	require.Equal(t, "published", result.Status)
	var domainState bson.M
	require.NoError(t, admin.Collection("domain_request_state").FindOne(t.Context(), bson.M{"_id": sourceURL.Hostname()}).Decode(&domainState))
	require.NotNil(t, domainState["last_start_at"])
	publicPath := "/api/v1/catalog/products/" + productID.Hex()
	publicResponse := httptest.NewRecorder()
	server.ServeHTTP(publicResponse, httptest.NewRequest(http.MethodGet, publicPath, nil))
	require.Equal(t, http.StatusOK, publicResponse.Code)
	var comparison catalog.Comparison
	require.NoError(t, json.Unmarshal(publicResponse.Body.Bytes(), &comparison))
	require.Equal(t, []string{offerID.Hex()}, comparison.BestOfferIDs)
	require.EqualValues(t, 1234, comparison.Offers[0].Price.AmountCents)
	conflicting.Store(true)
	_, err = admin.Collection("source_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$set": bson.M{"next_start_at": time.Now().UTC().Add(-time.Second)}})
	require.NoError(t, err)
	cooldown := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/"+offerID.Hex()+"/collections", nil)
	cooldown.Header.Set("Authorization", "Bearer manager")
	cooldown.Header.Set("Idempotency-Key", conflictID)
	cooldownResponse := httptest.NewRecorder()
	server.ServeHTTP(cooldownResponse, cooldown)
	require.Equal(t, http.StatusTooManyRequests, cooldownResponse.Code, cooldownResponse.Body.String())
	require.Contains(t, cooldownResponse.Body.String(), "source_cooldown")
	count, err = admin.Collection("collection_attempts").CountDocuments(t.Context(), bson.M{"_id": conflictID})
	require.NoError(t, err)
	require.Zero(t, count)
	_, err = admin.Collection("domain_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceURL.Hostname()}, bson.M{"$set": bson.M{"next_start_at": time.Now().UTC().Add(-time.Second)}})
	require.NoError(t, err)
	conflict := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/"+offerID.Hex()+"/collections", nil)
	conflict.Header.Set("Authorization", "Bearer manager")
	conflict.Header.Set("Idempotency-Key", conflictID)
	conflictResponse := httptest.NewRecorder()
	server.ServeHTTP(conflictResponse, conflict)
	require.Equal(t, http.StatusOK, conflictResponse.Code, conflictResponse.Body.String())
	var observation struct {
		Availability string `bson:"availability"`
		Stock        struct {
			Signals []string `bson:"signals"`
		} `bson:"stock_evidence"`
	}
	require.NoError(t, admin.Collection("price_observations").FindOne(t.Context(), bson.M{"_id": conflictID}).Decode(&observation))
	require.Equal(t, "unknown", observation.Availability)
	require.Equal(t, []string{"available", "unavailable"}, observation.Stock.Signals)
	publicResponse = httptest.NewRecorder()
	server.ServeHTTP(publicResponse, httptest.NewRequest(http.MethodGet, publicPath, nil))
	require.Equal(t, http.StatusOK, publicResponse.Code)
	require.NoError(t, json.Unmarshal(publicResponse.Body.Bytes(), &comparison))
	require.Equal(t, "unknown", comparison.Offers[0].Availability)
	require.Empty(t, comparison.BestOfferIDs)
}
