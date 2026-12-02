//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	catalogrepositories "github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	catalogservices "github.com/ravilock/price-crawler-v2-backend/internal/catalog/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func discoverySource(id string, storeURL string, paths []string, mode string, entries []string, limit int32, approval string) bson.M {
	return bson.M{
		"_id": id, "scope": "test", "host": "127.0.0.1", "store_name": "Controlled",
		"category": "controlled-products", "allowed_paths": paths, "allowed_query_parameters": bson.A{},
		"sample_urls": bson.A{storeURL + "/categories/printing"}, "data_use": "test",
		"retention_days": int32(30), "block_policy": "stop", "active": true,
		"minimum_interval_seconds": int32(10), "active_offer_limit": limit,
		"redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": approval,
		"discovery_mode": mode, "entry_urls": entries,
	}
}

func cleanupDiscovery(t *testing.T, db *mongo.Database, sourceIDs ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx := context.Background()
		for _, source := range sourceIDs {
			_, _ = db.Collection("catalog_offers").DeleteMany(ctx, bson.M{"source_id": source})
			_, _ = db.Collection("catalog_jobs").DeleteMany(ctx, bson.M{"target": source})
			_, _ = db.Collection("catalog_request_keys").DeleteMany(ctx, bson.M{"target": source})
			_, _ = db.Collection("source_offer_capacity").DeleteOne(ctx, bson.M{"_id": source})
			_, _ = db.Collection("source_request_state").DeleteOne(ctx, bson.M{"_id": source})
			_, _ = db.Collection("domain_request_state").DeleteMany(ctx, bson.M{"_id": "127.0.0.1"})
			_, _ = db.Collection("catalog_sources").DeleteOne(ctx, bson.M{"_id": source})
		}
	})
}

func discoveryOfferURLs(t *testing.T, db *mongo.Database, source string) []string {
	t.Helper()
	cursor, err := db.Collection("catalog_offers").Find(t.Context(), bson.M{"source_id": source})
	require.NoError(t, err)
	defer func() { _ = cursor.Close(t.Context()) }()
	var records []struct {
		URL string `bson:"normalized_url"`
	}
	require.NoError(t, cursor.All(t.Context(), &records))
	urls := make([]string, 0, len(records))
	for _, record := range records {
		urls = append(urls, record.URL)
	}
	return urls
}

func TestDiscoveryCategoryMode(t *testing.T) {
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	sourceID := "discovery-category"
	cleanupDiscovery(t, db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), discoverySource(sourceID, storeURL,
		[]string{"/categories/printing", "/offer", "/store", "/categories/other"},
		models.DiscoveryModeCategory, []string{storeURL + "/categories/printing"}, 100, "approval-category"))
	require.NoError(t, err)
	service := catalogservices.NewDiscoveryService(catalogrepositories.NewPublicStore(db), catalogrepositories.NewJobs(db),
		catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db),
		catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(db)))
	var logs bytes.Buffer
	service.SetLogOutput(&logs)
	jobID := "51000000-0000-4000-8000-000000000001"
	job, created, err := service.RequestDiscovery(t.Context(), sourceID, jobID)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "pending", job.Status)
	job, err = service.Run(t.Context(), jobID)
	require.NoError(t, err)
	require.Equal(t, "completed", job.Status)
	require.NotNil(t, job.Counts)
	require.EqualValues(t, 2, job.Counts.New)
	require.EqualValues(t, 3, job.Counts.Denied)
	require.ElementsMatch(t, []string{
		storeURL + "/categories/printing/robot-1", storeURL + "/categories/printing/robot-2",
	}, discoveryOfferURLs(t, db, sourceID))

	// The log contains only safe fields and no full URLs.
	require.Contains(t, logs.String(), `"operation":"discovery.category"`)
	require.Contains(t, logs.String(), `"outcome":"success"`)
	require.NotContains(t, logs.String(), storeURL+"/categories")
	require.NotContains(t, logs.String(), "approval-category")
}

func TestDiscoveryStoreWideMode(t *testing.T) {
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	sourceID := "discovery-storewide"
	cleanupDiscovery(t, db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), discoverySource(sourceID, storeURL,
		[]string{"/categories/printing", "/categories/other", "/offer", "/store"},
		models.DiscoveryModeStoreWide, []string{storeURL + "/store"}, 100, "approval-storewide"))
	require.NoError(t, err)
	service := catalogservices.NewDiscoveryService(catalogrepositories.NewPublicStore(db), catalogrepositories.NewJobs(db),
		catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db),
		catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(db)))
	var logs bytes.Buffer
	service.SetLogOutput(&logs)
	jobID := "51000000-0000-4000-8000-000000000002"
	_, _, err = service.RequestDiscovery(t.Context(), sourceID, jobID)
	require.NoError(t, err)
	job, err := service.Run(t.Context(), jobID)
	require.NoError(t, err)
	require.Equal(t, "completed", job.Status)
	require.NotNil(t, job.Counts)
	require.EqualValues(t, 7, job.Counts.New)
	require.EqualValues(t, 1, job.Counts.Denied)
	require.ElementsMatch(t, []string{
		storeURL + "/offer/1", storeURL + "/offer/2", storeURL + "/store/offer/3",
		storeURL + "/categories/printing/robot-1", storeURL + "/categories/printing/robot-2",
		storeURL + "/categories/other/robot-3", storeURL + "/store/robot-4",
	}, discoveryOfferURLs(t, db, sourceID))

	require.Contains(t, logs.String(), `"operation":"discovery.store_wide"`)
	require.Contains(t, logs.String(), `"outcome":"success"`)
	require.NotContains(t, logs.String(), storeURL+"/store")
	require.NotContains(t, logs.String(), "approval-storewide")
}

func TestDiscoveryPolicyChangeStopsBeforeRequest(t *testing.T) {
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	sourceID := "discovery-policy-change"
	cleanupDiscovery(t, db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), discoverySource(sourceID, storeURL,
		[]string{"/categories/printing"}, models.DiscoveryModeCategory, []string{storeURL + "/categories/printing"}, 100, "approval-old"))
	require.NoError(t, err)
	capacity := catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(db))
	require.NoError(t, capacity.Recover(t.Context()))
	service := catalogservices.NewDiscoveryService(catalogrepositories.NewPublicStore(db), catalogrepositories.NewJobs(db), catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db), capacity)
	jobID := "51000000-0000-4000-8000-000000000003"
	_, _, err = service.RequestDiscovery(t.Context(), sourceID, jobID)
	require.NoError(t, err)
	_, err = db.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{
		"$set":   bson.M{"approval_id": "approval-new"},
		"$unset": bson.M{"discovery_mode": "", "entry_urls": ""},
	})
	require.NoError(t, err)
	job, err := service.Run(t.Context(), jobID)
	require.NoError(t, err)
	require.Equal(t, "failed", job.Status)
	require.Equal(t, "approval_changed", job.Reason)
	require.Empty(t, discoveryOfferURLs(t, db, sourceID))
}

func TestDiscoveryCapacityLimits(t *testing.T) {
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	sourceID := "discovery-capacity"
	cleanupDiscovery(t, db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), discoverySource(sourceID, storeURL,
		[]string{"/categories/printing"}, models.DiscoveryModeCategory, []string{storeURL + "/categories/printing"}, 100, "approval-capacity"))
	require.NoError(t, err)
	now := time.Now().UTC()
	var offers []any
	for index := 0; index < 90; index++ {
		offers = append(offers, bson.M{
			"_id": bson.NewObjectID(), "source_id": sourceID,
			"normalized_url": fmt.Sprintf("%s/categories/printing/existing-%d", storeURL, index),
			"active":         true, "next_due_at": now, "created_at": now, "updated_at": now,
		})
	}
	_, err = db.Collection("catalog_offers").InsertMany(t.Context(), offers)
	require.NoError(t, err)
	capacityRepo := catalogrepositories.NewOfferCapacity(db)
	require.NoError(t, capacityRepo.Reconcile(t.Context(), sourceID, now))
	_, err = db.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$set": bson.M{"active_offer_limit": int32(80)}})
	require.NoError(t, err)
	capacity := catalogservices.NewOfferCapacity(capacityRepo)
	service := catalogservices.NewDiscoveryService(catalogrepositories.NewPublicStore(db), catalogrepositories.NewJobs(db), catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db), capacity)
	jobID := "51000000-0000-4000-8000-000000000004"
	_, _, err = service.RequestDiscovery(t.Context(), sourceID, jobID)
	require.NoError(t, err)
	job, err := service.Run(t.Context(), jobID)
	require.NoError(t, err)
	require.Equal(t, "completed", job.Status)
	require.Zero(t, job.Counts.New)
	// Three links fall outside the entry prefix and two accepted links are
	// denied by the lowered limit.
	require.EqualValues(t, 5, job.Counts.Denied)
	active, err := db.Collection("catalog_offers").CountDocuments(t.Context(), bson.M{"source_id": sourceID, "active": true})
	require.NoError(t, err)
	require.EqualValues(t, 90, active)
	scheduled, err := db.Collection("catalog_offers").CountDocuments(t.Context(), bson.M{"source_id": sourceID, "active": true, "next_due_at": bson.M{"$exists": true}})
	require.NoError(t, err)
	require.EqualValues(t, 90, scheduled)

	operator := catalogservices.NewOperator(catalogrepositories.NewPublicStore(db), capacity)
	newURL := storeURL + "/categories/printing/new-offer"
	_, err = operator.RegisterOffer(t.Context(), sourceID, newURL)
	require.ErrorIs(t, err, catalog.ErrOfferLimit)

	inactiveID := bson.NewObjectID()
	_, err = db.Collection("catalog_offers").InsertOne(t.Context(), bson.M{
		"_id": inactiveID, "source_id": sourceID, "normalized_url": storeURL + "/categories/printing/inactive",
		"active": false, "created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
	require.NoError(t, capacityRepo.Reconcile(t.Context(), sourceID, now))
	require.ErrorIs(t, operator.ReactivateOffer(t.Context(), inactiveID.Hex(), "restore collection"), catalog.ErrOfferLimit)

	// Free enough places to reach 79 active offers. One place is then
	// available to registration at the lowered limit of 80.
	var activeOffers []struct {
		ID bson.ObjectID `bson:"_id"`
	}
	cursor, err := db.Collection("catalog_offers").Find(t.Context(), bson.M{"source_id": sourceID, "active": true})
	require.NoError(t, err)
	require.NoError(t, cursor.All(t.Context(), &activeOffers))
	require.GreaterOrEqual(t, len(activeOffers), 11)
	freed := make([]bson.ObjectID, 0, 11)
	for _, record := range activeOffers[:11] {
		freed = append(freed, record.ID)
	}
	_, err = db.Collection("catalog_offers").UpdateMany(t.Context(), bson.M{"_id": bson.M{"$in": freed}}, bson.M{"$set": bson.M{"active": false}})
	require.NoError(t, err)
	require.NoError(t, capacityRepo.Reconcile(t.Context(), sourceID, now))
	offer, err := operator.RegisterOffer(t.Context(), sourceID, newURL)
	require.NoError(t, err)
	require.NotEmpty(t, offer.ID)

	// A separate place opens reactivation.
	_, err = db.Collection("catalog_offers").UpdateOne(t.Context(), bson.M{"source_id": sourceID, "active": true}, bson.M{"$set": bson.M{"active": false}})
	require.NoError(t, err)
	require.NoError(t, capacityRepo.Reconcile(t.Context(), sourceID, now))
	require.NoError(t, operator.ReactivateOffer(t.Context(), inactiveID.Hex(), "restore collection"))
}

func TestDiscoveryHTTPContractAndRoles(t *testing.T) {
	db := catalogAdmin(t)
	storeURL := requiredSetting(t, "CATALOG_STORE_URL")
	sourceID := "discovery-http"
	cleanupDiscovery(t, db, sourceID)
	_, err := db.Collection("catalog_sources").InsertOne(t.Context(), discoverySource(sourceID, storeURL,
		[]string{"/categories/printing"}, models.DiscoveryModeCategory, []string{storeURL + "/categories/printing"}, 100, "approval-http"))
	require.NoError(t, err)
	capacity := catalogservices.NewOfferCapacity(catalogrepositories.NewOfferCapacity(db))
	require.NoError(t, capacity.Recover(t.Context()))
	service := catalogservices.NewDiscoveryService(catalogrepositories.NewPublicStore(db), catalogrepositories.NewJobs(db), catalogrepositories.NewSource(db), catalogrepositories.NewDomainAdmission(db), capacity)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		roles := []string{"end_user"}
		if token == "manager" {
			roles = []string{"manager"}
		}
		return identity.Claims{Subject: token, Name: token, Email: token + "@example.com", Roles: roles}, nil
	}
	server := httpapi.New(nil, logger)
	profiles := collectionProfile{ID: bson.NewObjectID()}
	httpapi.RegisterOperatorDiscovery(server, service, verify, profiles, logger)
	httpapi.RegisterOperatorProducts(server, catalogservices.NewOperator(catalogrepositories.NewPublicStore(db), capacity), verify, profiles, logger)
	path := "/api/v1/operations/catalog/sources/" + sourceID + "/discoveries"
	key := "52000000-0000-4000-8000-000000000001"

	unauthenticated := httptest.NewRequest(http.MethodPost, path, nil)
	unauthenticated.Header.Set("Idempotency-Key", key)
	unauthenticatedResponse := httptest.NewRecorder()
	server.ServeHTTP(unauthenticatedResponse, unauthenticated)
	require.Equal(t, http.StatusUnauthorized, unauthenticatedResponse.Code)

	denied := httptest.NewRequest(http.MethodPost, path, nil)
	denied.Header.Set("Authorization", "Bearer end-user")
	denied.Header.Set("Idempotency-Key", key)
	deniedResponse := httptest.NewRecorder()
	server.ServeHTTP(deniedResponse, denied)
	require.Equal(t, http.StatusForbidden, deniedResponse.Code)

	invalid := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
	invalid.Header.Set("Authorization", "Bearer manager")
	invalid.Header.Set("Idempotency-Key", key)
	invalidResponse := httptest.NewRecorder()
	server.ServeHTTP(invalidResponse, invalid)
	require.Equal(t, http.StatusBadRequest, invalidResponse.Code)

	request := httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer manager")
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	var pending catalog.DiscoveryJob
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &pending))
	require.Equal(t, "pending", pending.Status)

	completed, err := service.Run(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, "completed", completed.Status)
	replay := httptest.NewRequest(http.MethodPost, path, nil)
	replay.Header.Set("Authorization", "Bearer manager")
	replay.Header.Set("Idempotency-Key", key)
	replayResponse := httptest.NewRecorder()
	server.ServeHTTP(replayResponse, replay)
	require.Equal(t, http.StatusOK, replayResponse.Code, replayResponse.Body.String())
	var saved catalog.DiscoveryJob
	require.NoError(t, json.Unmarshal(replayResponse.Body.Bytes(), &saved))
	require.Equal(t, "completed", saved.Status)
	require.NotNil(t, saved.Counts)

	sourcesResponse := httptest.NewRecorder()
	sourcesRequest := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/sources?limit=100", nil)
	sourcesRequest.Header.Set("Authorization", "Bearer manager")
	server.ServeHTTP(sourcesResponse, sourcesRequest)
	require.Equal(t, http.StatusOK, sourcesResponse.Code)
	var page catalog.SourcePage
	require.NoError(t, json.Unmarshal(sourcesResponse.Body.Bytes(), &page))
	found := false
	for _, source := range page.Items {
		if source.ID == sourceID {
			found = true
			require.NotNil(t, source.DiscoveryMode)
			require.Equal(t, string(models.DiscoveryModeCategory), *source.DiscoveryMode)
			require.EqualValues(t, 100, source.ActiveOfferLimit)
			require.Equal(t, "active", source.State)
		}
	}
	require.True(t, found)

}
