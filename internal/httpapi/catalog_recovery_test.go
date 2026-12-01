package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type recoveryCollectionsStub struct {
	status       catalog.CollectionResult
	statusErr    error
	result       catalog.CollectionResult
	collectErr   error
	collectCalls []string
	statusCalls  []string
}

func (s *recoveryCollectionsStub) Collect(_ context.Context, offerID, requestID string, _ bson.ObjectID) (catalog.CollectionResult, error) {
	s.collectCalls = append(s.collectCalls, offerID+"/"+requestID)
	return s.result, s.collectErr
}

func (s *recoveryCollectionsStub) CollectionStatus(_ context.Context, offerID, requestID string) (catalog.CollectionResult, error) {
	s.statusCalls = append(s.statusCalls, offerID+"/"+requestID)
	return s.status, s.statusErr
}

func recoveryTestServer(t *testing.T, stub *recoveryCollectionsStub) *echo.Echo {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorCollections(server, stub, verify, profiles, logger)
	return server
}

func recoveryRequest(t *testing.T, server *echo.Echo, method, path, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer manager")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	return rec
}

func TestCollectionStatusRoute(t *testing.T) {
	offer := "0123456789abcdef01234567"
	key := "10000000-0000-4000-8000-000000000001"
	collected := time.Date(2026, 12, 1, 16, 17, 20, 0, time.UTC)
	path := "/api/v1/operations/catalog/offers/" + offer + "/collections/" + key
	for _, tc := range []struct {
		name, status, reason, code string
		err                        error
		httpStatus                 int
		collectedAt                *time.Time
	}{
		{name: "active", status: "processing", httpStatus: 200},
		{name: "pending", status: "interrupted", reason: "publication_pending", collectedAt: &collected, httpStatus: 200},
		{name: "interrupted", status: "interrupted", reason: "collection_interrupted", httpStatus: 200},
		{name: "held", status: "held", httpStatus: 200},
		{name: "published", status: "published", collectedAt: &collected, httpStatus: 200},
		{name: "saved outcome with old processing record", status: "published", collectedAt: &collected, httpStatus: 200},
		{name: "failed", status: "failed", reason: "identity_mismatch", httpStatus: 200},
		{name: "absent", code: "collection_not_found", err: &catalog.CollectionError{Code: "collection_not_found"}, httpStatus: 404},
		{name: "uncertain", code: "temporarily_unavailable", err: &catalog.CollectionError{Code: "temporarily_unavailable"}, httpStatus: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &recoveryCollectionsStub{
				status:    catalog.CollectionResult{RequestID: key, OfferID: offer, Status: tc.status, Reason: tc.reason, CollectedAt: tc.collectedAt},
				statusErr: tc.err,
			}
			rec := recoveryRequest(t, recoveryTestServer(t, stub), http.MethodGet, path, "")
			require.Equal(t, tc.httpStatus, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			require.Len(t, stub.statusCalls, 1)
			require.Empty(t, stub.collectCalls, "a status read must not start a collection")
			if tc.status != "" {
				require.Contains(t, rec.Body.String(), `"status":"`+tc.status+`"`)
			}
			if tc.reason != "" {
				require.Contains(t, rec.Body.String(), tc.reason)
			}
			if tc.code != "" {
				require.Contains(t, rec.Body.String(), tc.code)
			}
			if tc.collectedAt != nil {
				var result catalog.CollectionResult
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
				require.NotNil(t, result.CollectedAt)
				require.Equal(t, *tc.collectedAt, *result.CollectedAt)
			}
		})
	}
}

func TestCollectionSavedOutcomeReplay(t *testing.T) {
	offer := "0123456789abcdef01234567"
	key := "10000000-0000-4000-8000-000000000001"
	collected := time.Date(2026, 12, 1, 16, 17, 20, 0, time.UTC)
	stub := &recoveryCollectionsStub{result: catalog.CollectionResult{RequestID: key, OfferID: offer, Status: "published", CollectedAt: &collected}}
	server := recoveryTestServer(t, stub)
	path := "/api/v1/operations/catalog/offers/" + offer + "/collections"
	first := recoveryRequest(t, server, http.MethodPost, path, key)
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	second := recoveryRequest(t, server, http.MethodPost, path, key)
	require.Equal(t, http.StatusOK, second.Code, second.Body.String())
	require.JSONEq(t, first.Body.String(), second.Body.String())
	require.Len(t, stub.collectCalls, 2)
	var result catalog.CollectionResult
	require.NoError(t, json.Unmarshal(second.Body.Bytes(), &result))
	require.Equal(t, key, result.RequestID)
	require.Equal(t, offer, result.OfferID)
	require.Equal(t, "published", result.Status)
	require.Equal(t, collected, *result.CollectedAt)
}

func TestCollectionKeyConflictAndUncertainResult(t *testing.T) {
	offer := "0123456789abcdef01234567"
	other := "0123456789abcdef01234568"
	key := "10000000-0000-4000-8000-000000000001"
	path := "/api/v1/operations/catalog/offers/" + offer + "/collections"
	for _, tc := range []struct {
		name       string
		err        error
		httpStatus int
		code       string
	}{
		{name: "key belongs to another offer", err: &catalog.CollectionError{Code: "request_key_conflict"}, httpStatus: 409, code: "request_key_conflict"},
		{name: "uncertain result", err: &catalog.CollectionError{Code: "temporarily_unavailable"}, httpStatus: 503, code: "temporarily_unavailable"},
		{name: "unclassified failure", err: context.DeadlineExceeded, httpStatus: 503, code: "temporarily_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &recoveryCollectionsStub{result: catalog.CollectionResult{RequestID: key, OfferID: other, Status: "processing"}, collectErr: tc.err}
			rec := recoveryRequest(t, recoveryTestServer(t, stub), http.MethodPost, path, key)
			require.Equal(t, tc.httpStatus, rec.Code)
			require.Contains(t, rec.Body.String(), tc.code)
			require.NotContains(t, rec.Body.String(), "deadline")
		})
	}
}

func TestCollectionStatusDuringSourcePauseAndCooldown(t *testing.T) {
	offer := "0123456789abcdef01234567"
	key := "10000000-0000-4000-8000-000000000001"
	collected := time.Date(2026, 12, 1, 16, 17, 20, 0, time.UTC)
	retryAt := collected.Add(30 * time.Second)
	stub := &recoveryCollectionsStub{
		status:     catalog.CollectionResult{RequestID: key, OfferID: offer, Status: "published", CollectedAt: &collected},
		collectErr: &catalog.CollectionError{Code: "source_paused"},
		result:     catalog.CollectionResult{RequestID: key, OfferID: offer, Status: "processing"},
	}
	server := recoveryTestServer(t, stub)
	statusPath := "/api/v1/operations/catalog/offers/" + offer + "/collections/" + key
	collectPath := "/api/v1/operations/catalog/offers/" + offer + "/collections"
	status := recoveryRequest(t, server, http.MethodGet, statusPath, "")
	require.Equal(t, http.StatusOK, status.Code, status.Body.String())
	require.Contains(t, status.Body.String(), `"status":"published"`)
	require.Empty(t, stub.collectCalls, "a status read during a pause must not start a collection")

	for _, tc := range []struct {
		name       string
		code       string
		httpStatus int
	}{
		{name: "pause denial", code: "source_paused", httpStatus: 409},
		{name: "cooldown denial", code: "source_cooldown", httpStatus: 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub.collectErr = &catalog.CollectionError{Code: tc.code, RetryAt: &retryAt}
			rec := recoveryRequest(t, server, http.MethodPost, collectPath, key)
			require.Equal(t, tc.httpStatus, rec.Code)
			require.Contains(t, rec.Body.String(), tc.code)
			require.Contains(t, rec.Body.String(), retryAt.Format(time.RFC3339))
			require.Len(t, stub.collectCalls, 1)
			stub.collectCalls = nil
			stub.statusErr = &catalog.CollectionError{Code: "collection_not_found"}
			after := recoveryRequest(t, server, http.MethodGet, statusPath, "")
			require.Equal(t, http.StatusNotFound, after.Code)
			require.Contains(t, after.Body.String(), "collection_not_found")
			require.Empty(t, stub.collectCalls, "a denied request must leave its key unused")
			stub.statusErr = nil
		})
	}
}
