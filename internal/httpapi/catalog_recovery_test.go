package httpapi

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCollectionStatusRoute(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	path := "/api/v1/operations/catalog/offers/0123456789abcdef01234567/collections/10000000-0000-4000-8000-000000000001"
	for _, tc := range []struct {
		name, status, reason, code string
		err                        error
		httpStatus                 int
	}{
		{"active", "processing", "", "", nil, 200},
		{"pending", "interrupted", "publication_pending", "", nil, 200},
		{"interrupted", "interrupted", "collection_interrupted", "", nil, 200},
		{"held", "held", "", "", nil, 200},
		{"published", "published", "", "", nil, 200},
		{"failed", "failed", "identity_mismatch", "", nil, 200},
		{"absent", "", "", "collection_not_found", &catalog.CollectionError{Code: "collection_not_found"}, 404},
		{"uncertain", "", "", "temporarily_unavailable", &catalog.CollectionError{Code: "temporarily_unavailable"}, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := New(nil, logger)
			RegisterOperatorCollections(server, collectionStub{result: catalog.CollectionResult{Status: tc.status, Reason: tc.reason}, err: tc.err}, verify, profiles, logger)
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer manager")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.httpStatus, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			if tc.status != "" {
				require.Contains(t, rec.Body.String(), `"status":"`+tc.status+`"`)
			}
			if tc.reason != "" {
				require.Contains(t, rec.Body.String(), tc.reason)
			}
			if tc.code != "" {
				require.Contains(t, rec.Body.String(), tc.code)
			}
		})
	}
}
