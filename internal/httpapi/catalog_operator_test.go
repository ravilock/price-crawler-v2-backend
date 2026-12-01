package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type operatorProductStub struct{ err error }

func (s operatorProductStub) ApproveLink(context.Context, string, bson.ObjectID, catalog.LinkInput) error {
	return s.err
}

func (s operatorProductStub) CreateProduct(context.Context, string, catalog.ProductInput) (catalog.OperatorProduct, bool, error) {
	return catalog.OperatorProduct{}, true, s.err
}
func (s operatorProductStub) ListOperatorProducts(context.Context, string, int) (catalog.OperatorProductPage, error) {
	return catalog.OperatorProductPage{Items: []catalog.OperatorProduct{}}, s.err
}

func TestOperatorProductsAuthorization(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := New(nil, logger)
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		if token == "expired" {
			return identity.Claims{}, errors.New("expired credential")
		}
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) { return profile.Profile{}, nil })
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	for _, tc := range []struct {
		token  string
		status int
	}{{"manager", 200}, {"admin", 200}, {"entrepreneur", 403}, {"expired", 401}, {"", 401}} {
		t.Run(tc.token, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/products", nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			if tc.status == 401 {
				require.Equal(t, "Bearer", rec.Header().Get("WWW-Authenticate"))
			}
		})
	}
	request := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(`{"title":42}`))
	request.Header.Set("Authorization", "Bearer manager")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, 400, recorder.Code)
	request = httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(`{"brand":null}`))
	request.Header.Set("Authorization", "Bearer manager")
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, 400, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"brand"`)
}

func TestLinkErrorDoesNotExposeStorageDetails(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{catalog.ErrIdentityMismatch, 400, "identity_mismatch"},
		{catalog.ErrLinkConflict, 409, "link_conflict"},
		{errors.New("private storage details"), 503, "temporarily_unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			server := New(nil, logger)
			RegisterOperatorProducts(server, operatorProductStub{err: tc.err}, verify, profiles, logger)
			request := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/offers/0123456789abcdef01234567/link", strings.NewReader(`{}`))
			request.Header.Set("Authorization", "Bearer manager")
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, request)
			require.Equal(t, tc.status, recorder.Code)
			require.Contains(t, recorder.Body.String(), tc.code)
			require.NotContains(t, recorder.Body.String(), "private storage details")
		})
	}
}
