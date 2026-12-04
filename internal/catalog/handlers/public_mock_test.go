package handlers_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestPublicListPassesPagingToService(t *testing.T) {
	service := handlers.NewMockPublicCatalog(t)
	service.EXPECT().ListProducts(mock.Anything, catalog.CatalogQuery{Limit: 2}).Return(catalog.ProductPage{Items: []catalog.CatalogProduct{}}, nil).Once()
	server := httpapi.New(func(context.Context) error { return nil }, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpapi.RegisterPublicCatalog(server, service)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/catalog/products?limit=2", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.JSONEq(t, `{"items":[],"nextCursor":null}`, recorder.Body.String())
}
