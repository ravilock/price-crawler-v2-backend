package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
)

type publicCatalogStub struct{ err error }

func (s publicCatalogStub) ListProducts(context.Context, catalog.CatalogQuery) (catalog.ProductPage, error) {
	return catalog.ProductPage{Items: []catalog.CatalogProduct{}}, s.err
}
func (s publicCatalogStub) ListStores(context.Context, catalog.StoreQuery) (catalog.StorePage, error) {
	return catalog.StorePage{Items: []catalog.StoreSummary{}}, s.err
}
func (s publicCatalogStub) Compare(context.Context, string, time.Time) (catalog.Comparison, error) {
	return catalog.Comparison{Offers: []catalog.OfferSummary{}, BestOfferIDs: []string{}}, s.err
}
func (s publicCatalogStub) History(context.Context, string, catalog.HistoryQuery) (catalog.HistoryPage, error) {
	return catalog.HistoryPage{Items: []catalog.HistoryEntry{}}, s.err
}

func TestPublicCatalogRoutes(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		err        error
		status     int
		contains   string
	}{
		{"list", "/api/v1/catalog/products", nil, 200, `"items":[]`},
		{"list search and filters", "/api/v1/catalog/products?q=filamento&brand=Marca&store=robocore&availability=available&sort=best_price", nil, 200, `"items":[]`},
		{"list bad sort", "/api/v1/catalog/products?sort=bogus", nil, 400, `"code":"invalid_input"`},
		{"list bad availability", "/api/v1/catalog/products?availability=bogus", nil, 400, `"code":"invalid_input"`},
		{"list blank q", "/api/v1/catalog/products?q=", nil, 400, `"code":"invalid_input"`},
		{"stores", "/api/v1/catalog/stores", nil, 200, `"items":[]`},
		{"stores invalid limit", "/api/v1/catalog/stores?limit=0", nil, 400, `"code":"invalid_input"`},
		{"comparison", "/api/v1/catalog/products/0123456789abcdef01234567", nil, 200, `"bestOfferIds":[]`},
		{"history", "/api/v1/catalog/products/0123456789abcdef01234567/history?limit=2", nil, 200, `"items":[]`},
		{"history filters", "/api/v1/catalog/products/0123456789abcdef01234567/history?offerId=0123456789abcdef00000000&store=robocore&availability=available&from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z", nil, 200, `"items":[]`},
		{"history bad offer", "/api/v1/catalog/products/0123456789abcdef01234567/history?offerId=nope", nil, 400, `"code":"invalid_input"`},
		{"history bad from", "/api/v1/catalog/products/0123456789abcdef01234567/history?from=nope", nil, 400, `"code":"invalid_input"`},
		{"history from after to", "/api/v1/catalog/products/0123456789abcdef01234567/history?from=2026-12-02T00:00:00Z&to=2026-12-01T00:00:00Z", nil, 400, `"code":"invalid_input"`},
		{"invalid limit", "/api/v1/catalog/products?limit=101", nil, 400, `"code":"invalid_input"`},
		{"empty limit", "/api/v1/catalog/products?limit=", nil, 400, `"code":"invalid_input"`},
		{"empty cursor", "/api/v1/catalog/products?cursor=", nil, 400, `"code":"invalid_input"`},
		{"invalid ID", "/api/v1/catalog/products/no", nil, 400, `"code":"invalid_input"`},
		{"unknown", "/api/v1/catalog/products/0123456789abcdef01234567", catalog.ErrNotFound, 404, `"code":"product_not_found"`},
		{"wrapped unknown", "/api/v1/catalog/products/0123456789abcdef01234567", fmt.Errorf("private: %w", catalog.ErrNotFound), 404, `"code":"product_not_found"`},
		{"history unknown", "/api/v1/catalog/products/0123456789abcdef01234567/history", catalog.ErrNotFound, 404, `"code":"product_not_found"`},
		{"bad cursor", "/api/v1/catalog/products?cursor=bad", catalog.ErrInvalidInput, 400, `"code":"invalid_input"`},
		{"storage error", "/api/v1/catalog/products", errors.New("private storage details"), 503, `"code":"temporarily_unavailable"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := New(func(context.Context) error { return nil }, slog.New(slog.NewTextHandler(io.Discard, nil)))
			RegisterPublicCatalog(server, publicCatalogStub{err: tc.err})
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tc.path, nil))
			require.Equal(t, tc.status, recorder.Code)
			require.Contains(t, recorder.Body.String(), tc.contains)
			require.NotContains(t, recorder.Body.String(), "private storage details")
			require.NotContains(t, recorder.Body.String(), "private:")
			require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
		})
	}
}
