package requests

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
)

func legacyCursor(t *testing.T, raw string) string {
	t.Helper()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func TestCursorRoundTripBindsFiltersSortAndTime(t *testing.T) {
	scope := CursorScope{
		Route: "catalog_products", Product: "0123456789abcdef01234567",
		Filters: "availability=available&store=robocore", Sort: "best_price",
		AsOf: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC),
	}
	encoded := EncodeCursor(scope, CursorPosition{Title: "filamento pla", ID: "0123456789abcdef00000000"})
	position, err := DecodeCursor(*encoded, scope)
	require.NoError(t, err)
	require.Equal(t, "filamento pla", position.Title)
	require.Equal(t, "0123456789abcdef00000000", position.ID)
}

func TestDecodeCursorRejectsMismatchedScope(t *testing.T) {
	base := CursorScope{Route: "catalog_products", Filters: "store=robocore", Sort: "title", AsOf: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
	encoded := EncodeCursor(base, CursorPosition{Title: "filamento pla", ID: "0123456789abcdef00000000"})
	for _, tc := range []struct {
		name     string
		expected CursorScope
	}{
		{name: "other route", expected: CursorScope{Route: "operator_products", Filters: "store=robocore", Sort: "title", AsOf: base.AsOf}},
		{name: "other filters", expected: CursorScope{Route: "catalog_products", Filters: "store=other", Sort: "title", AsOf: base.AsOf}},
		{name: "other sort", expected: CursorScope{Route: "catalog_products", Filters: "store=robocore", Sort: "best_price", AsOf: base.AsOf}},
		{name: "other time", expected: CursorScope{Route: "catalog_products", Filters: "store=robocore", Sort: "title", AsOf: base.AsOf.Add(time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeCursor(*encoded, tc.expected)
			require.ErrorIs(t, err, catalog.ErrInvalidInput)
		})
	}
}

func TestDecodeCursorKeepsLegacyCursorValidForDefaultQuery(t *testing.T) {
	product := "0123456789abcdef01234567"
	value := legacyCursor(t, `{"r":"products","t":"filamento pla","i":"`+product+`","d":"0001-01-01T00:00:00Z"}`)
	position, err := DecodeCursor(value, CursorScope{Route: "products"})
	require.NoError(t, err)
	require.Equal(t, "filamento pla", position.Title)
	require.Equal(t, product, position.ID)

	// A legacy cursor cannot serve a filtered, sorted, or time-pinned query.
	_, err = DecodeCursor(value, CursorScope{Route: "products", Sort: "best_price"})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = DecodeCursor(value, CursorScope{Route: "products", Filters: "brand=test"})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
	_, err = DecodeCursor(value, CursorScope{Route: "products", AsOf: time.Now().UTC()})
	require.ErrorIs(t, err, catalog.ErrInvalidInput)
}

func TestDecodeCursorRejectsMalformedTokens(t *testing.T) {
	for _, tc := range []struct {
		name     string
		value    string
		expected CursorScope
	}{
		{name: "not base64", value: "not-valid", expected: CursorScope{Route: "products"}},
		{name: "not JSON", value: legacyCursor(t, "plain text"), expected: CursorScope{Route: "products"}},
		{name: "wrong route", value: legacyCursor(t, `{"r":"history","i":"00000000-0000-4000-8000-000000000001","d":"2026-01-01T00:00:00Z"}`), expected: CursorScope{Route: "products"}},
		{name: "wrong product", value: legacyCursor(t, `{"r":"history","p":"0123456789abcdef01234567","i":"00000000-0000-4000-8000-000000000001","d":"2026-01-01T00:00:00Z"}`), expected: CursorScope{Route: "history", Product: "1123456789abcdef01234567"}},
		{name: "products ID is not an object ID", value: legacyCursor(t, `{"r":"products","t":"x","i":"nope","d":"0001-01-01T00:00:00Z"}`), expected: CursorScope{Route: "products"}},
		{name: "products title is empty", value: legacyCursor(t, `{"r":"products","i":"0123456789abcdef01234567","d":"0001-01-01T00:00:00Z"}`), expected: CursorScope{Route: "products"}},
		{name: "history ID is not an observation ID", value: legacyCursor(t, `{"r":"history","i":"nope","d":"2026-01-01T00:00:00Z"}`), expected: CursorScope{Route: "history"}},
		{name: "history time is zero", value: legacyCursor(t, `{"r":"history","i":"00000000-0000-4000-8000-000000000001","d":"0001-01-01T00:00:00Z"}`), expected: CursorScope{Route: "history"}},
		{name: "source ID is blank", value: legacyCursor(t, `{"r":"operator_sources","i":"   ","d":"0001-01-01T00:00:00Z"}`), expected: CursorScope{Route: "operator_sources"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeCursor(tc.value, tc.expected)
			require.ErrorIs(t, err, catalog.ErrInvalidInput)
		})
	}
}

func TestDecodeCursorAcceptsRouteSpecificIDs(t *testing.T) {
	longTitle := "x" + string(make([]byte, 1000))
	for _, tc := range []struct {
		scope    CursorScope
		position CursorPosition
	}{
		{scope: CursorScope{Route: "operator_offers"}, position: CursorPosition{ID: "0123456789abcdef01234567"}},
		{scope: CursorScope{Route: "operator_sources"}, position: CursorPosition{ID: "test-source"}},
		{scope: CursorScope{Route: "reviews"}, position: CursorPosition{ID: "00000000-0000-4000-8000-000000000001", Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{scope: CursorScope{Route: "products"}, position: CursorPosition{ID: "0123456789abcdef01234567", Title: longTitle}},
	} {
		_, err := DecodeCursor(*EncodeCursor(tc.scope, tc.position), tc.scope)
		require.NoError(t, err)
	}
}

func TestCanonicalFiltersIsStableAndDropsEmptyValues(t *testing.T) {
	require.Equal(t, "availability=available&store=robocore", CanonicalFilters(map[string]string{
		"store": "robocore", "availability": " available ", "brand": "   ",
	}))
	require.Empty(t, CanonicalFilters(nil))
	require.Empty(t, CanonicalFilters(map[string]string{"q": "  "}))
}

func TestNormalizeSortTrimsAndFoldsCase(t *testing.T) {
	require.Equal(t, "best_price", NormalizeSort("  Best_Price "))
	require.Empty(t, NormalizeSort("   "))
}
