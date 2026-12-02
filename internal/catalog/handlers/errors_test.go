package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
	"github.com/stretchr/testify/require"
)

func TestCatalogErrorResponse(t *testing.T) {
	recorder := httptest.NewRecorder()
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/", nil), recorder)
	retry := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	err := writeCatalogError(c, "source_cooldown", map[string]string{"url": "format", "secret": "secret"}, "secret", &retry)
	renderError(t, c, err)
	require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Equal(t, "source_cooldown", body["code"])
	require.NotContains(t, body, "existingOfferId")
	require.Equal(t, "2026-01-02T03:04:05Z", body["retryAt"])
	require.Equal(t, map[string]any{"url": "Use the correct format"}, body["fieldErrors"])
	require.NotContains(t, recorder.Body.String(), "secret")
}

func TestCatalogDuplicateErrorIncludesOfferID(t *testing.T) {
	recorder := httptest.NewRecorder()
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/", nil), recorder)
	renderError(t, c, writeCatalogError(c, "duplicate_offer", nil, "0123456789abcdef01234567", nil))
	require.Equal(t, http.StatusConflict, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"existingOfferId":"0123456789abcdef01234567"`)
}

func TestCatalogErrorDoesNotExposeUnknownDetails(t *testing.T) {
	recorder := httptest.NewRecorder()
	c := echo.New().NewContext(httptest.NewRequest(http.MethodGet, "/", nil), recorder)
	renderError(t, c, writeCatalogError(c, "internal-password", map[string]string{"secret": "raw-data"}, "token", nil))
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"code":"temporarily_unavailable"`)
	require.NotContains(t, recorder.Body.String(), "password")
	require.NotContains(t, recorder.Body.String(), "raw-data")
	require.NotContains(t, recorder.Body.String(), "token")
}

func renderError(t *testing.T, c *echo.Context, err error) {
	t.Helper()
	var response *httpresponse.Error
	require.ErrorAs(t, err, &response)
	require.NoError(t, c.JSON(response.Status, response.Body))
}
