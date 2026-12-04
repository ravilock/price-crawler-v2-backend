package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
	"github.com/stretchr/testify/require"
)

// canonicalEvents returns the decoded canonical_request log lines.
func canonicalEvents(t *testing.T, output string) []map[string]any {
	t.Helper()
	events := make([]map[string]any, 0)
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		var event map[string]any
		if json.Unmarshal([]byte(line), &event) != nil {
			continue
		}
		if event["msg"] == "canonical_request" {
			events = append(events, event)
		}
	}
	return events
}

func TestCanonicalRequestSuccess(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	server := New(nil, logger)
	server.GET("/example", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

	request := httptest.NewRequest(http.MethodGet, "/example?token=supersecret", nil)
	request.Header.Set("Authorization", "Bearer supersecret")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)

	events := canonicalEvents(t, buffer.String())
	require.Len(t, events, 1)
	require.Equal(t, "GET", events[0]["method"])
	require.Equal(t, "/example", events[0]["route"])
	require.EqualValues(t, http.StatusOK, events[0]["status"])
	require.NotEmpty(t, events[0]["request_id"])
	require.NotContains(t, buffer.String(), "supersecret")
}

func TestCanonicalRequestDenial(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	server := New(nil, logger)
	server.GET("/denied", func(c *echo.Context) error { return echo.ErrUnauthorized })

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/denied", nil))
	require.Equal(t, http.StatusUnauthorized, recorder.Code)

	events := canonicalEvents(t, buffer.String())
	require.Len(t, events, 1)
	require.EqualValues(t, http.StatusUnauthorized, events[0]["status"])
	require.Equal(t, "/denied", events[0]["route"])
}

func TestCanonicalRequestErrorCode(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	server := New(nil, logger)
	server.GET("/failed", func(c *echo.Context) error {
		return &httpresponse.Error{Status: http.StatusServiceUnavailable, Body: map[string]any{
			"code": "temporarily_unavailable", "message": "The service is temporarily unavailable", "secret": "leak-me",
		}}
	})

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/failed", nil))
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)

	events := canonicalEvents(t, buffer.String())
	require.Len(t, events, 1)
	require.EqualValues(t, http.StatusServiceUnavailable, events[0]["status"])
	require.Equal(t, "temporarily_unavailable", events[0]["code"])
	require.NotContains(t, buffer.String(), "leak-me")
}

func TestCanonicalRequestUnmatchedRoute(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	server := New(nil, logger)
	server.GET("/known", func(c *echo.Context) error { return c.NoContent(http.StatusNoContent) })

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/unknown", nil))
	require.Equal(t, http.StatusNotFound, recorder.Code)

	events := canonicalEvents(t, buffer.String())
	require.Len(t, events, 1)
	require.Equal(t, unmatchedRouteLabel, events[0]["route"])
	require.EqualValues(t, http.StatusNotFound, events[0]["status"])
}

func TestCanonicalRequestNoSecretsInBody(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	server := New(nil, logger)
	server.POST("/submit", func(c *echo.Context) error {
		_, _ = io.Copy(io.Discard, c.Request().Body)
		return c.NoContent(http.StatusNoContent)
	})

	request := httptest.NewRequest(http.MethodPost, "/submit", strings.NewReader(`{"password":"body-secret"}`))
	request.Header.Set("Authorization", "Bearer header-secret")
	request.Header.Set("Cookie", "session=cookie-secret")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	output := buffer.String()
	require.NotContains(t, output, "body-secret")
	require.NotContains(t, output, "header-secret")
	require.NotContains(t, output, "cookie-secret")
}
