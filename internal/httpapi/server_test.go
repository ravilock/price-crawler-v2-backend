package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadiness(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		err  error
		code int
		body string
	}{
		{"ready", "/readyz", nil, http.StatusOK, "{\"status\":\"ready\"}\n"},
		{"unavailable", "/readyz", errors.New("private connection details"), http.StatusServiceUnavailable, "{\"code\":\"unavailable\",\"message\":\"Service unavailable\"}\n"},
		{"unknown route", "/missing", nil, http.StatusNotFound, "{\"code\":\"http_404\",\"message\":\"Not Found\"}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := func(ctx context.Context) error {
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("readiness probe requires a deadline")
				}
				return tc.err
			}
			response := httptest.NewRecorder()
			New(probe, slog.New(slog.NewTextHandler(io.Discard, nil))).
				ServeHTTP(response, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if response.Code != tc.code || response.Body.String() != tc.body {
				t.Fatalf("got %d %s, want %d %s", response.Code, response.Body, tc.code, tc.body)
			}
		})
	}
}
