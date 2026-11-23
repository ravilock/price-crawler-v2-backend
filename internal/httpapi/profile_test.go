package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type profileStoreFunc func(context.Context, string, string, string) (profile.Profile, error)

func (f profileStoreFunc) LoadOrCreate(ctx context.Context, subject, name, email string) (profile.Profile, error) {
	return f(ctx, subject, name, email)
}

func TestProfileContract(t *testing.T) {
	id := bson.NewObjectID()
	outage := errors.New("private dependency detail")
	for _, tc := range []struct {
		name, header                string
		roles                       []string
		subject, displayName, email string
		storeError                  error
		status                      int
		provisions                  int
	}{
		{name: "missing authorization", status: 401},
		{name: "wrong scheme", header: "Basic fixture", status: 401},
		{name: "invalid token", header: "Bearer invalid", status: 401},
		{name: "no project role", header: "Bearer valid", subject: "subject", displayName: "Current Name", email: "current@example.test", status: 403},
		{name: "unknown client role", header: "Bearer valid", subject: "subject", displayName: "Current Name", email: "current@example.test", roles: []string{"unknown"}, status: 403},
		{name: "blank subject", header: "Bearer valid", subject: " ", displayName: "Current Name", email: "current@example.test", roles: []string{"end_user"}, status: 403},
		{name: "missing name", header: "Bearer valid", subject: "subject", email: "current@example.test", roles: []string{"end_user"}, status: 403},
		{name: "missing email", header: "Bearer valid", subject: "subject", displayName: "Current Name", roles: []string{"end_user"}, status: 403},
		{name: "database unavailable", header: "Bearer valid", subject: "subject", displayName: "Current Name", email: "current@example.test", roles: []string{"end_user"}, storeError: outage, status: 503, provisions: 1},
		{name: "stored profile and current roles", header: "bearer valid", subject: "subject", displayName: "Current Name", email: "current@example.test", roles: []string{"end_user", "entrepreneur"}, status: 200, provisions: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			server := New(nil, logger)
			provisions := 0
			RegisterProfileEndpoints(server, func(_ context.Context, token string) (identity.Claims, error) {
				if token != "valid" {
					return identity.Claims{}, errors.New("private token detail")
				}
				return identity.Claims{Subject: tc.subject, Name: tc.displayName, Email: tc.email, Roles: tc.roles}, nil
			}, profileStoreFunc(func(ctx context.Context, subject, name, email string) (profile.Profile, error) {
				provisions++
				_, bounded := ctx.Deadline()
				require.True(t, bounded, "provisioning requires a deadline")
				require.Equal(t, tc.subject, subject)
				require.Equal(t, tc.displayName, name)
				require.Equal(t, tc.email, email)
				return profile.Profile{ID: id, Name: "Original Name", Email: "original@example.test"}, tc.storeError
			}), logger)

			req := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			require.Equal(t, tc.provisions, provisions, "provisioning calls")
			challenge := rec.Header().Get("WWW-Authenticate")
			if tc.status == http.StatusUnauthorized {
				require.Equal(t, "Bearer", challenge)
			} else {
				require.Empty(t, challenge)
			}
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

			var body map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			if tc.status != http.StatusOK {
				require.Equal(t, map[string]any{
					"code": "http_" + strconv.Itoa(tc.status), "message": http.StatusText(tc.status),
				}, body)
				return
			}
			want := map[string]any{
				"id": id.Hex(), "name": "Original Name", "email": "original@example.test",
				"roles": []any{"end_user", "entrepreneur"},
			}
			require.Equal(t, want, body)
		})
	}
}
