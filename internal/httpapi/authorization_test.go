package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCatalogOperatorRoleAuthorization(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := New(nil, logger)
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(_ context.Context, subject, _, _ string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server.GET("/test/operations", func(c *echo.Context) error {
		return c.NoContent(http.StatusOK)
	}, identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))

	for _, tc := range []struct {
		name   string
		token  string
		status int
	}{
		{name: "visitor", status: http.StatusUnauthorized},
		{name: "consumer", token: "end_user", status: http.StatusForbidden},
		{name: "entrepreneur", token: "entrepreneur", status: http.StatusForbidden},
		{name: "manager", token: "manager", status: http.StatusOK},
		{name: "admin", token: "admin", status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/test/operations", nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
		})
	}
}

func TestEntrepreneurAuthorization(t *testing.T) {
	firstOwner, secondOwner := bson.NewObjectID(), bson.NewObjectID()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := New(nil, logger)
	provisions := 0
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		claims := identity.Claims{Subject: "first", Name: "Private name", Email: "private@example.test"}
		switch token {
		case "consumer":
			claims.Roles = []string{"end_user"}
		case "manager", "admin":
			claims.Roles = []string{token}
		case "promoted":
			claims.Roles = []string{"entrepreneur", "end_user", "unknown", "entrepreneur"}
		case "second-owner":
			claims.Subject = "second"
			claims.Roles = []string{"entrepreneur"}
		default:
			return identity.Claims{}, errors.New("private verifier detail")
		}
		return claims, nil
	}
	profiles := profileStoreFunc(func(_ context.Context, subject, _, _ string) (profile.Profile, error) {
		provisions++
		switch subject {
		case "first":
			return profile.Profile{ID: firstOwner}, nil
		case "second":
			return profile.Profile{ID: secondOwner}, nil
		default:
			t.Fatalf("store received an unverified subject")
			return profile.Profile{}, nil
		}
	})
	server.GET("/test/owner", func(c *echo.Context) error {
		caller, ok := identity.FromContext(c)
		require.True(t, ok)
		return c.JSON(http.StatusOK, map[string]any{"owner": caller.Profile.ID.Hex(), "roles": caller.Claims.Roles})
	}, identity.AuthenticateToken(verify), identity.AuthorizeProfile(profiles, logger, "entrepreneur"))

	for _, tc := range []struct {
		name     string
		headers  []string
		status   int
		owner    bson.ObjectID
		roleJSON string
	}{
		{name: "missing", status: 401},
		{name: "invalid", headers: []string{"Bearer invalid"}, status: 401},
		{name: "repeated headers", headers: []string{"Bearer promoted", "Bearer second-owner"}, status: 401},
		{name: "consumer", headers: []string{"Bearer consumer"}, status: 403},
		{name: "manager", headers: []string{"Bearer manager"}, status: 403},
		{name: "administrator", headers: []string{"Bearer admin"}, status: 403},
		{name: "promoted consumer", headers: []string{"Bearer promoted"}, status: 200, owner: firstOwner, roleJSON: `["end_user","entrepreneur"]`},
		{name: "distinct owner", headers: []string{"Bearer second-owner"}, status: 200, owner: secondOwner, roleJSON: `["entrepreneur"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provisions = 0
			req := httptest.NewRequest(http.MethodGet, "/test/owner?ownerId="+firstOwner.Hex(), nil)
			for _, header := range tc.headers {
				req.Header.Add("Authorization", header)
			}
			req.Header.Set("X-Owner-ID", secondOwner.Hex())
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)

			require.Equal(t, tc.status, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			if tc.status == http.StatusUnauthorized {
				require.Equal(t, "Bearer", rec.Header().Get("WWW-Authenticate"))
			} else {
				require.Empty(t, rec.Header().Get("WWW-Authenticate"))
			}
			switch tc.status {
			case 401:
				require.JSONEq(t, `{"code":"http_401","message":"Unauthorized"}`, rec.Body.String())
			case 403:
				require.JSONEq(t, `{"code":"http_403","message":"Forbidden"}`, rec.Body.String())
			case 200:
				require.JSONEq(t, `{"owner":"`+tc.owner.Hex()+`","roles":`+tc.roleJSON+`}`, rec.Body.String())
				require.Equal(t, 1, provisions)
				return
			}
			require.Zero(t, provisions)
		})
	}
}
