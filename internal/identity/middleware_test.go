package identity

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
)

type catalogProfileStore struct{ calls int }

func (s *catalogProfileStore) LoadOrCreate(_ context.Context, subject, name, email string) (profile.Profile, error) {
	s.calls++
	return profile.Profile{Subject: subject, Name: name, Email: email}, nil
}

func TestAuthorizeCatalogProfile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		roles   []string
		allowed bool
	}{
		{"manager", []string{"manager"}, true},
		{"admin", []string{"admin"}, true},
		{"entrepreneur", []string{"entrepreneur"}, false},
		{"end user", []string{"end_user"}, false},
		{"no role", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &catalogProfileStore{}
			c := echo.New().NewContext(httptest.NewRequest(http.MethodGet, "/", nil), httptest.NewRecorder())
			c.Set(requestIdentityKey, RequestIdentity{Claims: Claims{Subject: "subject", Name: "Name", Email: "a@example.com", Roles: tc.roles}})
			called := false
			err := AuthorizeCatalogProfile(store, slog.New(slog.NewTextHandler(io.Discard, nil)))(func(c *echo.Context) error {
				called = true
				caller, ok := FromContext(c)
				require.True(t, ok)
				require.Equal(t, "subject", caller.Profile.Subject)
				return nil
			})(c)
			if tc.allowed {
				require.NoError(t, err)
				require.True(t, called)
				require.Equal(t, 1, store.calls)
			} else {
				require.ErrorIs(t, err, echo.ErrForbidden)
				require.False(t, called)
				require.Zero(t, store.calls)
			}
		})
	}
}

func TestAuthenticateTokenSetsVerifiedIdentity(t *testing.T) {
	// Arrange
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set(echo.HeaderAuthorization, "Bearer signed-token")
	req.Header.Set("X-Owner-ID", "untrusted-owner")
	response := httptest.NewRecorder()
	c := echo.New().NewContext(req, response)
	_, ok := FromContext(c)
	require.False(t, ok)
	verify := func(ctx context.Context, token string) (Claims, error) {
		_, bounded := ctx.Deadline()
		require.True(t, bounded)
		require.Equal(t, "signed-token", token)
		return Claims{Subject: "verified-subject", Roles: []string{"admin", "unknown"}}, nil
	}
	handler := AuthenticateToken(verify)(func(c *echo.Context) error {
		caller, ok := FromContext(c)
		require.True(t, ok)
		require.Equal(t, "signed-token", caller.AccessToken)
		require.Equal(t, "verified-subject", caller.Claims.Subject)
		require.Equal(t, []string{"admin"}, caller.Claims.Roles)
		require.True(t, caller.Profile.ID.IsZero())
		return c.NoContent(http.StatusNoContent)
	})

	// Act
	err := handler(c)

	// Assert
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, response.Code)
	require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
}
