package identity

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/require"
)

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
