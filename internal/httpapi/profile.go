package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
)

type profileResponse struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Email string   `json:"email"`
	Roles []string `json:"roles"`
}

func RegisterProfileEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	server.GET("/api/v1/me", getProfile,
		identity.AuthenticateToken(verify), identity.AuthorizeProfile(profiles, logger, ""))
}

func getProfile(c *echo.Context) error {
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	return c.JSON(http.StatusOK, profileResponse{
		ID: caller.Profile.ID.Hex(), Name: caller.Profile.Name, Email: caller.Profile.Email, Roles: caller.Claims.Roles,
	})
}
