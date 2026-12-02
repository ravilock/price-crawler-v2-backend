package httpapi

import (
	"log/slog"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile/handlers"
)

func RegisterProfileEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	server.GET("/api/v1/me", handlers.Get,
		identity.AuthenticateToken(verify), identity.AuthorizeProfile(profiles, logger, ""))
}
