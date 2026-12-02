package handlers

import (
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile/responses"
)

// @Summary Read the authenticated profile
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Success 200 {object} responses.Profile
// @Failure 401,403,500,503 {object} responses.Error
// @Router /api/v1/me [get]
func Get(c *echo.Context) error {
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	return c.JSON(http.StatusOK, profileResponse(caller))
}

func profileResponse(caller identity.RequestIdentity) responses.Profile {
	return assemblers.Profile(caller.Profile, caller.Claims.Roles)
}
