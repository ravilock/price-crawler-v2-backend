package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
)

type profileResponse struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Email string   `json:"email"`
	Roles []string `json:"roles"`
}

func RegisterProfileEndpoints(server *echo.Echo, verify verifyAccessToken, profiles profileStore, logger *slog.Logger) {
	auth := authorization{verify: verify, profiles: profiles, logger: logger}
	server.GET("/api/v1/me", func(c *echo.Context) error {
		caller := authorizedCaller(c)
		return c.JSON(http.StatusOK, profileResponse{
			ID: caller.profile.ID.Hex(), Name: caller.profile.Name, Email: caller.profile.Email, Roles: caller.roles,
		})
	}, auth.requireRole(""))
}
