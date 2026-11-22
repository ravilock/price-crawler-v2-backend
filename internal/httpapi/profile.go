package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
)

type verifyAccessToken func(context.Context, string) (identity.Claims, error)

type profileStore interface {
	LoadOrCreate(ctx context.Context, subject, name, email string) (profile.Profile, error)
}

type profileResponse struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Email string   `json:"email"`
	Roles []string `json:"roles"`
}

func RegisterProfileEndpoints(server *echo.Echo, verify verifyAccessToken, profiles profileStore, logger *slog.Logger) {
	server.GET("/api/v1/me", func(c *echo.Context) error {
		c.Response().Header().Set("Cache-Control", "no-store")
		req := c.Request()
		token := bearerToken(req.Header.Values("Authorization"))
		if token == "" {
			return unauthorized(c)
		}
		ctx, cancel := context.WithTimeout(req.Context(), 7*time.Second)
		defer cancel()
		claims, err := verify(ctx, token)
		if err != nil {
			return unauthorized(c)
		}
		if len(claims.Roles) == 0 || strings.TrimSpace(claims.Subject) == "" ||
			strings.TrimSpace(claims.Name) == "" || strings.TrimSpace(claims.Email) == "" {
			return echo.ErrForbidden
		}
		stored, err := profiles.LoadOrCreate(ctx, claims.Subject, claims.Name, claims.Email)
		if err != nil {
			logger.Warn("MongoDB profile lookup or provisioning failed")
			return echo.ErrServiceUnavailable
		}
		return c.JSON(http.StatusOK, profileResponse{
			ID: stored.ID.Hex(), Name: stored.Name, Email: stored.Email, Roles: claims.Roles,
		})
	})
}

func bearerToken(headers []string) string {
	if len(headers) != 1 {
		return ""
	}
	scheme, token, ok := strings.Cut(headers[0], " ")
	token = strings.TrimLeft(token, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.ContainsAny(token, " ,\t\r\n") {
		return ""
	}
	return token
}

func unauthorized(c *echo.Context) error {
	c.Response().Header().Set("WWW-Authenticate", "Bearer")
	return echo.ErrUnauthorized
}
