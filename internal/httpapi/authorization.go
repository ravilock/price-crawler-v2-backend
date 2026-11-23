package httpapi

import (
	"context"
	"log/slog"
	"slices"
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

type authorization struct {
	verify   verifyAccessToken
	profiles profileStore
	logger   *slog.Logger
}

type caller struct {
	profile profile.Profile
	roles   []string
}

const callerKey = "httpapi.authorizedCaller"

func authorizedCaller(c *echo.Context) caller {
	return c.Get(callerKey).(caller)
}

// An empty required role allows any project role.
func (a authorization) requireRole(required string) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			c.Response().Header().Set("Cache-Control", "no-store")
			caller, err := a.authenticate(c, required)
			if err != nil {
				return err
			}
			c.Set(callerKey, caller)
			return next(c)
		}
	}
}

func (a authorization) authenticate(c *echo.Context, required string) (caller, error) {
	req := c.Request()
	token := bearerToken(req.Header.Values("Authorization"))
	if token == "" {
		return caller{}, unauthorized(c)
	}
	ctx, cancel := context.WithTimeout(req.Context(), 7*time.Second)
	defer cancel()
	claims, err := a.verify(ctx, token)
	if err != nil {
		return caller{}, unauthorized(c)
	}
	roles := projectRoles(claims.Roles)
	if len(roles) == 0 || (required != "" && !slices.Contains(roles, required)) ||
		strings.TrimSpace(claims.Subject) == "" || strings.TrimSpace(claims.Name) == "" ||
		strings.TrimSpace(claims.Email) == "" {
		return caller{}, echo.ErrForbidden
	}
	stored, err := a.profiles.LoadOrCreate(ctx, claims.Subject, claims.Name, claims.Email)
	if err != nil {
		a.logger.Warn("MongoDB profile lookup or provisioning failed")
		return caller{}, echo.ErrServiceUnavailable
	}
	return caller{profile: stored, roles: roles}, nil
}

func projectRoles(grants []string) []string {
	roles := make([]string, 0, 4)
	for _, role := range []string{"end_user", "entrepreneur", "manager", "admin"} {
		if slices.Contains(grants, role) {
			roles = append(roles, role)
		}
	}
	return roles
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
