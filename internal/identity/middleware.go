package identity

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
)

type VerifyAccessToken func(context.Context, string) (Claims, error)

type ProfileStore interface {
	LoadOrCreate(ctx context.Context, subject, name, email string) (profile.Profile, error)
}

// RequestIdentity contains verified credentials and, after authorization, the local profile.
type RequestIdentity struct {
	AccessToken string `json:"-"`
	Claims      Claims
	Profile     profile.Profile
}

const requestIdentityKey = "identity.requestIdentity"

func FromContext(c *echo.Context) (RequestIdentity, bool) {
	caller, ok := c.Get(requestIdentityKey).(RequestIdentity)
	return caller, ok
}

func AuthenticateToken(verify VerifyAccessToken) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			c.Response().Header().Set("Cache-Control", "no-store")
			request := c.Request()
			token := bearerToken(request.Header.Values(echo.HeaderAuthorization))
			if token == "" {
				return unauthorized(c)
			}
			ctx, cancel := context.WithTimeout(request.Context(), 7*time.Second)
			defer cancel()
			c.SetRequest(request.WithContext(ctx))

			claims, err := verify(ctx, token)
			if err != nil {
				return unauthorized(c)
			}
			claims.Roles = projectRoles(claims.Roles)
			c.Set(requestIdentityKey, RequestIdentity{AccessToken: token, Claims: claims})
			return next(c)
		}
	}
}

// AuthorizeProfile requires a project role before loading or provisioning a profile.
// An empty required role allows any project role.
func AuthorizeProfile(profiles ProfileStore, logger *slog.Logger, required string) echo.MiddlewareFunc {
	return authorizeProfile(profiles, logger, func(roles []string) bool {
		return len(roles) > 0 && (required == "" || slices.Contains(roles, required))
	})
}

// AuthorizeCatalogProfile requires a manager or admin role.
func AuthorizeCatalogProfile(profiles ProfileStore, logger *slog.Logger) echo.MiddlewareFunc {
	return authorizeProfile(profiles, logger, func(roles []string) bool {
		return slices.Contains(roles, "manager") || slices.Contains(roles, "admin")
	})
}

func authorizeProfile(profiles ProfileStore, logger *slog.Logger, allowed func([]string) bool) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			caller, ok := FromContext(c)
			if !ok {
				return unauthorized(c)
			}
			claims := caller.Claims
			if !allowed(claims.Roles) ||
				strings.TrimSpace(claims.Subject) == "" ||
				strings.TrimSpace(claims.Name) == "" ||
				strings.TrimSpace(claims.Email) == "" {
				return echo.ErrForbidden
			}
			stored, err := profiles.LoadOrCreate(c.Request().Context(), claims.Subject, claims.Name, claims.Email)
			if err != nil {
				logger.Warn("MongoDB profile lookup or provisioning failed")
				return echo.ErrServiceUnavailable
			}
			caller.Profile = stored
			c.Set(requestIdentityKey, caller)
			return next(c)
		}
	}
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
