package httpapi

import (
	"log/slog"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/handlers"
)

func RegisterMonitoringEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, handler *handlers.MonitoringHandler, logger *slog.Logger) {
	authenticate := identity.AuthenticateToken(verify)
	authorize := identity.AuthorizeProfile(profiles, logger, "entrepreneur")

	server.GET("/api/v1/monitoring-products", handler.Products, authenticate, authorize)
	server.GET("/api/v1/monitorings", handler.List, authenticate, authorize)
	server.POST("/api/v1/monitorings", handler.Create, authenticate, authorize)
	server.GET("/api/v1/monitorings/:id", handler.Detail, authenticate, authorize)
	server.PATCH("/api/v1/monitorings/:id", handler.ToggleActive, authenticate, authorize)
	server.DELETE("/api/v1/monitorings/:id", handler.Delete, authenticate, authorize)
}

// RegisterRuleEndpoints adds the immutable alert-rule routes.
func RegisterRuleEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, handler *handlers.RuleHandler, logger *slog.Logger) {
	authenticate := identity.AuthenticateToken(verify)
	authorize := identity.AuthorizeProfile(profiles, logger, "entrepreneur")

	server.GET("/api/v1/monitorings/:id/rules", handler.List, authenticate, authorize)
	server.POST("/api/v1/monitorings/:id/rules", handler.Create, authenticate, authorize)
	server.GET("/api/v1/monitorings/:id/rules/:ruleId", handler.Detail, authenticate, authorize)
	server.DELETE("/api/v1/monitorings/:id/rules/:ruleId", handler.Delete, authenticate, authorize)
}

// RegisterNotificationEndpoints adds the personal notification routes.
func RegisterNotificationEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, handler *handlers.NotificationHandler, logger *slog.Logger) {
	authenticate := identity.AuthenticateToken(verify)
	authorize := identity.AuthorizeProfile(profiles, logger, "entrepreneur")

	server.GET("/api/v1/notifications", handler.List, authenticate, authorize)
	server.GET("/api/v1/notifications/:notificationId", handler.Detail, authenticate, authorize)
	server.PATCH("/api/v1/notifications/:notificationId/read", handler.MarkRead, authenticate, authorize)
	server.POST("/api/v1/notifications/read", handler.MarkManyRead, authenticate, authorize)
}

// RegisterGroupEndpoints adds the private interest-group routes.
func RegisterGroupEndpoints(server *echo.Echo, verify identity.VerifyAccessToken, profiles identity.ProfileStore, handler *handlers.GroupHandler, logger *slog.Logger) {
	authenticate := identity.AuthenticateToken(verify)
	authorize := identity.AuthorizeProfile(profiles, logger, "entrepreneur")

	server.GET("/api/v1/interest-groups", handler.List, authenticate, authorize)
	server.POST("/api/v1/interest-groups", handler.Create, authenticate, authorize)
	server.GET("/api/v1/interest-groups/:groupId", handler.Detail, authenticate, authorize)
	server.PATCH("/api/v1/interest-groups/:groupId", handler.Rename, authenticate, authorize)
	server.DELETE("/api/v1/interest-groups/:groupId", handler.Delete, authenticate, authorize)
	server.POST("/api/v1/interest-groups/:groupId/products", handler.AddProduct, authenticate, authorize)
	server.DELETE("/api/v1/interest-groups/:groupId/products/:productId", handler.RemoveProduct, authenticate, authorize)
}
