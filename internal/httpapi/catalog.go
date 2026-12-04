package httpapi

import (
	"log/slog"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
)

type PublicCatalog = handlers.PublicCatalog
type OperatorProducts = handlers.OperatorProducts
type OperatorCollections = handlers.OperatorCollections
type OperatorDiscovery = handlers.Discovery
type OperatorJobs = handlers.OperatorJobs
type OperatorReviews = handlers.Reviews

func RegisterPublicCatalog(server *echo.Echo, store PublicCatalog) {
	RegisterPublicCatalogHandler(server, handlers.NewPublic(store))
}

func RegisterPublicCatalogHandler(server *echo.Echo, handler *handlers.PublicHandler) {
	group := server.Group("/api/v1/catalog")
	group.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error { c.Response().Header().Set("Cache-Control", "no-store"); return next(c) }
	})
	group.GET("/products", handler.ListProducts)
	group.GET("/stores", handler.ListStores)
	group.GET("/products/:id", handler.Compare)
	group.GET("/products/:id/history", handler.History)
}

func RegisterOperatorProducts(server *echo.Echo, store OperatorProducts, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	RegisterOperatorProductsHandler(server, handlers.NewOperatorProducts(store), verify, profiles, logger)
}

func RegisterOperatorProductsHandler(server *echo.Echo, handler *handlers.OperatorProductHandler, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.GET("/dashboard", handler.Dashboard)
	group.GET("/sources", handler.ListSources)
	group.GET("/offers", handler.ListOffers)
	group.GET("/offers/:id", handler.GetOffer)
	group.POST("/offers", handler.RegisterOffer)
	group.PUT("/offers/:id/link", handler.ApproveLink)
	group.GET("/products", handler.ListProducts)
	group.PUT("/products/:id", handler.CreateProduct)
}

func RegisterOperatorCollections(server *echo.Echo, service OperatorCollections, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	RegisterOperatorCollectionsHandler(server, handlers.NewOperatorCollections(service), verify, profiles, logger)
}

func RegisterOperatorCollectionsHandler(server *echo.Echo, handler *handlers.OperatorCollectionHandler, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.GET("/offers/:id/collections/:requestId", handler.Status)
	group.POST("/offers/:id/collections", handler.Collect)
}

func RegisterOperatorDiscovery(server *echo.Echo, service OperatorDiscovery, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	RegisterOperatorDiscoveryHandler(server, handlers.NewDiscovery(service), verify, profiles, logger)
}

func RegisterOperatorDiscoveryHandler(server *echo.Echo, handler *handlers.DiscoveryHandler, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.POST("/sources/:sourceId/discoveries", handler.Request)
}

func RegisterOperatorJobs(server *echo.Echo, service OperatorJobs, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	RegisterOperatorJobsHandler(server, handlers.NewJobs(service), verify, profiles, logger)
}

func RegisterOperatorJobsHandler(server *echo.Echo, handler *handlers.JobHandler, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.POST("/offers/:id/jobs", handler.RequestOfferJob)
	group.GET("/jobs", handler.List)
	group.GET("/jobs/:jobId", handler.JobStatus)
	group.PUT("/offers/:id/reactivation", handler.Reactivate)
}

func RegisterOperatorReviews(server *echo.Echo, service OperatorReviews, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	RegisterOperatorReviewsHandler(server, handlers.NewReviews(service), verify, profiles, logger)
}

func RegisterOperatorReviewsHandler(server *echo.Echo, handler *handlers.ReviewHandler, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.GET("/reviews", handler.List)
	group.GET("/reviews/:id", handler.Get)
	group.PUT("/reviews/:id/decision", handler.Decide)
}
