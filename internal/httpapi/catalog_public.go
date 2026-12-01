package httpapi

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type PublicCatalog interface {
	ListProducts(context.Context, string, int) (catalog.ProductPage, error)
	Compare(context.Context, string, time.Time) (catalog.Comparison, error)
	History(context.Context, string, string, int) (catalog.HistoryPage, error)
}

func RegisterPublicCatalog(server *echo.Echo, store PublicCatalog) {
	group := server.Group("/api/v1/catalog")
	group.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error { c.Response().Header().Set("Cache-Control", "no-store"); return next(c) }
	})
	group.GET("/products", func(c *echo.Context) error {
		limit, err := publicLimit(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		cursor, err := publicCursor(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		page, err := store.ListProducts(c.Request().Context(), cursor, limit)
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(200, page)
	})
	group.GET("/products/:id", func(c *echo.Context) error {
		if _, err := bson.ObjectIDFromHex(c.Param("id")); err != nil {
			return catalogReadError(c, catalog.ErrInvalidInput)
		}
		result, err := store.Compare(c.Request().Context(), c.Param("id"), time.Now().UTC())
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(200, result)
	})
	group.GET("/products/:id/history", func(c *echo.Context) error {
		if _, err := bson.ObjectIDFromHex(c.Param("id")); err != nil {
			return catalogReadError(c, catalog.ErrInvalidInput)
		}
		limit, err := publicLimit(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		cursor, err := publicCursor(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		page, err := store.History(c.Request().Context(), c.Param("id"), cursor, limit)
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(200, page)
	})
}

func publicLimit(c *echo.Context) (int, error) {
	values, exists := c.QueryParams()["limit"]
	if !exists {
		return 25, nil
	}
	if len(values) != 1 || values[0] == "" {
		return 0, catalog.ErrInvalidInput
	}
	limit, err := strconv.Atoi(values[0])
	if err != nil || limit < 1 || limit > 100 {
		return 0, catalog.ErrInvalidInput
	}
	return limit, nil
}

func publicCursor(c *echo.Context) (string, error) {
	values, exists := c.QueryParams()["cursor"]
	if !exists {
		return "", nil
	}
	if len(values) != 1 || values[0] == "" {
		return "", catalog.ErrInvalidInput
	}
	return values[0], nil
}

func catalogReadError(c *echo.Context, err error) error {
	code := "temporarily_unavailable"
	if errors.Is(err, catalog.ErrNotFound) {
		code = "product_not_found"
	}
	if errors.Is(err, catalog.ErrInvalidInput) {
		code = "invalid_input"
	}
	return writeCatalogError(c, code, nil, "", nil)
}
