package handlers

import (
	"context"
	"errors"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"
)

type PublicCatalog interface {
	ListProducts(context.Context, string, int) (catalog.ProductPage, error)
	Compare(context.Context, string, time.Time) (catalog.Comparison, error)
	History(context.Context, string, string, int) (catalog.HistoryPage, error)
}

type PublicHandler struct{ store PublicCatalog }

func NewPublic(store PublicCatalog) *PublicHandler { return &PublicHandler{store: store} }

// @Summary List public catalog products
// @Description Returns products with published history, ordered by normalized title and ID.
// @Description Anonymous access does not use a profile lookup or Keycloak.
// @Produce json
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Success 200 {object} catalog.ProductPage
// @Failure 400,503 {object} catalogErrorResponse
// @Router /api/v1/catalog/products [get]
func (h PublicHandler) ListProducts(c *echo.Context) error {
	limit, err := requests.BindLimit(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	cursor, err := requests.BindCursor(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.store.ListProducts(c.Request().Context(), cursor, limit)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(200, page)
}

// @Summary Compare published offers for a product
// @Description Returns published offer summaries and the IDs of offers that tie for the lowest eligible price.
// @Description Anonymous access does not use a profile lookup or Keycloak.
// @Produce json
// @Param productId path string true "Product ObjectId hex string"
// @Success 200 {object} catalog.Comparison
// @Failure 400,404,503 {object} catalogErrorResponse
// @Router /api/v1/catalog/products/{productId} [get]
func (h PublicHandler) Compare(c *echo.Context) error {
	id, err := requests.BindProductPath(c)
	if err != nil {
		return catalogReadError(c, catalog.ErrInvalidInput)
	}
	result, err := h.store.Compare(c.Request().Context(), id, time.Now().UTC())
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(200, result)
}

// @Summary Read published history for a product
// @Description Returns published entries in descending order by original collection time and observation ID.
// @Description Anonymous access does not use a profile lookup or Keycloak.
// @Produce json
// @Param productId path string true "Product ObjectId hex string"
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Success 200 {object} catalog.HistoryPage
// @Failure 400,404,503 {object} catalogErrorResponse
// @Router /api/v1/catalog/products/{productId}/history [get]
func (h PublicHandler) History(c *echo.Context) error {
	id, err := requests.BindProductPath(c)
	if err != nil {
		return catalogReadError(c, catalog.ErrInvalidInput)
	}
	limit, err := requests.BindLimit(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	cursor, err := requests.BindCursor(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.store.History(c.Request().Context(), id, cursor, limit)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(200, page)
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
