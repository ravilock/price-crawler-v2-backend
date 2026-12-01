package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type OperatorProducts interface {
	CreateProduct(context.Context, string, catalog.ProductInput) (catalog.OperatorProduct, bool, error)
	ListOperatorProducts(context.Context, string, int) (catalog.OperatorProductPage, error)
	ApproveLink(context.Context, string, bson.ObjectID, catalog.LinkInput) error
	ListSources(context.Context, string, int) (catalog.SourcePage, error)
	RegisterOffer(context.Context, string, string) (catalog.OperatorOffer, error)
	GetOffer(context.Context, string) (catalog.OperatorOffer, error)
	ListOffers(context.Context, string, int) (catalog.OfferPage, error)
}

type OperatorCollections interface {
	Collect(context.Context, string, string, bson.ObjectID) (catalog.CollectionResult, error)
	CollectionStatus(context.Context, string, string) (catalog.CollectionResult, error)
}

var collectionKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func RegisterOperatorCollections(server *echo.Echo, service OperatorCollections, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.GET("/offers/:id/collections/:requestId", func(c *echo.Context) error {
		result, err := service.CollectionStatus(c.Request().Context(), c.Param("id"), c.Param("requestId"))
		if err != nil {
			var issue *catalog.CollectionError
			if errors.As(err, &issue) {
				return writeCatalogError(c, issue.Code, nil, "", nil)
			}
			return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
		}
		c.Response().Header().Set("Cache-Control", "no-store")
		return c.JSON(http.StatusOK, result)
	})
	group.POST("/offers/:id/collections", func(c *echo.Context) error {
		keys := c.Request().Header.Values("Idempotency-Key")
		body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1))
		if err != nil || len(body) != 0 {
			return writeCatalogError(c, "invalid_input", map[string]string{"body": "empty_body"}, "", nil)
		}
		if len(keys) != 1 || !collectionKeyPattern.MatchString(keys[0]) {
			return writeCatalogError(c, "invalid_input", map[string]string{"Idempotency-Key": "format"}, "", nil)
		}
		caller, ok := identity.FromContext(c)
		if !ok {
			return echo.ErrUnauthorized
		}
		result, err := service.Collect(c.Request().Context(), c.Param("id"), keys[0], caller.Profile.ID)
		if err != nil {
			var issue *catalog.CollectionError
			if !errors.As(err, &issue) {
				return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
			}
			definition, known := catalogErrorCodes[issue.Code]
			if !known {
				return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
			}
			response := map[string]any{"code": issue.Code, "message": definition.message}
			if issue.Code == "source_paused" {
				response["message"] = "Review the source policy before another collection"
			}
			if issue.RetryAt != nil {
				response["retryAt"] = issue.RetryAt.UTC()
			}
			if result.Status == "failed" {
				response["requestId"], response["offerId"], response["status"], response["reason"] = result.RequestID, result.OfferID, result.Status, result.Reason
			}
			return c.JSON(definition.status, response)
		}
		status := http.StatusOK
		if result.Status == "processing" {
			status = http.StatusAccepted
		}
		return c.JSON(status, result)
	})
}

func RegisterOperatorProducts(server *echo.Echo, store OperatorProducts, verify identity.VerifyAccessToken, profiles identity.ProfileStore, logger *slog.Logger) {
	group := server.Group("/api/v1/operations/catalog", identity.AuthenticateToken(verify), identity.AuthorizeCatalogProfile(profiles, logger))
	group.GET("/sources", func(c *echo.Context) error {
		limit, err := publicLimit(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		cursor, err := publicCursor(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		page, err := store.ListSources(c.Request().Context(), cursor, limit)
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(http.StatusOK, page)
	})
	group.GET("/offers", func(c *echo.Context) error {
		limit, err := publicLimit(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		cursor, err := publicCursor(c)
		if err != nil {
			return catalogReadError(c, err)
		}
		page, err := store.ListOffers(c.Request().Context(), cursor, limit)
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(http.StatusOK, page)
	})
	group.GET("/offers/:id", func(c *echo.Context) error {
		offer, err := store.GetOffer(c.Request().Context(), c.Param("id"))
		switch {
		case err == nil:
			return c.JSON(http.StatusOK, offer)
		case errors.Is(err, catalog.ErrInvalidInput):
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		case errors.Is(err, catalog.ErrOfferNotFound):
			return writeCatalogError(c, "offer_not_found", nil, "", nil)
		default:
			return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
		}
	})
	group.POST("/offers", func(c *echo.Context) error {
		var input struct {
			SourceID string `json:"sourceId"`
			URL      string `json:"url"`
		}
		decoder := json.NewDecoder(io.LimitReader(c.Request().Body, 1<<20))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&input) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		}
		offer, err := store.RegisterOffer(c.Request().Context(), input.SourceID, input.URL)
		if err != nil {
			var duplicate *catalog.DuplicateOfferError
			var invalid *catalog.OfferValidationError
			switch {
			case errors.As(err, &duplicate):
				return writeCatalogError(c, "duplicate_offer", nil, duplicate.ID, nil)
			case errors.As(err, &invalid):
				return writeCatalogError(c, "invalid_input", invalid.Fields, "", nil)
			case errors.Is(err, catalog.ErrInvalidInput):
				return writeCatalogError(c, "invalid_input", nil, "", nil)
			case errors.Is(err, catalog.ErrURLNotApproved):
				return writeCatalogError(c, "url_not_approved", nil, "", nil)
			case errors.Is(err, catalog.ErrOfferLimit):
				return writeCatalogError(c, "offer_limit_reached", nil, "", nil)
			default:
				return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
			}
		}
		c.Response().Header().Set("Location", "/api/v1/operations/catalog/offers/"+offer.ID)
		return c.JSON(http.StatusCreated, offer)
	})
	group.PUT("/offers/:id/link", func(c *echo.Context) error {
		var input catalog.LinkInput
		decoder := json.NewDecoder(io.LimitReader(c.Request().Body, 1<<20))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&input) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		}
		caller, ok := identity.FromContext(c)
		if !ok {
			return echo.ErrUnauthorized
		}
		err := store.ApproveLink(c.Request().Context(), c.Param("id"), caller.Profile.ID, input)
		var invalid *catalog.OfferValidationError
		switch {
		case err == nil:
			return c.JSON(http.StatusOK, map[string]string{"offerId": c.Param("id"), "productId": input.ProductID})
		case errors.As(err, &invalid):
			return writeCatalogError(c, "invalid_input", invalid.Fields, "", nil)
		case errors.Is(err, catalog.ErrInvalidInput):
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		case errors.Is(err, catalog.ErrIdentityMismatch):
			return writeCatalogError(c, "identity_mismatch", nil, "", nil)
		case errors.Is(err, catalog.ErrNotFound):
			return writeCatalogError(c, "product_not_found", nil, "", nil)
		case errors.Is(err, catalog.ErrOfferNotFound):
			return writeCatalogError(c, "offer_not_found", nil, "", nil)
		case errors.Is(err, catalog.ErrLinkConflict):
			return writeCatalogError(c, "link_conflict", nil, "", nil)
		default:
			return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
		}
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
		page, err := store.ListOperatorProducts(c.Request().Context(), cursor, limit)
		if err != nil {
			return catalogReadError(c, err)
		}
		return c.JSON(http.StatusOK, page)
	})
	group.PUT("/products/:id", func(c *echo.Context) error {
		var input catalog.ProductInput
		decoder := json.NewDecoder(io.LimitReader(c.Request().Body, 1<<20))
		var raw json.RawMessage
		if decoder.Decode(&raw) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || fields == nil {
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		}
		for _, name := range []string{"brand", "model", "gtin"} {
			if value, present := fields[name]; present && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return writeCatalogError(c, "invalid_input", map[string]string{name: "type"}, "", nil)
			}
		}
		productDecoder := json.NewDecoder(bytes.NewReader(raw))
		productDecoder.DisallowUnknownFields()
		if productDecoder.Decode(&input) != nil {
			return writeCatalogError(c, "invalid_input", nil, "", nil)
		}
		product, created, err := store.CreateProduct(c.Request().Context(), c.Param("id"), input)
		if err != nil {
			var invalid *catalog.ProductValidationError
			switch {
			case errors.As(err, &invalid):
				return writeCatalogError(c, "invalid_input", invalid.Fields, "", nil)
			case errors.Is(err, catalog.ErrInvalidInput):
				return writeCatalogError(c, "invalid_input", nil, "", nil)
			case errors.Is(err, catalog.ErrProductConflict):
				return writeCatalogError(c, "product_conflict", nil, "", nil)
			default:
				return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
			}
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		return c.JSON(status, product)
	})
}
