package handlers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type OperatorProducts interface {
	CreateProduct(context.Context, string, catalog.ProductInput) (catalog.OperatorProduct, bool, error)
	ListOperatorProducts(context.Context, catalog.OperatorProductQuery) (catalog.OperatorProductPage, error)
	ApproveLink(context.Context, string, bson.ObjectID, catalog.LinkInput) error
	ListSources(context.Context, string, int) (catalog.SourcePage, error)
	RegisterOffer(context.Context, string, string) (catalog.OperatorOffer, error)
	GetOffer(context.Context, string) (catalog.OperatorOffer, error)
	ListOffers(context.Context, catalog.OperatorOfferQuery) (catalog.OfferPage, error)
	Dashboard(context.Context, string, string) (catalog.OperatorDashboard, error)
}

type OperatorCollections interface {
	Collect(context.Context, string, string, bson.ObjectID) (catalog.CollectionResult, error)
	CollectionStatus(context.Context, string, string) (catalog.CollectionResult, error)
}

type OperatorCollectionHandler struct{ service OperatorCollections }

type OperatorProductHandler struct{ store OperatorProducts }

var collectionKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func NewOperatorCollections(service OperatorCollections) *OperatorCollectionHandler {
	return &OperatorCollectionHandler{service: service}
}

// @Summary Read a collection status
// @Description Returns the saved outcome first, then current process activity and the saved observation.
// @Description Reading status causes no store requests or database writes.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Param requestId path string true "Client-generated collection UUID"
// @Success 200 {object} catalog.CollectionResult
// @Failure 400,401,403,404,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId}/collections/{requestId} [get]
func (h OperatorCollectionHandler) Status(c *echo.Context) error {
	result, err := h.service.CollectionStatus(c.Request().Context(), c.Param("id"), c.Param("requestId"))
	if err != nil {
		var issue *catalog.CollectionError
		if errors.As(err, &issue) {
			return writeCatalogError(c, issue.Code, nil, "", nil)
		}
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, result)
}

// @Summary Request a collection
// @Description Requires an empty body and a client-generated UUID in Idempotency-Key.
// @Description Uses the collection outcomes and recovery rules for new requests and retries.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Param Idempotency-Key header string true "Client-generated collection UUID"
// @Success 200 {object} catalog.CollectionResult
// @Success 202 {object} catalog.CollectionResult
// @Failure 400,401,403,404,409,429,502,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId}/collections [post]
func (h OperatorCollectionHandler) Collect(c *echo.Context) error {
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
	result, err := h.service.Collect(c.Request().Context(), c.Param("id"), keys[0], caller.Profile.ID)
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
		return &httpresponse.Error{Status: definition.status, Body: response}
	}
	status := http.StatusOK
	if result.Status == "processing" {
		status = http.StatusAccepted
	}
	return c.JSON(status, result)
}

func NewOperatorProducts(store OperatorProducts) *OperatorProductHandler {
	return &OperatorProductHandler{store: store}
}

// @Summary List approved catalog sources
// @Description Returns active approved sources with their IDs, names, and categories.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Success 200 {object} catalog.SourcePage
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/sources [get]
func (h OperatorProductHandler) ListSources(c *echo.Context) error {
	limit, err := requests.BindLimit(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	cursor, err := requests.BindCursor(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.store.ListSources(c.Request().Context(), cursor, limit)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(http.StatusOK, page)
}

// @Summary List catalog offers
// @Description Returns the private list of offers and their link status.
// @Description Q matches the latest observation title, the linked product title, or the URL.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Param q query string false "Literal title or URL text"
// @Param domain query string false "Source host"
// @Param status query string false "Offer status: active, inactive, or paused"
// @Param freshness query string false "Freshness: current or expired"
// @Success 200 {object} catalog.OfferPage
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers [get]
func (h OperatorProductHandler) ListOffers(c *echo.Context) error {
	query, err := requests.BindOperatorOfferQuery(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.store.ListOffers(c.Request().Context(), query)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(http.StatusOK, page)
}

// @Summary Read the operations dashboard
// @Description Returns counts of fresh offers, expired offers, failed collections, and pending reviews.
// @Description Each count opens its filtered detail list. Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param domain query string false "Source host"
// @Param status query string false "One count: current, expired, failed, or pending"
// @Success 200 {object} catalog.OperatorDashboard
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/dashboard [get]
func (h OperatorProductHandler) Dashboard(c *echo.Context) error {
	domain, status, err := requests.BindDashboardQuery(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	dashboard, err := h.store.Dashboard(c.Request().Context(), domain, status)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(http.StatusOK, dashboard)
}

// @Summary Read an offer
// @Description Returns the source, normalized URL, link status, and verified facts.
// @Description If the last collection summary exists, the response includes it.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Success 200 {object} catalog.OperatorOffer
// @Failure 400,401,403,404,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId} [get]
func (h OperatorProductHandler) GetOffer(c *echo.Context) error {
	offer, err := h.store.GetOffer(c.Request().Context(), c.Param("id"))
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
}

// @Summary Register an offer URL
// @Description Accepts a source ID and product URL within the approved policy.
// @Description Returns the existing offer ID when the normalized URL exists.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param body body requests.RegisterOffer true "Source and offer URL"
// @Header 201 {string} Location "Offer detail path"
// @Success 201 {object} catalog.OperatorOffer
// @Failure 400,401,403,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers [post]
func (h OperatorProductHandler) RegisterOffer(c *echo.Context) error {
	var input requests.RegisterOffer
	if requests.BindBody(c, &input) != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	ctx := catalog.WithAuditActor(c.Request().Context(), caller.Profile.ID.Hex())
	offer, err := h.store.RegisterOffer(ctx, input.SourceID, input.URL)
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
}

// @Summary Approve an offer link
// @Description Uses the required identity evidence and returns success for the same link and evidence.
// @Description Returns a conflict for an incompatible existing link.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Param body body catalog.LinkInput true "Product and identity evidence"
// @Success 200 {object} map[string]string
// @Failure 400,401,403,404,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId}/link [put]
func (h OperatorProductHandler) ApproveLink(c *echo.Context) error {
	var input catalog.LinkInput
	if requests.BindBody(c, &input) != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	ctx := catalog.WithAuditActor(c.Request().Context(), caller.Profile.ID.Hex())
	err := h.store.ApproveLink(ctx, c.Param("id"), caller.Profile.ID, input)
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
}

// @Summary List operator catalog products
// @Description Returns products that the operator can link, including products without published history.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Param q query string false "Literal title, brand, model, or full GTIN"
// @Success 200 {object} catalog.OperatorProductPage
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/products [get]
func (h OperatorProductHandler) ListProducts(c *echo.Context) error {
	query, err := requests.BindOperatorProductQuery(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.store.ListOperatorProducts(c.Request().Context(), query)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(http.StatusOK, page)
}

// @Summary Create a catalog product
// @Description Creates the product with the client-supplied ObjectId-shaped ID and keeps that ID across retries.
// @Description Returns the saved product for matching normalized values and a conflict for different values.
// @Description This endpoint does not update products. Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param productId path string true "Product ObjectId hex string"
// @Param body body catalog.ProductInput true "Product to create"
// @Success 200 {object} catalog.OperatorProduct
// @Success 201 {object} catalog.OperatorProduct
// @Failure 400,401,403,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/products/{productId} [put]
func (h OperatorProductHandler) CreateProduct(c *echo.Context) error {
	input, fields, err := requests.BindProduct(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", fields, "", nil)
	}
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	ctx := catalog.WithAuditActor(c.Request().Context(), caller.Profile.ID.Hex())
	product, created, err := h.store.CreateProduct(ctx, c.Param("id"), input)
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
}
