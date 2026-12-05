package handlers

import (
	"context"
	"errors"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Reviews backs the private identity and anomaly review routes.
type Reviews interface {
	ListReviews(context.Context, string, string, string, string, int) (catalog.ReviewPage, error)
	GetReview(context.Context, string) (catalog.Review, error)
	DecideReview(context.Context, bson.ObjectID, string, catalog.ReviewDecisionInput) (catalog.Review, error)
}

type ReviewHandler struct{ service Reviews }

func NewReviews(service Reviews) *ReviewHandler { return &ReviewHandler{service: service} }

// @Summary List private reviews
// @Description Returns identity and anomaly reviews with Sprint 4 paging.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param kind query string false "Review kind: identity or anomaly"
// @Param status query string false "Review status: pending, approved, or rejected"
// @Param domain query string false "Source host"
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Success 200 {object} catalog.ReviewPage
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/reviews [get]
func (h ReviewHandler) List(c *echo.Context) error {
	limit, err := requests.BindLimit(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	cursor, err := requests.BindCursor(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	kind, status, domain, err := requests.BindReviewFilter(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	page, err := h.service.ListReviews(c.Request().Context(), kind, status, domain, cursor, limit)
	if err != nil {
		return catalogReadError(c, err)
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, page)
}

// @Summary Read one private review
// @Description Returns the review, its permitted evidence summary, any decision, and an optional bounded observationPreview.
// @Description The preview gives only the saved identity, collection time, availability, and price. It omits raw evidence.
// @Description If the collection time is known, the response includes it.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param reviewId path string true "Review UUID"
// @Success 200 {object} catalog.Review
// @Failure 400,401,403,404,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/reviews/{reviewId} [get]
func (h ReviewHandler) Get(c *echo.Context) error {
	review, err := h.service.GetReview(c.Request().Context(), c.Param("id"))
	switch {
	case err == nil:
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, catalog.ErrNotFound):
		return writeCatalogError(c, "review_not_found", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, review)
}

// @Summary Decide an identity or anomaly review
// @Description Accepts a decision and a nonblank reason. An identity approval
// @Description requires the identity fields in this contract. A repeated
// @Description identical decision returns 200; a different final decision
// @Description returns 409 review_conflict. Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param reviewId path string true "Review UUID"
// @Param body body requests.ReviewDecision true "Decision and evidence"
// @Success 200 {object} catalog.Review
// @Failure 400,401,403,404,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/reviews/{reviewId}/decision [put]
func (h ReviewHandler) Decide(c *echo.Context) error {
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	input, err := requests.BindReviewDecision(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	review, err := h.service.DecideReview(c.Request().Context(), caller.Profile.ID, c.Param("id"), input)
	var invalid *catalog.OfferValidationError
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, review)
	case errors.As(err, &invalid):
		return writeCatalogError(c, "invalid_input", invalid.Fields, "", nil)
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, catalog.ErrIdentityMismatch):
		return writeCatalogError(c, "identity_mismatch", nil, "", nil)
	case errors.Is(err, catalog.ErrNotFound):
		return writeCatalogError(c, "review_not_found", nil, "", nil)
	case errors.Is(err, catalog.ErrReviewConflict):
		return writeCatalogError(c, "review_conflict", nil, "", nil)
	case errors.Is(err, catalog.ErrLinkConflict):
		return writeCatalogError(c, "link_conflict", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
}
