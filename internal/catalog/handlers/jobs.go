package handlers

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
)

// OperatorJobs backs the manual collection, job status, and reactivation
// routes.
type OperatorJobs interface {
	RequestOfferJob(context.Context, string, string) (catalog.CollectionJobView, bool, error)
	JobStatus(context.Context, string) (catalog.CollectionJobView, error)
	ListJobs(context.Context, catalog.JobListQuery) (catalog.JobPage, error)
	ReactivateOffer(context.Context, string, string) error
}

type JobHandler struct{ service OperatorJobs }

func NewJobs(service OperatorJobs) *JobHandler { return &JobHandler{service: service} }

// @Summary Request a manual collection job
// @Description Accepts an empty body and a client-generated UUID in Idempotency-Key.
// @Description Returns 202 for new or pending work and 200 for a saved outcome.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Param Idempotency-Key header string true "Client-generated job UUID"
// @Success 200 {object} catalog.CollectionJobView
// @Success 202 {object} catalog.CollectionJobView
// @Failure 400,401,403,404,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId}/jobs [post]
func (h JobHandler) RequestOfferJob(c *echo.Context) error {
	offerID, err := requests.BindProductPath(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	key, err := requests.BindIdempotencyKey(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", map[string]string{"Idempotency-Key": "format"}, "", nil)
	}
	if err := requests.BindEmptyBody(c); err != nil {
		return writeCatalogError(c, "invalid_input", map[string]string{"body": "empty_body"}, "", nil)
	}
	view, _, err := h.service.RequestOfferJob(c.Request().Context(), offerID, key)
	switch {
	case err == nil:
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, models.ErrRequestKeyConflict):
		return writeCatalogError(c, "request_key_conflict", nil, "", nil)
	case errors.Is(err, catalog.ErrOfferNotFound), errors.Is(err, catalog.ErrNotFound):
		return writeCatalogError(c, "offer_not_found", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	status := http.StatusAccepted
	if view.Status == models.JobStatusCompleted || view.Status == models.JobStatusFailed {
		status = http.StatusOK
	}
	return c.JSON(status, view)
}

// @Summary Read a collection job
// @Description Returns the current job and safe retry guidance. A read causes no writes.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param jobId path string true "Job UUID"
// @Success 200 {object} catalog.CollectionJobView
// @Failure 400,401,403,404,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/jobs/{jobId} [get]
func (h JobHandler) JobStatus(c *echo.Context) error {
	jobID, err := requests.BindJobPath(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	view, err := h.service.JobStatus(c.Request().Context(), jobID)
	switch {
	case err == nil:
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, catalog.ErrNotFound):
		return writeCatalogError(c, "collection_not_found", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, view)
}

// @Summary List collection jobs
// @Description Returns saved jobs from newest to oldest with optional filters.
// @Description Requires the manager or admin role.
// @Produce json
// @Security BearerAuth
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size from 1 to 100" default(25)
// @Param domain query string false "Source host"
// @Param status query string false "Job status: pending, processing, retry_wait, completed, or failed"
// @Param operation query string false "Operation: category_discovery, store_wide_discovery, or product_retrieval"
// @Success 200 {object} catalog.JobPage
// @Failure 400,401,403,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/jobs [get]
func (h JobHandler) List(c *echo.Context) error {
	query, err := requests.BindJobListQuery(c)
	if err != nil {
		return catalogReadError(c, err)
	}
	page, err := h.service.ListJobs(c.Request().Context(), query)
	if err != nil {
		return catalogReadError(c, err)
	}
	return c.JSON(http.StatusOK, page)
}

// @Summary Reactivate an offer
// @Description Accepts a nonblank reason. Clears a pause or uses one available place
// @Description at the current limit to reactivate an inactive offer.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param offerId path string true "Offer ObjectId hex string"
// @Param body body requests.ReactivateOffer true "Reactivation reason"
// @Success 200 {object} catalog.ReactivationResult
// @Failure 400,401,403,404,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/offers/{offerId}/reactivation [put]
func (h JobHandler) Reactivate(c *echo.Context) error {
	offerID, err := requests.BindProductPath(c)
	if err != nil {
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	}
	var input requests.ReactivateOffer
	if requests.BindBody(c, &input) != nil || strings.TrimSpace(input.Reason) == "" {
		return writeCatalogError(c, "invalid_input", map[string]string{"body": "required"}, "", nil)
	}
	caller, ok := identity.FromContext(c)
	if !ok {
		return echo.ErrUnauthorized
	}
	ctx := catalog.WithAuditActor(c.Request().Context(), caller.Profile.ID.Hex())
	err = h.service.ReactivateOffer(ctx, offerID, input.Reason)
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, catalog.ReactivationResult{OfferID: offerID, Status: "active"})
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, catalog.ErrOfferNotFound):
		return writeCatalogError(c, "offer_not_found", nil, "", nil)
	case errors.Is(err, catalog.ErrOfferLimit):
		return writeCatalogError(c, "offer_limit_reached", nil, "", nil)
	case errors.Is(err, catalog.ErrURLNotApproved):
		return writeCatalogError(c, "url_not_approved", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
}
