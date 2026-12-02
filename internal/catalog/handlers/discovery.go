package handlers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
)

type Discovery interface {
	RequestDiscovery(context.Context, string, string) (catalog.DiscoveryJob, bool, error)
}

type DiscoveryHandler struct{ service Discovery }

var discoveryKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func NewDiscovery(service Discovery) *DiscoveryHandler {
	return &DiscoveryHandler{service: service}
}

// @Summary Request a discovery cycle
// @Description Accepts an empty body and a client-generated UUID in Idempotency-Key.
// @Description Uses the selected source policy and returns the saved cycle for repeated keys.
// @Description Requires the manager or admin role.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param sourceId path string true "Source ID"
// @Param Idempotency-Key header string true "Client-generated discovery UUID"
// @Success 200 {object} catalog.DiscoveryJob
// @Success 202 {object} catalog.DiscoveryJob
// @Failure 400,401,403,404,409,503 {object} catalogErrorResponse
// @Router /api/v1/operations/catalog/sources/{sourceId}/discoveries [post]
func (h DiscoveryHandler) Request(c *echo.Context) error {
	keys := c.Request().Header.Values("Idempotency-Key")
	body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1))
	if err != nil || len(body) != 0 {
		return writeCatalogError(c, "invalid_input", map[string]string{"body": "empty_body"}, "", nil)
	}
	if len(keys) != 1 || !discoveryKeyPattern.MatchString(keys[0]) {
		return writeCatalogError(c, "invalid_input", map[string]string{"Idempotency-Key": "format"}, "", nil)
	}
	job, _, err := h.service.RequestDiscovery(c.Request().Context(), c.Param("sourceId"), keys[0])
	switch {
	case err == nil:
	case errors.Is(err, catalog.ErrInvalidInput):
		return writeCatalogError(c, "invalid_input", nil, "", nil)
	case errors.Is(err, catalog.ErrURLNotApproved), errors.Is(err, catalog.ErrOfferNotFound):
		return writeCatalogError(c, "url_not_approved", nil, "", nil)
	case errors.Is(err, catalog.ErrDiscoveryNotApproved):
		return writeCatalogError(c, "discovery_not_approved", nil, "", nil)
	case errors.Is(err, models.ErrRequestKeyConflict):
		return writeCatalogError(c, "request_key_conflict", nil, "", nil)
	default:
		return writeCatalogError(c, "temporarily_unavailable", nil, "", nil)
	}
	status := http.StatusAccepted
	if job.Status == catalog.DiscoveryStatusCompleted || job.Status == catalog.DiscoveryStatusFailed {
		status = http.StatusOK
	}
	return c.JSON(status, job)
}
