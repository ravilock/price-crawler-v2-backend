package handlers

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/requests"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type monitoringService interface {
	Products(context.Context) ([]models.Product, error)
	Create(ctx context.Context, owner, product bson.ObjectID) (models.Record, error)
	List(ctx context.Context, owner bson.ObjectID) ([]models.Record, error)
	Get(ctx context.Context, owner, id bson.ObjectID) (models.Record, error)
	SetActive(ctx context.Context, owner, id bson.ObjectID, active bool) (models.Record, error)
	Delete(ctx context.Context, owner, id bson.ObjectID) error
}

// MonitoringHandler serves the product selector and personal monitoring routes.
type MonitoringHandler struct {
	service monitoringService
	logger  *slog.Logger
}

func NewMonitoringHandler(service monitoringService, logger *slog.Logger) *MonitoringHandler {
	return &MonitoringHandler{service: service, logger: logger}
}

// @Summary List available products
// @Description Returns canonical products sorted by title and ID.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Success 200 {array} responses.Product
// @Failure 401,403,500,503 {object} map[string]string
// @Router /api/v1/monitoring-products [get]
func (h *MonitoringHandler) Products(c *echo.Context) error {
	products, err := h.service.Products(c.Request().Context())
	if err != nil {
		return h.operationError("list products", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleProductsResponse(products))
}

// @Summary List personal monitorings
// @Description Returns owner records including inactive ones, newest first.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Success 200 {array} responses.Monitoring
// @Failure 401,403,500,503 {object} map[string]string
// @Router /api/v1/monitorings [get]
func (h *MonitoringHandler) List(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	records, err := h.service.List(c.Request().Context(), owner)
	if err != nil {
		return h.operationError("list monitorings", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleMonitoringsResponse(records))
}

// @Summary Create a monitoring
// @Description Creates an active record for an existing product. Duplicate owner and product pairs return 409.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param body body requests.CreateMonitoring true "Product to monitor"
// @Header 201 {string} Location "Monitoring detail path"
// @Success 201 {object} responses.Monitoring
// @Failure 400,401,403,404,409,500,503 {object} map[string]string
// @Router /api/v1/monitorings [post]
func (h *MonitoringHandler) Create(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}

	var request requests.CreateMonitoring
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	product, err := bson.ObjectIDFromHex(request.ProductID)
	if err != nil {
		return echo.ErrBadRequest
	}

	record, err := h.service.Create(c.Request().Context(), owner, product)
	if err != nil {
		return h.operationError("create monitoring", err)
	}
	c.Response().Header().Set(echo.HeaderLocation, "/api/v1/monitorings/"+record.ID.Hex())
	return c.JSON(http.StatusCreated, assemblers.AssembleMonitoringResponse(record))
}

// @Summary Read a monitoring
// @Description Returns 404 for an absent or inaccessible record.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Success 200 {object} responses.Monitoring
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id} [get]
func (h *MonitoringHandler) Detail(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	id, err := requests.BindMonitoringID(c)
	if err != nil {
		return err
	}
	record, err := h.service.Get(c.Request().Context(), owner, id)
	if err != nil {
		return h.operationError("read monitoring", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleMonitoringResponse(record))
}

// @Summary Change monitoring activation
// @Description Changes only the active state. Absent or inaccessible records return 404.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Param body body requests.ToggleActive true "Activation state"
// @Success 200 {object} responses.Monitoring
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id} [patch]
func (h *MonitoringHandler) ToggleActive(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	id, err := requests.BindMonitoringID(c)
	if err != nil {
		return err
	}

	var request requests.ToggleActive
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	record, err := h.service.SetActive(c.Request().Context(), owner, id, *request.Active)
	if err != nil {
		return h.operationError("change monitoring activation", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleMonitoringResponse(record))
}

// @Summary Delete a monitoring
// @Description Deletes the owner record, leaving the shared product intact.
// @Accept json
// @Produce json
// @Description Requires the entrepreneur role and scopes monitorings to the authenticated owner.
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Success 204 "Deleted"
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id} [delete]
func (h *MonitoringHandler) Delete(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	id, err := requests.BindMonitoringID(c)
	if err != nil {
		return err
	}
	if err := h.service.Delete(c.Request().Context(), owner, id); err != nil {
		return h.operationError("delete monitoring", err)
	}
	return c.NoContent(http.StatusNoContent)
}

func ownerID(c *echo.Context) (bson.ObjectID, error) {
	caller, ok := identity.FromContext(c)
	if !ok || caller.Profile.ID.IsZero() {
		return bson.NilObjectID, echo.ErrUnauthorized
	}
	return caller.Profile.ID, nil
}

func (h *MonitoringHandler) operationError(operation string, err error) error {
	switch {
	case errors.Is(err, monitoring.ErrNotFound):
		return echo.ErrNotFound
	case errors.Is(err, monitoring.ErrDuplicate):
		return echo.NewHTTPError(http.StatusConflict, "Conflict")
	case errors.Is(err, monitoring.ErrUnavailable):
		h.logger.Warn("Monitoring storage unavailable", "operation", operation)
		return echo.ErrServiceUnavailable
	default:
		return echo.ErrInternalServerError
	}
}
