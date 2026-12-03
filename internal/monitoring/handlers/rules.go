package handlers

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/requests"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/services"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type ruleService interface {
	List(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error)
	Create(context.Context, bson.ObjectID, bson.ObjectID, services.RuleInput) (models.Rule, error)
	Get(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.Rule, error)
	Delete(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error
}

// RuleHandler serves immutable alert rule routes.
type RuleHandler struct {
	service ruleService
	logger  *slog.Logger
}

func NewRuleHandler(service ruleService, logger *slog.Logger) *RuleHandler {
	return &RuleHandler{service: service, logger: logger}
}

// @Summary List monitoring rules
// @Description Returns the owner rules of one monitoring, newest first.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Success 200 {array} responses.Rule
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id}/rules [get]
func (h *RuleHandler) List(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	monitoringID, err := requests.BindMonitoringID(c)
	if err != nil {
		return err
	}
	rules, err := h.service.List(c.Request().Context(), owner, monitoringID)
	if err != nil {
		return h.operationError("list rules", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleRulesResponse(rules))
}

// @Summary Create a rule
// @Description Creates an immutable target-price or any-drop rule.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Param body body requests.CreateRule true "Rule fields"
// @Header 201 {string} Location "Rule detail path"
// @Success 201 {object} responses.Rule
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id}/rules [post]
func (h *RuleHandler) Create(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	monitoringID, err := requests.BindMonitoringID(c)
	if err != nil {
		return err
	}
	var request requests.CreateRule
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	if !request.Valid() {
		return echo.ErrBadRequest
	}
	rule, err := h.service.Create(c.Request().Context(), owner, monitoringID, services.RuleInput{
		Type: models.RuleType(request.Type), TargetPriceCents: request.TargetPriceCents,
	})
	if err != nil {
		return h.operationError("create rule", err)
	}
	c.Response().Header().Set(echo.HeaderLocation,
		"/api/v1/monitorings/"+monitoringID.Hex()+"/rules/"+rule.ID.Hex())
	return c.JSON(http.StatusCreated, assemblers.AssembleRuleResponse(rule))
}

// @Summary Read a rule
// @Description Returns 404 for an absent or inaccessible rule.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Param ruleId path string true "Rule ID"
// @Success 200 {object} responses.Rule
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id}/rules/{ruleId} [get]
func (h *RuleHandler) Detail(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	monitoringID, ruleID, err := requests.BindRuleIDs(c)
	if err != nil {
		return err
	}
	rule, err := h.service.Get(c.Request().Context(), owner, monitoringID, ruleID)
	if err != nil {
		return h.operationError("read rule", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleRuleResponse(rule))
}

// @Summary Delete a rule
// @Description Stops one rule and keeps issued notifications.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param id path string true "Monitoring ID"
// @Param ruleId path string true "Rule ID"
// @Success 204 "Deleted"
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/monitorings/{id}/rules/{ruleId} [delete]
func (h *RuleHandler) Delete(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	monitoringID, ruleID, err := requests.BindRuleIDs(c)
	if err != nil {
		return err
	}
	if err := h.service.Delete(c.Request().Context(), owner, monitoringID, ruleID); err != nil {
		return h.operationError("delete rule", err)
	}
	return c.NoContent(http.StatusNoContent)
}

func (h *RuleHandler) operationError(operation string, err error) error {
	switch {
	case errors.Is(err, monitoring.ErrNotFound):
		return echo.ErrNotFound
	case errors.Is(err, monitoring.ErrInvalidInput):
		return echo.ErrBadRequest
	case errors.Is(err, monitoring.ErrConflict):
		return echo.NewHTTPError(http.StatusConflict, "Conflict")
	case errors.Is(err, monitoring.ErrUnavailable):
		h.logger.Warn("Rule storage unavailable", "operation", operation)
		return echo.ErrServiceUnavailable
	default:
		return echo.ErrInternalServerError
	}
}
