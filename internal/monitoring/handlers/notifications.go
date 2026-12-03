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
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/responses"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type notificationService interface {
	List(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error)
	Get(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error)
	MarkRead(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error)
	MarkManyRead(context.Context, bson.ObjectID, bool, []bson.ObjectID) (int64, error)
}

// NotificationHandler serves the personal notification routes.
type NotificationHandler struct {
	service notificationService
	logger  *slog.Logger
}

func NewNotificationHandler(service notificationService, logger *slog.Logger) *NotificationHandler {
	return &NotificationHandler{service: service, logger: logger}
}

// @Summary List personal notifications
// @Description Returns owner notifications by event time and ID, both descending.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param unreadOnly query bool false "List only unread notifications"
// @Param cursor query string false "Opaque cursor from the previous page"
// @Param limit query int false "Page size, 1 to 100"
// @Success 200 {object} responses.NotificationList
// @Failure 400,401,403,500,503 {object} map[string]string
// @Router /api/v1/notifications [get]
func (h *NotificationHandler) List(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	unreadOnly, cursor, limit, err := requests.BindNotificationList(c)
	if err != nil {
		return echo.ErrBadRequest
	}
	page, err := h.service.List(c.Request().Context(), owner, models.NotificationFilter{
		UnreadOnly: unreadOnly, Cursor: cursor, Limit: limit,
	})
	if err != nil {
		return h.operationError("list notifications", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleNotificationListResponse(page))
}

// @Summary Read a notification
// @Description Returns 404 for an absent, staging, or inaccessible record.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param notificationId path string true "Notification ID"
// @Success 200 {object} responses.Notification
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/notifications/{notificationId} [get]
func (h *NotificationHandler) Detail(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	id, err := requests.BindNotificationID(c)
	if err != nil {
		return err
	}
	notification, err := h.service.Get(c.Request().Context(), owner, id)
	if err != nil {
		return h.operationError("read notification", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleNotificationResponse(notification))
}

// @Summary Mark one notification as read
// @Description Sets read_at once and keeps the original value on a repeat call.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param notificationId path string true "Notification ID"
// @Success 200 {object} responses.Notification
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/notifications/{notificationId}/read [patch]
func (h *NotificationHandler) MarkRead(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	id, err := requests.BindNotificationID(c)
	if err != nil {
		return err
	}
	notification, err := h.service.MarkRead(c.Request().Context(), owner, id)
	if err != nil {
		return h.operationError("mark notification read", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleNotificationResponse(notification))
}

// @Summary Mark several or all notifications as read
// @Description Updates only own unread visible records and returns the marked count.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param body body requests.MarkReadBody true "All flag or notification IDs"
// @Success 200 {object} responses.MarkedCount
// @Failure 400,401,403,500,503 {object} map[string]string
// @Router /api/v1/notifications/read [post]
func (h *NotificationHandler) MarkManyRead(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	var request requests.MarkReadBody
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	marked, err := h.service.MarkManyRead(c.Request().Context(), owner, request.All, request.NotificationIDs)
	if err != nil {
		return h.operationError("mark notifications read", err)
	}
	return c.JSON(http.StatusOK, responses.MarkedCount{MarkedCount: marked})
}

func (h *NotificationHandler) operationError(operation string, err error) error {
	switch {
	case errors.Is(err, monitoring.ErrNotFound):
		return echo.ErrNotFound
	case errors.Is(err, monitoring.ErrInvalidInput):
		return echo.ErrBadRequest
	case errors.Is(err, monitoring.ErrUnavailable):
		h.logger.Warn("Notification storage unavailable", "operation", operation)
		return echo.ErrServiceUnavailable
	default:
		return echo.ErrInternalServerError
	}
}
