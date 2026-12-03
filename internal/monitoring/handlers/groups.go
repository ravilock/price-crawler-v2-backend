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
	"go.mongodb.org/mongo-driver/v2/bson"
)

type groupService interface {
	List(context.Context, bson.ObjectID) ([]models.GroupView, error)
	Create(context.Context, bson.ObjectID, string) (models.Group, error)
	Get(context.Context, bson.ObjectID, bson.ObjectID) (models.GroupView, error)
	Rename(context.Context, bson.ObjectID, bson.ObjectID, string) (models.Group, error)
	Delete(context.Context, bson.ObjectID, bson.ObjectID) error
	AddProduct(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.GroupItemView, error)
	RemoveProduct(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error
}

// GroupHandler serves the private interest-group routes.
type GroupHandler struct {
	service groupService
	logger  *slog.Logger
}

func NewGroupHandler(service groupService, logger *slog.Logger) *GroupHandler {
	return &GroupHandler{service: service, logger: logger}
}

// @Summary List personal interest groups
// @Description Returns the owner groups newest first with their item counts.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Success 200 {array} responses.Group
// @Failure 401,403,500,503 {object} map[string]string
// @Router /api/v1/interest-groups [get]
func (h *GroupHandler) List(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	views, err := h.service.List(c.Request().Context(), owner)
	if err != nil {
		return h.operationError("list groups", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleGroupsResponse(views))
}

// @Summary Create an interest group
// @Description Creates one private group with a trimmed name of 1 to 100 characters.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param body body requests.CreateGroup true "Group name"
// @Header 201 {string} Location "Group detail path"
// @Success 201 {object} responses.Group
// @Failure 400,401,403,500,503 {object} map[string]string
// @Router /api/v1/interest-groups [post]
func (h *GroupHandler) Create(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	var request requests.CreateGroup
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	group, err := h.service.Create(c.Request().Context(), owner, request.Name)
	if err != nil {
		return h.operationError("create group", err)
	}
	c.Response().Header().Set(echo.HeaderLocation, "/api/v1/interest-groups/"+group.ID.Hex())
	return c.JSON(http.StatusCreated, assemblers.AssembleGroupResponse(models.GroupView{Group: group}))
}

// @Summary Read an interest group
// @Description Returns one own group and its catalog product items.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param groupId path string true "Group ID"
// @Success 200 {object} responses.GroupDetail
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/interest-groups/{groupId} [get]
func (h *GroupHandler) Detail(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	groupID, err := requests.BindGroupID(c)
	if err != nil {
		return err
	}
	view, err := h.service.Get(c.Request().Context(), owner, groupID)
	if err != nil {
		return h.operationError("read group", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleGroupDetailResponse(view))
}

// @Summary Rename an interest group
// @Description Renames one own private group.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param groupId path string true "Group ID"
// @Param body body requests.RenameGroup true "Group name"
// @Success 200 {object} responses.GroupDetail
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/interest-groups/{groupId} [patch]
func (h *GroupHandler) Rename(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	groupID, err := requests.BindGroupID(c)
	if err != nil {
		return err
	}
	var request requests.RenameGroup
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	if _, err := h.service.Rename(c.Request().Context(), owner, groupID, request.Name); err != nil {
		return h.operationError("rename group", err)
	}
	view, err := h.service.Get(c.Request().Context(), owner, groupID)
	if err != nil {
		return h.operationError("read group", err)
	}
	return c.JSON(http.StatusOK, assemblers.AssembleGroupDetailResponse(view))
}

// @Summary Delete an interest group
// @Description Deletes one own group and its items, keeping catalog products.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param groupId path string true "Group ID"
// @Success 204 "Deleted"
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/interest-groups/{groupId} [delete]
func (h *GroupHandler) Delete(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	groupID, err := requests.BindGroupID(c)
	if err != nil {
		return err
	}
	if err := h.service.Delete(c.Request().Context(), owner, groupID); err != nil {
		return h.operationError("delete group", err)
	}
	return c.NoContent(http.StatusNoContent)
}

// @Summary Add a catalog product to a group
// @Description Adds one existing catalog product. A duplicate returns 409.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param groupId path string true "Group ID"
// @Param body body requests.AddGroupProduct true "Catalog product"
// @Header 201 {string} Location "Group item path"
// @Success 201 {object} responses.GroupItem
// @Failure 400,401,403,404,409,500,503 {object} map[string]string
// @Router /api/v1/interest-groups/{groupId}/products [post]
func (h *GroupHandler) AddProduct(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	groupID, err := requests.BindGroupID(c)
	if err != nil {
		return err
	}
	var request requests.AddGroupProduct
	if err := requests.BindBody(c, &request); err != nil {
		return err
	}
	productID, err := bson.ObjectIDFromHex(request.ProductID)
	if err != nil {
		return echo.ErrBadRequest
	}
	item, err := h.service.AddProduct(c.Request().Context(), owner, groupID, productID)
	if err != nil {
		return h.operationError("add group product", err)
	}
	c.Response().Header().Set(echo.HeaderLocation,
		"/api/v1/interest-groups/"+groupID.Hex()+"/products/"+productID.Hex())
	return c.JSON(http.StatusCreated, assemblers.AssembleGroupItemResponse(item))
}

// @Summary Remove a catalog product from a group
// @Description Removes one product item from one own group.
// @Accept json
// @Produce json
// @Security BearerAuth
// @Header 401 {string} WWW-Authenticate "Bearer"
// @Param groupId path string true "Group ID"
// @Param productId path string true "Product ID"
// @Success 204 "Removed"
// @Failure 400,401,403,404,500,503 {object} map[string]string
// @Router /api/v1/interest-groups/{groupId}/products/{productId} [delete]
func (h *GroupHandler) RemoveProduct(c *echo.Context) error {
	owner, err := ownerID(c)
	if err != nil {
		return err
	}
	groupID, productID, err := requests.BindGroupProductIDs(c)
	if err != nil {
		return err
	}
	if err := h.service.RemoveProduct(c.Request().Context(), owner, groupID, productID); err != nil {
		return h.operationError("remove group product", err)
	}
	return c.NoContent(http.StatusNoContent)
}

func (h *GroupHandler) operationError(operation string, err error) error {
	switch {
	case errors.Is(err, monitoring.ErrNotFound):
		return echo.ErrNotFound
	case errors.Is(err, monitoring.ErrInvalidInput):
		return echo.ErrBadRequest
	case errors.Is(err, monitoring.ErrGroupDuplicate):
		return echo.NewHTTPError(http.StatusConflict, "Conflict")
	case errors.Is(err, monitoring.ErrUnavailable):
		h.logger.Warn("Group storage unavailable", "operation", operation)
		return echo.ErrServiceUnavailable
	default:
		return echo.ErrInternalServerError
	}
}
