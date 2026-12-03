package requests

import (
	"github.com/labstack/echo/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// CreateGroup is one typed group creation body.
type CreateGroup struct {
	Name string `json:"name"`
}

// RenameGroup is one typed group rename body.
type RenameGroup struct {
	Name string `json:"name"`
}

// AddGroupProduct is one typed group item creation body.
type AddGroupProduct struct {
	ProductID string `json:"productId" validate:"required,len=24,hexadecimal"`
}

// GroupPath binds one group ID.
type GroupPath struct {
	GroupID string `param:"groupId" validate:"required,len=24,hexadecimal"`
}

// GroupProductPath binds one group and product ID.
type GroupProductPath struct {
	GroupID   string `param:"groupId" validate:"required,len=24,hexadecimal"`
	ProductID string `param:"productId" validate:"required,len=24,hexadecimal"`
}

// BindGroupID returns the validated group path ID.
func BindGroupID(c *echo.Context) (bson.ObjectID, error) {
	var path GroupPath
	if err := echo.BindPathValues(c, &path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	if err := c.Validate(&path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	id, err := bson.ObjectIDFromHex(path.GroupID)
	if err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	return id, nil
}

// BindGroupProductIDs returns both validated path IDs.
func BindGroupProductIDs(c *echo.Context) (bson.ObjectID, bson.ObjectID, error) {
	var path GroupProductPath
	if err := echo.BindPathValues(c, &path); err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	if err := c.Validate(&path); err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	groupID, err := bson.ObjectIDFromHex(path.GroupID)
	if err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	productID, err := bson.ObjectIDFromHex(path.ProductID)
	if err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	return groupID, productID, nil
}

func (r *CreateGroup) UnmarshalJSON(data []byte) error {
	type plain CreateGroup
	return unmarshalSingleField(data, "name", (*plain)(r))
}

func (r *RenameGroup) UnmarshalJSON(data []byte) error {
	type plain RenameGroup
	return unmarshalSingleField(data, "name", (*plain)(r))
}

func (r *AddGroupProduct) UnmarshalJSON(data []byte) error {
	type plain AddGroupProduct
	return unmarshalSingleField(data, "productId", (*plain)(r))
}
