package requests

import (
	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type ProductPath struct {
	ID string `param:"id" validate:"required,len=24,hexadecimal"`
}

func BindProductPath(c *echo.Context) (string, error) {
	var request ProductPath
	if err := echo.BindPathValues(c, &request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if _, err := bson.ObjectIDFromHex(request.ID); err != nil {
		return "", catalog.ErrInvalidInput
	}
	return request.ID, nil
}
