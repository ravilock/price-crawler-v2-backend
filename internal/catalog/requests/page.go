package requests

import (
	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

type Limit struct {
	Value int `query:"limit" validate:"gte=1,lte=100"`
}

type Cursor struct {
	Value string `query:"cursor"`
}

func BindLimit(c *echo.Context) (int, error) {
	request := Limit{Value: 25}
	values, exists := c.QueryParams()["limit"]
	if exists {
		if len(values) != 1 || values[0] == "" {
			return 0, catalog.ErrInvalidInput
		}
		if err := echo.BindQueryParams(c, &request); err != nil {
			return 0, catalog.ErrInvalidInput
		}
	}
	if err := c.Validate(&request); err != nil {
		return 0, catalog.ErrInvalidInput
	}
	return request.Value, nil
}

func BindCursor(c *echo.Context) (string, error) {
	values, exists := c.QueryParams()["cursor"]
	if !exists {
		return "", nil
	}
	if len(values) != 1 || values[0] == "" {
		return "", catalog.ErrInvalidInput
	}
	var request Cursor
	if err := echo.BindQueryParams(c, &request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	return request.Value, nil
}
