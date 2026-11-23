package httpapi

import (
	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v5"
)

type requestValidator struct {
	validate *validator.Validate
}

func (v requestValidator) Validate(request any) error {
	if err := v.validate.Struct(request); err != nil {
		return echo.ErrBadRequest
	}
	return nil
}
