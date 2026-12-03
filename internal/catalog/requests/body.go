package requests

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

type RegisterOffer struct {
	SourceID string `json:"sourceId"`
	URL      string `json:"url"`
}

type ReactivateOffer struct {
	Reason string `json:"reason" validate:"required"`
}

func BindBody(c *echo.Context, request any) error {
	decoder := json.NewDecoder(io.LimitReader(c.Request().Body, 1<<20))
	decoder.DisallowUnknownFields()
	if decoder.Decode(request) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return catalog.ErrInvalidInput
	}
	return c.Validate(request)
}

func BindProduct(c *echo.Context) (catalog.ProductInput, map[string]string, error) {
	var input catalog.ProductInput
	decoder := json.NewDecoder(io.LimitReader(c.Request().Body, 1<<20))
	var raw json.RawMessage
	if decoder.Decode(&raw) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return input, nil, catalog.ErrInvalidInput
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return input, nil, catalog.ErrInvalidInput
	}
	for _, name := range []string{"brand", "model", "gtin"} {
		if value, present := fields[name]; present && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return input, map[string]string{name: "type"}, catalog.ErrInvalidInput
		}
	}
	if err := BindBody(c, &input); err != nil {
		return input, nil, err
	}
	return input, nil, nil
}
