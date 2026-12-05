package requests

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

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

// BindProduct reads one product body. It reads the body once, checks the
// optional identity fields, then decodes the same bytes with strict field
// names. A malformed body or a wrong field type returns the affected field so
// the client can show the exact problem.
func BindProduct(c *echo.Context) (catalog.ProductInput, map[string]string, error) {
	var input catalog.ProductInput
	body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1<<20))
	if err != nil {
		return input, nil, catalog.ErrInvalidInput
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return input, map[string]string{"body": "format"}, catalog.ErrInvalidInput
	}
	for _, name := range []string{"brand", "model", "gtin"} {
		if value, present := fields[name]; present && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return input, map[string]string{name: "type"}, catalog.ErrInvalidInput
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return input, productFieldError(err), catalog.ErrInvalidInput
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return input, map[string]string{"body": "format"}, catalog.ErrInvalidInput
	}
	if err := c.Validate(&input); err != nil {
		return input, nil, err
	}
	return input, nil, nil
}

// productFieldError maps a strict JSON decode error to one API field error so
// the response names the field and the issue.
func productFieldError(err error) map[string]string {
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) {
		return map[string]string{"body": "format"}
	}
	switch {
	case typeErr.Field == "title", typeErr.Field == "brand", typeErr.Field == "model", typeErr.Field == "gtin":
		return map[string]string{typeErr.Field: "type"}
	case strings.HasPrefix(typeErr.Field, "variant"):
		return map[string]string{"variant.description": "type"}
	case strings.HasPrefix(typeErr.Field, "packaging"):
		return map[string]string{"packaging.description": "type"}
	}
	return map[string]string{"body": "type"}
}
