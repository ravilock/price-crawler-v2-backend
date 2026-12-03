package requests

import (
	"io"
	"regexp"

	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
)

var idempotencyKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var jobIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type IdempotencyKey struct {
	Key string `header:"Idempotency-Key" validate:"required"`
}

type JobPath struct {
	JobID string `param:"jobId" validate:"required"`
}

// BindIdempotencyKey reads and validates the single Idempotency-Key header.
func BindIdempotencyKey(c *echo.Context) (string, error) {
	var request IdempotencyKey
	if err := echo.BindHeaders(c, &request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&request); err != nil || !idempotencyKeyPattern.MatchString(request.Key) {
		return "", catalog.ErrInvalidInput
	}
	return request.Key, nil
}

// BindJobPath reads and validates the jobId path parameter.
func BindJobPath(c *echo.Context) (string, error) {
	var request JobPath
	if err := echo.BindPathValues(c, &request); err != nil {
		return "", catalog.ErrInvalidInput
	}
	if err := c.Validate(&request); err != nil || !jobIDPattern.MatchString(request.JobID) {
		return "", catalog.ErrInvalidInput
	}
	return request.JobID, nil
}

// BindEmptyBody requires an empty request body.
func BindEmptyBody(c *echo.Context) error {
	body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1))
	if err != nil || len(body) != 0 {
		return catalog.ErrInvalidInput
	}
	return nil
}
