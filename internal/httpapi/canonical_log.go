package httpapi

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
)

// unmatchedRouteLabel is the fixed route label for a request with no match.
const unmatchedRouteLabel = "unmatched"

// CanonicalRequestLog writes one structured summary for each completed API
// request. It logs the request ID, method, registered route pattern, status,
// and duration. It never logs credentials, raw bodies, or query values.
func CanonicalRequestLog(logger *slog.Logger) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			start := time.Now()
			requestID := uuid.NewString()
			c.Response().Header().Set("X-Request-Id", requestID)
			err := next(c)
			attrs := []any{
				"request_id", requestID,
				"method", c.Request().Method,
				"route", requestRoute(c),
				"status", requestStatus(c, err),
				"duration_ms", time.Since(start).Milliseconds(),
			}
			if code := requestErrorCode(err); code != "" {
				attrs = append(attrs, "code", code)
			}
			logger.Info("canonical_request", attrs...)
			return err
		}
	}
}

// requestRoute returns the registered route pattern, or the fixed label for a
// request with no match.
func requestRoute(c *echo.Context) string {
	if route := c.Path(); route != "" {
		return route
	}
	return unmatchedRouteLabel
}

// requestStatus is the final status of one request. A returned error sets the
// status before the central error handler writes it, so the error value is the
// source for an error response.
func requestStatus(c *echo.Context, err error) int {
	if err != nil {
		var response *httpresponse.Error
		if errors.As(err, &response) {
			return response.Status
		}
		var httpErr echo.HTTPStatusCoder
		if errors.As(err, &httpErr) && httpErr.StatusCode() >= 400 {
			return httpErr.StatusCode()
		}
		return http.StatusInternalServerError
	}
	if resp, ok := c.Response().(*echo.Response); ok && resp.Status >= 100 {
		return resp.Status
	}
	return http.StatusOK
}

// requestErrorCode returns the approved error code from a structured error
// body. It reads only the code field, so no other body value enters a log.
func requestErrorCode(err error) string {
	var response *httpresponse.Error
	if err == nil || !errors.As(err, &response) {
		return ""
	}
	data, marshalErr := json.Marshal(response.Body)
	if marshalErr != nil {
		return ""
	}
	var coded struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(data, &coded) != nil {
		return ""
	}
	return coded.Code
}
