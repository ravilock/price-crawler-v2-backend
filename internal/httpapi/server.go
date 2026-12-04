package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v5"
	"github.com/ravilock/price-crawler-v2-backend/internal/httpresponse"
)

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// @Summary Check readiness
// @Produce json
// @Success 200 {object} map[string]string
// @Failure 503 {object} errorResponse
// @Router /readyz [get]
func New(probe func(context.Context) error, logger *slog.Logger) *echo.Echo {
	server := echo.NewWithConfig(echo.Config{Logger: logger, Validator: requestValidator{validate: validator.New()}})
	server.Use(CanonicalRequestLog(logger))
	server.HTTPErrorHandler = func(c *echo.Context, err error) {
		var response *httpresponse.Error
		if errors.As(err, &response) {
			if response.Status >= 500 {
				logger.Error("HTTP request failed", "status", response.Status)
			}
			_ = c.JSON(response.Status, response.Body)
			return
		}
		status := http.StatusInternalServerError
		var httpErr echo.HTTPStatusCoder
		if errors.As(err, &httpErr) && httpErr.StatusCode() >= 400 && httpErr.StatusCode() < 600 {
			status = httpErr.StatusCode()
		}
		if status >= 500 {
			logger.Error("HTTP request failed", "status", status)
		}
		message := http.StatusText(status)
		if message == "" {
			message = "Request failed"
		}
		_ = c.JSON(status, errorResponse{Code: "http_" + strconv.Itoa(status), Message: message})
	}
	server.GET("/readyz", func(c *echo.Context) error {
		ctx, cancel := context.WithTimeout(c.Request().Context(), 4*time.Second)
		defer cancel()
		c.Response().Header().Set("Cache-Control", "no-store")
		if err := probe(ctx); err != nil {
			logger.Warn("API readiness check failed", "check", err)
			return &httpresponse.Error{Status: http.StatusServiceUnavailable, Body: errorResponse{
				Code: "unavailable", Message: "Service unavailable",
			}}
		}
		return c.JSON(http.StatusOK, map[string]string{"status": "ready"})
	})
	return server
}

// RegisterPublicReadiness reports the availability of public catalog storage.
func RegisterPublicReadiness(server *echo.Echo, probe func(context.Context) error, logger *slog.Logger) {
	server.GET("/readyz/public", func(c *echo.Context) error {
		ctx, cancel := context.WithTimeout(c.Request().Context(), 4*time.Second)
		defer cancel()
		c.Response().Header().Set("Cache-Control", "no-store")
		if err := probe(ctx); err != nil {
			logger.Warn("Public readiness check failed")
			return &httpresponse.Error{Status: http.StatusServiceUnavailable, Body: errorResponse{Code: "unavailable", Message: "Service unavailable"}}
		}
		return c.JSON(http.StatusOK, map[string]string{"status": "ready"})
	})
}
